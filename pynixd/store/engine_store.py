"""EngineStore: pynixd's engine as a store, with its parts, their lifetime and their one writer.

:class:`LocalEngineStore` and :class:`BucketStore` are the two that pynixd serves
(``docs/design/store-architecture.md``, step 9).
"""

from __future__ import annotations

import contextlib
import functools
import os
import time
from typing import TYPE_CHECKING, Any, ClassVar, Final

import anyio
import anyio.from_thread
import anyio.to_thread
import structlog

from nix_daemon_protocol import CollectGarbageRequest, CollectGarbageResponse, GCAction
from nix_daemon_protocol.collect_garbage import GCPaths
from nix_daemon_protocol.constants import FEATURE_REALISATION_WITH_PATH
from nix_daemon_protocol.query_path_from_hash_part import QueryPathFromHashPartRequest
from nix_daemon_protocol.realisation import Realisation
from nix_daemon_protocol.unkeyed_realisation import UnkeyedRealisation
from pynixd_store import drv_walk, unclean
from pynixd_store.add import rooted_text
from pynixd_store.background_sync import STEP_SECONDS, BackgroundSync, SyncState
from pynixd_store.bucket_content import BucketContent, BucketFault, ForeignBucket
from pynixd_store.collect import LinksCleanup, Spare
from pynixd_store.create_store import check_read_only_store, open_local_store
from pynixd_store.database import DatabaseError
from pynixd_store.deferred_optimise import DeferredOptimiser
from pynixd_store.drv_hash import Known, output_hashes
from pynixd_store.drv_parser import load_drv_files
from pynixd_store.engine import StoreEngine, hashes_self_reference_positions, lower_store
from pynixd_store.errors import PynixdError
from pynixd_store.gc import GarbagePlanner
from pynixd_store.hintfmt import magenta, missing_feature
from pynixd_store.local_store_db import LocalStoreDB
from pynixd_store.lower import LowerKind, LowerPathNeedsSync
from pynixd_store.nix_config import nix_environment, read_nix_config
from pynixd_store.overlay import OverlayContent, check_mount
from pynixd_store.path_use import TOUCH_RESOLUTION_S
from pynixd_store.source import Pieces
from pynixd_store.sqlite_db import SQLITE_DEFAULTS, SqliteConnections

from .. import metrics, store as store_package, substitutable
from ..auto_gc import AutoGcService
from ..daemon_extensions import BuildWithTermsRequest
from ..exceptions import NoDaemonError, StoreClosed
from ..serde import DrvOutput, StorePath
from ..session import detached
from ..write_router import (
    Dump,
    EngineWrites,
    RelayWrites,
    StoreWrites,
    Write,
    WriteClient,
    no_root,
    session_reader,
)
from .abilities import DeadDeleted
from .base import Store, answered_client, marking
from .daemon_writes import DaemonWrites
from .marks import referenced_paths, told_paths
from .nar_reader import NarReader
from .no_daemon import NoDaemonStore
from .sandbox_builder import input_rejected
from .seed import Seed
from .start_check import StartCheck

if TYPE_CHECKING:
    from collections.abc import (
        AsyncGenerator,
        AsyncIterator,
        Awaitable,
        Collection,
        Hashable,
        Iterable,
        Mapping,
        Set as AbstractSet,
    )
    from contextlib import AbstractAsyncContextManager

    from nix_daemon_protocol.signature import Signature
    from nix_daemon_protocol.valid_path_info import ValidPathInfo
    from nix_daemon_protocol.wire_ops import WireRequest
    from pynixd_store.add import ImportSettings
    from pynixd_store.collect import OnDelete
    from pynixd_store.db_slots import DatabaseSlots
    from pynixd_store.deferred_optimise import OptimiseProgress
    from pynixd_store.drv_hash import OutputHashes
    from pynixd_store.drv_parser import Derivation
    from pynixd_store.lease import Lease
    from pynixd_store.source import Source
    from pynixd_store.temp_roots import RootWriter

    from ..config import LocalSocketStoreSpec
    from ..connection import Connection
    from ..serde import SetOptionsRequest
    from ..session_options import DaemonHeader
    from ..substitution_queue import SubstitutionQueue
    from ..trust import TrustPolicy
    from .abilities import Root
    from .sandbox_builder import SandboxBuilder

log = structlog.get_logger(__name__)

SYNC_STOP_SECONDS: Final = 60.0
"""The bound of the last sync step at a clean stop. Past it the rows stay, and the next start checks their paths."""

_MAX_FREED = 2**63 - 1

_HASH_PART_LENGTH = 32  # `StorePath::HashLen`

_LEFTOVERS_PER_PASS = 10
"""The leftovers of stopped collections that a pass deletes: each costs a walk of the roots."""

_PROVE_AGAIN_SECONDS = 10.0
"""The wait before the first new try of a probe that timed out; each later wait is twice as long."""

_PROVE_AGAIN_MAX_SECONDS = 600.0


class EngineStore(Store):
    """The engine of one store (:class:`StoreEngine`): its catalog, its content, its lower part, and the writer over them.

    The host (:class:`LocalHost`) is this machine's side of the store: its nix.conf, its Nix version, its temporary roots,
    its path-info cache. It runs no daemon. The engine store holds the host's lifetime, and the engine opens inside
    it: :func:`open_local_store` creates the database and reads the Nix version that the host learns as it starts.
    """

    def __init__(self, spec: LocalSocketStoreSpec) -> None:
        if not spec.owned:
            raise TypeError(f"store {spec.store_id} runs a daemon: it is a relay, and `spec.to_store` builds it")
        super().__init__(spec)
        #: Whether the storage may change (``pynixd/store_mode.py``).
        self.storage = spec.storage
        self.enforce_sandbox = spec.enforce_sandbox
        self.host = NoDaemonStore(spec)
        # One cache: an engine write forgets the entry that a daemon answer reads.
        self.path_info_cache = self.host.path_info_cache
        self.layout = self.host.layout
        self.settings = self.host.settings
        # The substituter list reads `nix_config` with `getattr`, because it takes any store.
        # The collector reads `gc_allow_execute` the same way, and a missing one denies.
        self.nix_config = spec.nix_config
        self.gc_max_age = spec.gc_max_age
        self.gc_min_life = spec.gc_min_life
        self.gc_full_usage = spec.gc_full_usage
        self.gc_target_usage = spec.gc_target_usage
        self.gc_allow_execute = spec.gc_allow_execute
        self._deferred_optimise = spec.deferred_optimise
        self._sync = spec.sync
        #: Paths a stopped collection may have left invalid with their files on disk, in the order to try them.
        self._leftovers: dict[str, None] = {}
        self._postgres = spec.postgres
        self._connections = (
            SQLITE_DEFAULTS
            if spec.sqlite is None
            else SqliteConnections(spec.sqlite.readers, spec.sqlite.reader_cache_mib, spec.sqlite.writer_cache_mib)
        )
        #: ``False``: another pynixd makes each schema step of the store database (:attr:`LocalSocketStoreSpec.migrate`).
        self.migrates = spec.migrate
        #: The lease the instance took before it opened this store (:meth:`pynixd.instance.Server.start`).
        self.lease: Lease | None = None
        #: The store database on a server, or ``None`` for ``db.sqlite``.
        self.postgres = spec.postgres
        #: The binary cache that holds the NARs of a bucket store (:attr:`LocalSocketStoreSpec.bucket`).
        self.bucket = spec.bucket.to_store(f"{self.store_id}-bucket") if spec.bucket is not None else None

        def read_config() -> Awaitable[Mapping[str, Any]]:
            return read_nix_config(spec.nix_bin, nix_environment(self.layout, spec.environment))

        if self.bucket is not None:
            self.engine: StoreEngine = StoreEngine(
                self.layout,
                writes=True,
                read_config=read_config,
                on_change=self.forget_path_info,
                name=str(self.store_id),
                roots=self.host.root_writer,
                content=BucketContent(self.layout, self.bucket, name=str(self.store_id)),
            )
        else:
            lower = None
            content = None
            if self.layout.overlay is not None:
                lower = lower_store(
                    self.layout.overlay.lower, LowerKind.OVERLAY, read_config=read_config, name=f"{self.store_id} lower"
                )
                content = OverlayContent(self.layout)
            elif self.layout.lower is not None:
                lower = lower_store(
                    self.layout.lower, LowerKind.FARM, read_config=read_config, name=f"{self.store_id} lower"
                )
            self.engine = StoreEngine(
                self.layout,
                writes=True,
                read_config=read_config,
                on_change=self.forget_path_info,
                name=str(self.store_id),
                roots=self.host.root_writer,
                content=content,
                lower=lower,
                gc_elsewhere=spec.gc_elsewhere,
            )
        self.managed = self.host.managed
        self.host.active_builds = self.engine.active_builds
        #: The scheduler's race over the substituters; the instance sets it at start.
        self.substitution_queue: SubstitutionQueue | None = None
        #: Each layer's big lock (:func:`open_local_store`), held shared while a store with no daemon is open.
        self._big_locks: list[int] = []
        #: What tells another start that this process runs; ``None`` while this store writes nothing.
        self._run_lock: unclean.RunLock | None = None
        #: The store's ``auto-optimise-store``, read at :meth:`start`: the handshake asks it with no wait.
        self._optimises = False
        #: ``False`` while a probe of the sandbox has no answer.
        self._proof_complete = True
        # `min-free` measures this machine's disk, which holds none of a bucket store's paths.
        self.auto_gc = (
            None
            if self.bucket is not None or self.engine.gc_elsewhere
            else AutoGcService.on_disk(
                self.engine,
                self.layout.real_store_dir,
                self._background.spawn,
            )
        )
        self.router = EngineWrites(
            self.engine,
            str(self.store_id),
            self.add_path_info,
            before_import=None if self.auto_gc is None else self.auto_gc.before_import,
        )
        #: The store whose paths this one takes in when a read names one (``docs/design/store-seed.md``).
        self.seed = None if spec.seed is None else Seed.from_url(spec.seed, str(self.store_id), spec.settings)

    @property
    def gc_waits_for(self) -> str | None:
        """The engine's."""
        return self.engine.gc_waits_for

    # ── The host ───────────────────────────────────────────────────

    @property
    def daemon_client(self) -> NoDaemonStore:
        return self.host

    @property
    def optimise_progress(self) -> OptimiseProgress | None:
        optimiser = self.engine.optimiser
        return None if optimiser is None else optimiser.progress

    @property
    def sync_state(self) -> SyncState | None:
        if not self.engine.keeps_files:
            return None
        return SyncState(configured=self._sync, steps=self.engine.background_sync)

    @property
    def database_queues(self) -> dict[str, DatabaseSlots]:
        return self.engine.db.queues

    @property
    def local_builder(self) -> NoDaemonStore | None:
        """pynixd's own builder; none for a store with no files here."""
        return None if self.bucket is not None else self.host

    @property
    def features(self) -> AbstractSet[str]:
        return self.host.features

    @property
    def feature_matrix(self) -> dict[str, set[str]]:
        return self.host.feature_matrix

    @property
    def proven_feature_matrix(self) -> dict[str, set[str]] | None:
        """:meth:`SandboxBuilder.probe`'s matrix; a daemon's own comes from nix.conf or its probe, which no build here proved.

        ``None`` while a probe has no answer: a peer takes a proof as all that this machine builds.
        """
        if self._probes_own_builder() and self._proof_complete:
            return self.host.feature_matrix
        return None

    @property
    def builds_itself(self) -> bool:
        """With pynixd's sandbox, or with no active database and a daemon under the host, which then takes op 36
        (:meth:`own_answer`). :meth:`own_build_derivation` refuses every build otherwise."""
        return self.sandbox_builder is not None or (not self.db.active and self.host.runs_daemon)

    def _probes_own_builder(self) -> bool:
        return self.host.probes_own_builder and self.sandbox_builder is not None

    @property
    def is_healthy(self) -> bool:
        return self.host.is_healthy

    @property
    def in_flight(self) -> int:
        return self.host.in_flight

    @property
    def version(self) -> int:
        return self.host.version

    @property
    def keeps_provenance(self) -> bool:
        """The database keeps it, when pynixd reads one with the column."""
        db = self.engine.db
        return db.active and db.sql.nix.provenance

    @property
    def takes_deltas(self) -> bool:
        """Files on this machine, ``auto-optimise-store`` (the hits come from ``.links``), and a database that writes."""
        return self._optimises and self.engine.keeps_files and self.engine.writable and not self.storage.read_only

    @property
    def gives_deltas(self) -> bool:
        """Files on this machine, and ``auto-optimise-store``: the ``.links`` index names most files of a manifest, so
        a query hashes few. Without it, each query would hash the whole path."""
        return self._optimises and self.engine.keeps_files

    async def trust_policy(self) -> TrustPolicy:
        return await self.host.trust_policy()

    async def daemon_header(self) -> DaemonHeader:
        return await self.host.daemon_header()

    async def read_nix_config(self) -> dict[str, Any]:
        return await self.host.read_nix_config()

    async def probe(self) -> None:
        await self.host.probe()

    def transfer_conn(self, options: SetOptionsRequest | None = None) -> AbstractAsyncContextManager[Connection]:
        return self.host.transfer_conn(options)

    async def retire_idle_connections(self) -> int:
        return await self.host.retire_idle_connections()

    async def op_sign_path_info(self, request: Any, suppress_last: bool = False, conn: Connection | None = None) -> Any:
        """SignPathInfo (op 107) on the host. With no daemon the instance :class:`Signer` signs (nixidae/nixidae#1742)."""
        return await self.host.op_sign_path_info(request, suppress_last=suppress_last, conn=conn)

    # The five operations `Store` declares abstract. `execute` never reaches
    # them: it gives the host every operation the engine does not answer.

    async def op_is_valid_path(self, request: Any, suppress_last: bool = False) -> Any:
        return await self.host.op_is_valid_path(request, suppress_last=suppress_last)

    async def op_query_path_info(self, request: Any, suppress_last: bool = False) -> Any:
        return await self.host.op_query_path_info(request, suppress_last=suppress_last)

    async def op_query_path_from_hash_part(self, request: Any, suppress_last: bool = False) -> Any:
        return await self.host.op_query_path_from_hash_part(request, suppress_last=suppress_last)

    async def op_query_valid_paths(self, request: Any, suppress_last: bool = False) -> Any:
        return await self.host.op_query_valid_paths(request, suppress_last=suppress_last)

    async def op_nar_from_path(self, request: Any, suppress_last: bool = False) -> Any:
        return await self.host.op_nar_from_path(request, suppress_last=suppress_last)

    async def read_nar(self, path: StorePath, nar_size: int) -> AsyncGenerator[bytes]:
        """The NAR of *path*, dumped from the store's files (:class:`NarReader`)."""
        async with NarReader(self, dump_from=self) as nars, contextlib.aclosing(nars.read(path, nar_size)) as chunks:
            async for chunk in chunks:
                yield chunk

    @property
    def root_writer(self) -> RootWriter:
        """The host's writer, which the engine shares: one per state directory."""
        return self.host.root_writer

    @property
    def db(self) -> LocalStoreDB:
        """The engine's database. :meth:`start` replaces it; a start that fails before then still reaches :meth:`close`."""
        return self.engine.db

    async def read_derivation(self, drv_store_path: StorePath | str) -> Derivation | None:
        """The engine's parse of the file."""
        return await self.engine.read_derivation(str(drv_store_path))

    async def read_derivations(self, drv_store_paths: Iterable[str]) -> dict[str, Derivation | None]:
        """On one worker thread: file by file, a request for 2,400 derivations filled the pool (nixidae/nixidae#2420)."""
        if not self.engine.keeps_files or self.engine.lower is not None:
            return await super().read_derivations(drv_store_paths)
        found: dict[str, Derivation | None] = {}
        unread = iter(list(drv_store_paths))
        while some := await anyio.to_thread.run_sync(
            load_drv_files, unread, self.engine.layout, drv_walk.SLICE_SECONDS
        ):
            found |= some
        return found

    async def output_hashes(self, parsed: Derivation) -> OutputHashes | None:
        """With what the store database keeps of the inputs (:mod:`pynixd_store.drv_hash_table`).

        A client that builds derivations which are valid already adds none, so this writes the missing rows too. The walk
        has one worker thread. File by file, 159 goals right after a hand-over had 39 of the 40, with 1,525 calls waiting.
        """
        known = Known(self.engine.db.drv_hashes)
        if self.engine.keeps_files:
            await drv_walk.fill(parsed, self.engine.layout, known)
        hashes = await output_hashes(parsed, self.read_derivation, known=known)
        self.engine.db.drv_hashes.note(known.paths())
        return hashes

    # ── Nix's store methods, over the engine ─────────────────────────

    async def query_path_infos(self, paths: Iterable[StorePath]) -> list[ValidPathInfo]:
        """The info of each of *paths* the store holds: the database, never the path-info cache."""
        names = [str(path) for path in paths]
        if not names:
            return []
        infos = await self.engine.query_path_infos(names)
        if self.seed is not None and len(infos) < len(names):
            found = {str(info.path) for info in infos}
            if taken := await self._from_seed([name for name in names if name not in found]):
                infos.extend(await self.engine.query_path_infos(sorted(taken)))
        return infos

    async def signed_by(self, key: str, paths: Collection[StorePath]) -> set[StorePath]:
        if not paths:
            return set()
        infos = await self.engine.query_path_infos([str(path) for path in paths])
        return {info.path for info in infos if any(sig.name == key for sig in info.info.sigs)}

    async def _from_seed(self, paths: Iterable[str]) -> set[str]:
        """Of *paths*, which the store lacks, those its seed holds, taken in now; none without a seed."""
        if self.seed is None:
            return set()

        async def own(names: Iterable[StorePath]) -> set[StorePath]:
            return await self.engine.query_valid_paths(str(name) for name in names)

        held = await self.seed.take_in([StorePath(path=path) for path in paths], self.router, own)
        return {str(path) for path in held}

    async def query_all_valid_paths(self) -> set[StorePath]:
        """``queryAllValidPaths``."""
        return await self.engine.query_all_valid_paths()

    async def query_referrers(self, path: StorePath) -> set[StorePath]:
        """``queryReferrers``."""
        return await self.engine.query_referrers(str(path))

    async def query_valid_derivers(self, path: StorePath) -> set[StorePath]:
        """``queryValidDerivers``."""
        return await self.engine.query_valid_derivers(str(path))

    def garbage_planner(self) -> GarbagePlanner:
        return GarbagePlanner(self.layout, self.db, asked=self.engine.asked, sync_files=self.engine.sync_files)

    async def query_closure_sizes(self, paths: Iterable[StorePath]) -> dict[StorePath, int]:
        """From the database alone: a placement asks once per build, and needs no info but the size."""
        return await self.engine.query_closure_sizes([str(path) for path in paths])

    async def query_path_from_nar_hash(self, nar_hash: str) -> StorePath | None:
        """The database's index, or ``None`` when pynixd reads no database."""
        if not self.engine.db.active:
            return None
        return await self.engine.query_path_from_nar_hash(nar_hash)

    async def find_roots(self) -> list[tuple[str, str]]:
        """``findRoots``, uncensored (``gc.cc:319``): each link and the path it names.

        As on the daemon route (:meth:`find_roots` of :class:`DaemonStore`), the host's idle
        pooled workers go first: each holds a temporary root for each path it
        took, which no client holds. Nix tidies in the walk, and so does pynixd.
        """
        await self.host.retire_idle_connections()
        return await self.engine.find_roots(tidy=True)

    async def contents_good(self, path: str) -> bool:
        """``Worker::pathContentsGood`` (``worker.cc:553``) without its cache and its lines."""
        return await self.engine.contents_good(path)

    async def import_settings(self) -> ImportSettings:
        """What ``addToStore`` reads of this store's Nix settings. Read once, as the daemon reads them."""
        return await self.engine.settings()

    async def nar_pieces(self, path: StorePath) -> AsyncGenerator[bytes]:
        """The NAR of *path*, as the engine holds it (:meth:`StoreEngine.nar_pieces`)."""
        async with contextlib.aclosing(self.engine.nar_pieces(path)) as pieces:
            async for piece in pieces:
                yield piece

    # ── Writes, on the engine ──────────────────────────────────────

    async def add_to_store(
        self, info: ValidPathInfo, source: Source, *, repair: bool = False, dont_check_sigs: bool = False
    ) -> None:
        """Op 39 on the engine."""
        write = Write(op="AddToStoreNar", repair=repair, info=info)
        with detached():
            await self.router.add_to_store(write, source, dont_check_sigs=dont_check_sigs, client=WriteClient())

    async def add_multiple_to_store(
        self,
        count: int,
        paths: AsyncIterator[tuple[ValidPathInfo, Source]],
        *,
        repair: bool = False,
        dont_check_sigs: bool = False,
    ) -> None:
        """Op 44 on the engine."""
        write = Write(op="AddMultipleToStore", repair=repair)
        with detached():
            await self.router.add_multiple_to_store(
                write, count, paths, dont_check_sigs=dont_check_sigs, client=WriteClient()
            )

    async def add_text_to_store(
        self, name: str, text: bytes, references: AbstractSet[str], *, root: Root | None = None
    ) -> str:
        """``Store::addTextToStore``: an AddToStore of ``text:sha256`` on the engine.

        A text that is there already ends at one shared read. Goals store the same resolved derivation again and again:
        2,398 adds a minute, up to 257 at once, each with a pooled connection for an info that nobody wants
        (nixidae/nixidae#2401).
        """
        refers = frozenset(references)
        path, there = await rooted_text(self.engine, name, text, refers, root or no_root)
        if there:
            return path

        async def body() -> AsyncIterator[bytes]:
            yield text

        async def unsigned(info: ValidPathInfo, conn: Connection | None) -> ValidPathInfo:
            return info

        with detached():
            async with Pieces(body()) as source:
                info = await self.router.add_to_store_from_dump(
                    Write(op="AddToStore", dump=Dump(name, "text:sha256", refers)),
                    source,
                    client=WriteClient(),
                    sign=unsigned,
                )
        return str(info.path)

    async def add_signatures(self, path: StorePath, sigs: Iterable[Signature]) -> None:
        """AddSignatures (op 37) on the engine."""
        await self.router.add_signatures(str(path), sigs)

    async def register_valid_paths(self, infos: Iterable[ValidPathInfo]) -> None:
        """Make *infos* valid in Nix's own tables, as ``LocalStore::registerValidPaths`` does."""
        await self.engine.register_valid_paths(infos)

    # ── The wire answers ───────────────────────────────────────────

    #: pynixd's answer to each operation it can answer, by op code.
    OWNED: ClassVar[dict[int, str]] = {
        1: "own_is_valid_path",
        6: "own_query_referrers",
        14: "own_find_roots",
        23: "own_query_all_valid_paths",
        26: "own_query_path_info",
        29: "own_query_path_from_hash_part",
        31: "own_query_valid_paths",
        38: "own_nar_from_path",
        10: "own_ensure_path",
        7: "own_add_to_store",
        39: "own_add_to_store_nar",
        44: "own_add_multiple_to_store",
        12: "own_add_indirect_root",
        37: "own_add_signatures",
        47: "own_add_perm_root",
        32: "own_query_substitutable_paths",
        21: "own_query_substitutable_path_info",
        30: "own_query_substitutable_path_infos",
        33: "own_query_valid_derivers",
        41: "own_query_derivation_output_map",
        42: "own_register_drv_output",
        45: "own_add_build_log",
        34: "own_optimise_store",
        35: "own_verify_store",
        20: "own_collect_garbage",
        43: "own_query_realisation",
        # The scheduler calls the sandbox builder's `local_build_settings` and `build_here` itself.
        36: "own_build_derivation",
        BuildWithTermsRequest.op: "own_build_derivation",
    }

    #: Batch operations that the engine answers. Upstream Nix has no such operation.
    #: Op 50 is Determinate Nix's; the rest are pynixd's own. The scheduler answers op 48.
    EXTENDED: ClassVar[dict[int, str]] = {
        50: "op_query_path_infos",
        104: "op_query_closure",
        105: "op_query_closure_with_info",
        106: "op_query_derivation_output_map_batch",
    }

    async def own_answer(self, owned: str, request: WireRequest, suppress_last: bool) -> Any:
        """pynixd's answer, or ``None`` where it has none, and the host refuses."""
        if not self.db.active:
            return None
        method = getattr(self, owned)
        try:
            return await method(request, suppress_last=suppress_last)
        except LowerPathNeedsSync:
            return None

    async def own_ensure_path(self, request: Any, suppress_last: bool = False) -> Any:
        """None: ``DaemonProxy.execute`` runs the goals for this store (``goals/substitute_paths.py``)."""
        return None

    async def own_nar_from_path(self, request: Any, suppress_last: bool = False) -> Any:
        """None: a NAR is a stream, which :class:`NarFromPathHandler` takes from :meth:`nar_pieces` on this route."""
        return None

    async def own_add_to_store(self, request: Any, suppress_last: bool = False) -> Any:
        """None: the dump follows the request, and :class:`AddToStoreHandler` adds it with ``store/add.py``."""
        return None

    async def own_add_to_store_nar(self, request: Any, suppress_last: bool = False) -> Any:
        """None: the NAR follows the request, and :class:`AddToStoreNarHandler` imports it with ``store/add.py``."""
        return None

    async def own_add_multiple_to_store(self, request: Any, suppress_last: bool = False) -> Any:
        """None: the paths follow the request, and :class:`AddMultipleToStoreHandler` imports each with ``store/add.py``."""
        return None

    async def own_add_indirect_root(self, request: Any, suppress_last: bool = False) -> Any:
        """None: :class:`AddIndirectRootHandler` adds the root through the write router."""
        return None

    async def own_add_signatures(self, request: Any, suppress_last: bool = False) -> Any:
        """None: :class:`AddSignaturesHandler` merges the signatures through the write router."""
        return None

    async def own_add_perm_root(self, request: Any, suppress_last: bool = False) -> Any:
        """None: :class:`AddPermRootHandler` adds the root through the write router, with the session's temporary root."""
        return None

    async def own_add_build_log(self, request: Any, suppress_last: bool = False) -> Any:
        """None: :class:`AddBuildLogHandler` records the log through the write router, after the framed body."""
        return None

    async def own_optimise_store(self, request: Any, suppress_last: bool = False) -> Any:
        """None: :class:`OptimiseStoreHandler` deduplicates the store through the write router, holding each path."""
        return None

    async def own_verify_store(self, request: Any, suppress_last: bool = False) -> Any:
        """None: :class:`VerifyStoreHandler` verifies the store through the write router, under the GC read lock."""
        return None

    async def own_collect_garbage(self, request: Any, suppress_last: bool = False) -> Any:
        """None: :class:`CollectGarbageHandler` collects through the write router, under the GC write lock."""
        return None

    async def own_build_derivation(self, request: Any, suppress_last: bool = False) -> Any:
        """pynixd's sandbox builds it (:meth:`SandboxBuilder.build_derivation`).

        The scheduler refuses what no store builds when it places it; op 36 here has no scheduler.
        """
        if self.sandbox_builder is not None:
            return await self.sandbox_builder.build_derivation(request)
        return input_rejected(
            f"store {magenta(self.store_id)} keeps no files on this machine, so pynixd builds nothing into it, "
            "and it runs no daemon: a build needs a remote builder"
        )

    async def own_is_valid_path(self, request: Any, suppress_last: bool = False) -> Any:
        """IsValidPath, from the engine. The session's synchronous reader answers when it can: it skips the
        :mod:`aiosqlite` thread hop, which is most of the cost, and one build asks once for each derivation of its closure."""
        from pynixd.serde import IsValidPathResponse

        path = str(request.path)
        valid = await self.engine.is_valid_path(path, reader=session_reader(self.db))
        return IsValidPathResponse.fast(valid=valid or path in await self._from_seed([path]))

    async def own_query_path_info(self, request: Any, suppress_last: bool = False) -> Any:
        """QueryPathInfo: the engine's database, never the path-info cache.

        Another process writes the same database: the host's daemon on a node
        that shares the host's ``/nix``, and its collector deletes paths this
        process never hears of. A cached entry then answers valid for up to
        300 s for a path that is gone (nixkube's ``ciStoreServer`` guest test,
        2026-11-28). The session reader answers in microseconds, so the cache
        buys nothing here.
        """
        from pynixd.serde import QueryPathInfoResponse

        path = str(request.path)
        info = await self.engine.query_path_info(path, reader=session_reader(self.db))
        if info is None and await self._from_seed([path]):
            info = await self.engine.query_path_info(path)
        if info is None:
            return QueryPathInfoResponse.fast(valid=False)
        return QueryPathInfoResponse.fast(valid=True, info=info.info)

    async def own_query_all_valid_paths(self, request: Any, suppress_last: bool = False) -> Any:
        """QueryAllValidPaths, from the engine."""
        from pynixd.serde import QueryAllValidPathsResponse

        return QueryAllValidPathsResponse(paths=await self.query_all_valid_paths())

    async def own_query_referrers(self, request: Any, suppress_last: bool = False) -> Any:
        """QueryReferrers (``daemon.cc:397``), from the engine."""
        from nix_daemon_protocol.query_referrers import QueryReferrersResponse

        return QueryReferrersResponse.fast(paths=await self.query_referrers(request.path))

    async def own_query_valid_derivers(self, request: Any, suppress_last: bool = False) -> Any:
        """QueryValidDerivers (``daemon.cc:398``), from the engine."""
        from nix_daemon_protocol.query_valid_derivers import QueryValidDeriversResponse

        return QueryValidDeriversResponse.fast(paths=await self.query_valid_derivers(request.path))

    async def own_query_realisation(self, request: Any, suppress_last: bool = False) -> Any:
        """QueryRealisation: the build trace of one derivation output, in both wire shapes.

        The table and its key follow the shape this store's daemon reads, the
        way :meth:`query_realisation` of :class:`DaemonStore` turns the request. Without
        ``ca-derivations`` there is none to read: ``Store::queryRealisation`` answers
        nothing (``store-api.cc:657``).
        """
        from nix_daemon_protocol.query_realisation import QueryRealisationResponse

        from .daemon import answer_in_both_shapes

        if "ca-derivations" not in (await self.trust_policy()).experimental_features:
            return QueryRealisationResponse()
        if self.host.query_this_store_cannot_key(request):
            return QueryRealisationResponse()
        shaped = await self.host.request_in_the_shape_this_store_reads(request)
        by_path = FEATURE_REALISATION_WITH_PATH in self.features
        if by_path:
            keyed = shaped.keyed_drv_output
            drv, output_name = keyed.drv_path.name, keyed.output_name
        else:
            drv_output = shaped.drv_output
            drv, output_name = drv_output.drv_hash, drv_output.output_name
        found = await self.engine.query_realisation(drv, output_name, by_path=by_path)
        if found is None:
            found = await self._realisation_from_seed(shaped, drv, output_name, by_path=by_path)
        if found is None:
            return QueryRealisationResponse()
        out_path, signatures = found
        if by_path:
            response = QueryRealisationResponse(
                present=1, realisation=UnkeyedRealisation(out_path=out_path, signatures=set(signatures))
            )
        else:
            response = QueryRealisationResponse(
                realisations=[Realisation(id=shaped.drv_output, out_path=out_path, signatures=signatures)]
            )
        return answer_in_both_shapes(response, request)

    async def _realisation_from_seed(
        self, shaped: Any, drv: str, output_name: str, *, by_path: bool
    ) -> tuple[StorePath, list[Signature]] | None:
        """The seed's realisation of an output the catalog lacks, taken in with its output path; ``None`` without one.

        A path read takes a seed path in (:meth:`_from_seed`), and a realisation must come the same way: the seed's database
        holds the build trace of every floating content-addressed output, and a catalog without it builds each one
        again (sg1, 2026-12-14: 433 builds in one deploy). The output path comes in first, so the catalog never names
        a path it lacks. nixidae/nixidae#1925.

        The seed is asked as a substituter is (:meth:`find_realisation`), which needs the derivation's path: a request in
        the old shape alone, which carries only the hash, gets the catalog's answer.
        """
        keyed = shaped.keyed_drv_output
        if self.seed is None or keyed is None:
            return None
        key = shaped.drv_output or DrvOutput(drv_hash="", output_name=output_name)
        found = await self.seed.realisation(key, keyed.drv_path, by_path=by_path)
        if found is None or found.out_path is None:
            return None
        out_path, signatures = found.out_path, found.signatures
        if not await self.engine.query_valid_paths([str(out_path)]) and not await self._from_seed([str(out_path)]):
            return None
        await self.engine.register_drv_output(drv, output_name, str(out_path), signatures, by_path=by_path)
        return await self.engine.query_realisation(drv, output_name, by_path=by_path)

    async def own_register_drv_output(self, request: Any, suppress_last: bool = False) -> Any:
        """RegisterDrvOutput: record one build-trace entry, as ``LocalStore::registerDrvOutput`` does.

        The table and its key follow the shape this store's daemon reads, the
        way :meth:`register_drv_output` of :class:`DaemonStore` turns the request. Without
        ``ca-derivations`` it refuses as ``registerDrvOutput`` does (``local-store.cc:656``).
        This op runs through :meth:`execute` on both the client wire and the scheduler's
        own registration (``goals/ensure.py``).
        """
        from nix_daemon_protocol.register_drv_output import RegisterDrvOutputResponse

        if "ca-derivations" not in (await self.trust_policy()).experimental_features:
            raise PynixdError(missing_feature("ca-derivations"))
        shaped = await self.host.request_in_the_shape_this_store_reads(request)
        by_path = FEATURE_REALISATION_WITH_PATH in self.features
        if by_path:
            keyed, unkeyed = shaped.keyed_drv_output, shaped.unkeyed_realisation
            drv_key, output_name, out_path, sigs = (
                keyed.drv_path.name,
                keyed.output_name,
                str(unkeyed.out_path),
                unkeyed.signatures,
            )
        else:
            realisation = shaped.realisation
            drv_key, output_name, out_path, sigs = (
                realisation.id.drv_hash,
                realisation.id.output_name,
                str(realisation.out_path),
                realisation.signatures,
            )
        await self.engine.register_drv_output(drv_key, output_name, out_path, sigs, by_path=by_path)
        return RegisterDrvOutputResponse()

    # The route of ops 32, 21 and 30 names these methods (`OWNED`).
    async def own_query_substitutable_paths(self, request: Any, suppress_last: bool = False) -> Any:
        """QuerySubstitutablePaths over the goals' queue (:func:`substitutable.substitutable_paths`)."""
        return await substitutable.substitutable_paths(self.substitution_queue, request)

    async def own_query_substitutable_path_info(self, request: Any, suppress_last: bool = False) -> Any:
        """QuerySubstitutablePathInfo over the goals' queue (:func:`substitutable.substitutable_path_info`)."""
        return await substitutable.substitutable_path_info(self.substitution_queue, request)

    async def own_query_substitutable_path_infos(self, request: Any, suppress_last: bool = False) -> Any:
        """QuerySubstitutablePathInfos over the goals' queue (:func:`substitutable.substitutable_path_infos`)."""
        return await substitutable.substitutable_path_infos(self.substitution_queue, request)

    async def delete_dead(self, paths: list[str], on_delete: OnDelete | None = None) -> DeadDeleted:
        """:meth:`PolicyGcStore.delete_dead` on the engine: one CollectGarbage request, its links pruned as the paths die.

        Not groups of 100 with a bisect of each refusal, as a Nix daemon needs: one Nix call over a whole batch
        goes silent for minutes (#10). The engine has no daemon to go silent.

        A collection that stops leaves the path it was at invalid, with files on disk that no later plan names. The
        next one that ends well deletes them (:meth:`_delete_leftovers`).
        """
        if not paths:
            raise ValueError("an empty DELETE_DEAD is the whole store")
        whole = False
        try:
            response = await self._collect_named(paths, on_delete, spare=Spare.ASKED)
            whole = True
            result = DeadDeleted(frozenset(str(path) for path in response.paths_deleted), response.bytes_freed, False)
        except (PynixdError, DatabaseError):
            # A failed unlink stops the collection with the paths before it gone, as Nix's does.
            log.warning("gc_engine_collection_failed", paths=len(paths), exc_info=True)
            valid = {str(path) for path in await self.engine.query_valid_paths(paths)}
            return DeadDeleted(frozenset(paths) - valid, 0, True)
        finally:
            if not whole:
                self._leftovers.update(dict.fromkeys(paths))
            for path in paths:
                self.forget_path_info(path)
        await self._delete_leftovers()
        return result

    async def _collect_named(
        self, paths: list[str], on_delete: OnDelete | None = None, *, spare: Spare = Spare.NOTHING
    ) -> CollectGarbageResponse:
        """One DELETE_DEAD of *paths*, its links pruned as the paths die."""
        request = CollectGarbageRequest(
            action=GCAction.DELETE_DEAD,
            paths_to_delete=set(),
            gc_paths=GCPaths(paths={StorePath(path) for path in paths}),
            ignore_liveness=False,
            max_freed=_MAX_FREED,
            obsolete1=0,
            obsolete2=0,
            obsolete3=0,
        ).with_both_shapes()
        return await self.router.collect_garbage(request, links=LinksCleanup.DYING, on_delete=on_delete, spare=spare)

    async def _delete_leftovers(self) -> None:
        """Delete what stopped collections left on disk, at most :data:`_LEFTOVERS_PER_PASS`, one collection each.

        One each, and the refused ones last the next time: a file that never goes must hold back no other. A process
        that ends forgets them, and a whole-store collection deletes them, as Nix's does.
        """
        if not self._leftovers:
            return
        if not self.engine.keeps_files:
            # `BucketContent.remove` keeps its own.
            self._leftovers.clear()
            return
        store_dir = self.engine.layout.real_store_dir
        try:
            valid = {str(path) for path in await self.engine.query_valid_paths(list(self._leftovers))}
            invalid = [path for path in self._leftovers if path not in valid]
            left = await anyio.to_thread.run_sync(
                lambda: [path for path in invalid if os.path.lexists(store_dir / StorePath(path).name)]
            )
            self._leftovers = dict.fromkeys(left)
            for path in left[:_LEFTOVERS_PER_PASS]:
                del self._leftovers[path]
                try:
                    await self._collect_named([path])
                except PynixdError as error:
                    self._leftovers[path] = None
                    log.warning("gc_leftover_kept", path=path, error=str(error))
                else:
                    log.info("gc_leftover_deleted", path=path)
        except DatabaseError:
            log.warning("gc_leftovers_unread", exc_info=True)

    async def own_find_roots(self, request: Any, suppress_last: bool = False) -> Any:
        """FindRoots: every root and the links that name it, uncensored (``gc.cc:319``).

        The handler censors for an untrusted client.
        """

        from nix_daemon_protocol.find_roots import FindRootsEntry, FindRootsResponse

        roots = await self.find_roots()
        return FindRootsResponse.fast(roots=[FindRootsEntry(link=link, target=path) for link, path in roots])

    async def own_query_derivation_output_map(self, request: Any, suppress_last: bool = False) -> Any:
        """QueryDerivationOutputMap: the outputs of a derivation (``store-api.cc:467``).

        ``DerivationOutputs`` holds the outputs whose path is known statically.
        With ``ca-derivations``, each output of the derivation then takes its
        realisation, and an output with none and no row maps to the empty
        path (``outputs-query.cc:119``). Nix master keys the realisation by the
        derivation path; Nix 2.34 by the hash of each output
        (``staticOutputHashes``, ``store-api.cc:406`` of 2.34).

        A derivation that is not valid gets Nix's refusal of ``queryValidPathId``
        (``local-store.cc:900``), with or without a daemon. With ``ca-derivations``, a
        valid path that is no derivation gets the refusal of ``readDerivationCommon``
        (``store-api.cc:1191``); without, the empty map. One whose file is gone, or
        whose hashes the closure cannot give, goes to the daemon.
        """
        from nix_daemon_protocol.query_derivation_output_map import QueryDerivationOutputMapResponse

        items = await self.engine.query_static_derivation_outputs(str(request.path))
        if items is None:
            raise PynixdError(f"path '{magenta(str(request.path))}' is not valid")
        if "ca-derivations" not in (await self.trust_policy()).experimental_features:
            return QueryDerivationOutputMapResponse.fast(items=items)

        parsed = await self.read_derivation(request.path)
        if parsed is None:
            return None
        by_path = FEATURE_REALISATION_WITH_PATH in self.features
        if by_path:
            keys = {output.output_name: request.path.name for output in parsed.outputs}
        else:
            hashes = await self.output_hashes(parsed)
            if hashes is None:
                return None
            keys = {name: f"sha256:{digest}" for name, digest in hashes.items()}
        for name, drv in keys.items():
            found = await self.engine.query_realisation(drv, name, by_path=by_path)
            if found is not None:
                items[name] = found[0]
            else:
                items.setdefault(name, StorePath())
        return QueryDerivationOutputMapResponse.fast(items=items)

    async def own_query_valid_paths(self, request: Any, suppress_last: bool = False) -> Any:
        """QueryValidPaths from the catalog, with ``substitute`` ignored as ``LocalStore::queryValidPaths`` does.

        ``local-store.cc:844``. Nix's daemon substitutes before it asks (``daemon.cc:377``); here the proxy
        does that (``goals/substitute_paths.py``), so a flag still set means nothing substitutes for this store.
        """
        from pynixd.serde import QueryValidPathsResponse

        names = [str(path) for path in request.paths]
        valid = await self.engine.query_valid_paths(names)
        if self.seed is not None and len(valid) < len(names):
            valid |= {
                StorePath(path=path)
                for path in await self._from_seed(n for n in names if StorePath(path=n) not in valid)
            }
        return QueryValidPathsResponse(paths=valid)

    async def own_query_path_from_hash_part(self, request: Any, suppress_last: bool = False) -> Any:
        """QueryPathFromHashPart: the valid path whose hash part this is (``local-store.cc:958``).

        A miss is the empty path. A hash part of another length goes to the
        daemon, which refuses it with Nix's own error.
        """
        from pynixd.serde import QueryPathFromHashPartResponse

        if len(request.path) != _HASH_PART_LENGTH:
            return None
        found = await self.engine.query_path_from_hash_part(str(request.path))
        if found is None and self.seed is not None:
            seeded = await self.seed.path_from_hash_part(str(request.path))
            if seeded is not None and await self._from_seed([str(seeded)]):
                found = await self.engine.query_path_from_hash_part(str(request.path))
        return QueryPathFromHashPartResponse.fast(value=found)

    async def op_query_closure(self, request: Any, suppress_last: bool = False) -> Any:
        """QueryClosure, from the engine."""
        from pynixd.serde import QueryClosureResponse

        names = [str(path) for path in request.paths]
        await self._roots_from_seed(names)
        return QueryClosureResponse(paths=await self.engine.query_closure(names))

    async def op_query_closure_with_info(self, request: Any, suppress_last: bool = False) -> Any:
        """QueryClosureWithInfo, from the engine."""
        from pynixd.serde import QueryClosureWithInfoResponse

        if not request.paths:
            return QueryClosureWithInfoResponse(infos=[])
        names = [str(path) for path in request.paths]
        await self._roots_from_seed(names)
        return QueryClosureWithInfoResponse(infos=await self.engine.query_closure_with_info(names))

    async def _roots_from_seed(self, names: list[str]) -> None:
        """Take in from the seed each of *names* the store lacks, before a closure query walks from them."""
        if self.seed is not None:
            valid = await self.engine.query_valid_paths(names)
            await self._from_seed(name for name in names if StorePath(path=name) not in valid)

    async def op_query_path_infos(self, request: Any, suppress_last: bool = False) -> Any:
        """QueryPathInfos: the engine's database, never the path-info cache (:meth:`own_query_path_info` says why)."""
        from pynixd.serde import QueryPathInfosResponse

        return QueryPathInfosResponse(infos=await self.query_path_infos(request.paths))

    async def op_query_derivation_output_map_batch(self, request: Any, suppress_last: bool = False) -> Any:
        """QueryDerivationOutputMapBatch: the engine's static outputs, else the outputs of the parsed derivation."""
        from pynixd.daemon_extensions.query_derivation_output_map_batch import DerivationOutputMapBatchResponse

        if not request.drv_paths:
            return DerivationOutputMapBatchResponse(outputs={})
        result = await self.engine.query_derivation_output_maps(str(p) for p in request.drv_paths)
        for drv_path in request.drv_paths:
            sp = StorePath(path=str(drv_path))
            if sp in result:
                continue
            try:
                parsed = await self.read_derivation(drv_path)
                if parsed is None:
                    continue
                result[sp] = dict(parsed.output_paths().items())
            except FileNotFoundError:
                pass

        return DerivationOutputMapBatchResponse(outputs=result)

    # The wire of an engine store: the host's.

    async def create_conn(self) -> Connection:
        return await self.host.create_conn()

    async def call(
        self,
        request: WireRequest,
        suppress_last: bool = False,
        raise_on_error: bool = False,
        skip_probe: bool = False,
    ) -> Any:
        return await self.host.call(
            request, suppress_last=suppress_last, raise_on_error=raise_on_error, skip_probe=skip_probe
        )

    async def execute(
        self,
        request: WireRequest,
        suppress_last: bool = False,
        skip_probe: bool = False,
        mark: bool = True,
    ) -> Any:
        """Note the paths of *request*, then answer it: the engine's answer on the ``pynixd`` route, else the host's.

        ``mark=False`` is for a caller that marked already. Nix's base defaults (:mod:`wire_adapter`) never answer
        here: the engine answers derivers, and the host refuses a temporary root.
        """
        paths = referenced_paths(request)
        if mark and marking():
            self.db.mark_paths(paths)
        client = answered_client()
        if client is not None:
            return await self._tell(request, paths, client.holder, suppress_last=suppress_last, skip_probe=skip_probe)
        return await self._execute(request, suppress_last=suppress_last, skip_probe=skip_probe)

    async def _tell(
        self,
        request: WireRequest,
        paths: set[str],
        holder: Hashable | None,
        *,
        suppress_last: bool,
        skip_probe: bool,
    ) -> Any:
        """:meth:`_execute`, with *paths*, which the client named, held against a collection (:mod:`pynixd_store.asked`)."""
        asked = self.engine.asked
        if isinstance(request, QueryPathFromHashPartRequest):
            # Only the answer names the path. Held first and read again: a delete may have run in between.
            found = await self._execute(request, suppress_last=suppress_last, skip_probe=skip_probe)
            paths = told_paths(request, found)
            if not paths:
                return found
        elif not paths:
            return await self._execute(request, suppress_last=suppress_last, skip_probe=skip_probe)
        noted = await asked.note(paths, holder)
        response = await self._execute(request, suppress_last=suppress_last, skip_probe=skip_probe)
        asked.forget(paths - told_paths(request, response), noted)
        return response

    async def hold(self, paths: Collection[str], holder: Hashable | None) -> None:
        await self.engine.asked.note(paths, holder)

    def held_by(self, holder: Hashable) -> frozenset[str]:
        return self.engine.asked.held_by(holder)

    def holds_file(self, holder: Hashable) -> str | None:
        return self.engine.asked.file_of(holder)

    def release_holds(self, holder: Hashable) -> None:
        self.engine.asked.release(holder)

    async def _execute(self, request: WireRequest, *, suppress_last: bool, skip_probe: bool) -> Any:
        """The engine's answer, else the host's. With a closed database both refuse, and the client reads why."""
        try:
            return await self._answer(request, suppress_last=suppress_last, skip_probe=skip_probe)
        except (NoDaemonError, DatabaseError) as exc:
            if self.db.active:
                raise
            raise StoreClosed(str(self.store_id), request.name) from exc

    async def _answer(self, request: WireRequest, *, suppress_last: bool, skip_probe: bool) -> Any:
        host = self.host
        if (extended := self.EXTENDED.get(request.op)) is not None:
            if not skip_probe:
                await host.probe()
            if answer := await getattr(self, extended)(request, suppress_last=suppress_last):
                return answer
            return await host.call(request, suppress_last=suppress_last)
        owned = self.OWNED.get(request.op)
        if owned is None:
            return await host.execute(request, suppress_last=suppress_last, skip_probe=skip_probe)
        if not skip_probe:
            await host.probe()
        answer = await self.own_answer(owned, request, suppress_last)
        if answer is not None:
            return answer
        metrics.OP_FALLTHROUGH.labels(store_id=self.store_id, op=request.name).inc()
        return await host.execute(request, suppress_last=suppress_last, skip_probe=True)

    # ── The lifetime ───────────────────────────────────────────────

    def refuses_a_database(self) -> str | None:
        """Why this store must not use SQLite, or ``None`` when it may.

        Only the store URI can answer this, and pynixd builds the managed
        daemon's URI itself -- :meth:`StoreLayout.daemon_arguments` passes ``--store
        <root>`` for a chroot store and nothing at all for a relocated one, and
        both are a plain local store. :attr:`extra_args` is the one way a different
        store reaches the daemon, because it is appended after those arguments
        and a later ``--store`` wins.
        """
        overlay = next((arg for arg in self.host.extra_args if "local-overlay" in arg), None)
        if overlay is not None:
            return (
                f"the daemon is started with {overlay!r}; the store spec's `overlay` names an overlay "
                f"store, so that pynixd reads the lower store too"
            )
        return None

    @contextlib.asynccontextmanager
    async def _run(self) -> AsyncIterator[None]:
        """The host's lifetime holds the engine's: :meth:`start` opens the database while the host runs.

        An overlay's mount is checked first, as Nix checks it when it opens the store
        (``local-overlay-store.cc:49``).
        """
        await anyio.to_thread.run_sync(check_mount, self.layout)
        async with self.host, super()._run():
            yield

    async def start(self, sync_paths: bool = True) -> None:
        """Open the store database. The host is running."""
        if self.bucket is not None:
            await self.bucket.start()
        if self.seed is not None:
            await self.seed.start()
        refusal = self.refuses_a_database()
        if refusal is not None:
            log.warning("local_store_db_refused", store_id=str(self.store_id), reason=refusal)
            self.engine.db = LocalStoreDB.inactive(self.layout)
        else:
            if self.storage.read_only:
                await anyio.to_thread.run_sync(check_read_only_store, self.layout)
            else:
                # pynixd opens the store. An overlay opens its lower store as a plain local store,
                # which makes it (`local-overlay-store.cc:50`).
                config = await self.engine.nix_config()
                layouts = [self.layout]
                if self.engine.lower is not None and self.engine.lower.makes_store:
                    layouts.append(self.engine.lower.layout)
                sqlite = self._postgres is None
                for layout in layouts:
                    self._big_locks.append(
                        await anyio.to_thread.run_sync(
                            functools.partial(
                                open_local_store,
                                layout,
                                config,
                                self.host.nix_version,
                                sqlite=sqlite,
                                check_cancelled=anyio.from_thread.check_cancelled,
                            )
                        )
                    )
            if self._postgres is not None:
                self.engine.db = await store_package.open_postgres_db(self._postgres, self.layout, self.lease)
                if isinstance(self.engine.content, BucketContent):
                    self.engine.content.lease = self.lease
            else:
                self.engine.db = await LocalStoreDB.open(
                    self.layout, migrate=self.migrates, connections=self._connections
                )
            if self.gc_max_age is not None:
                # An access time that is 5 % of the age too old is close enough for the age rule.
                self.engine.db.path_use.touch_resolution_s = min(TOUCH_RESOLUTION_S, self.gc_max_age // 20)
            metrics.STORE_DATABASES.register(self.store_id, self.engine.db)
            schema = self.engine.db.schema
            if schema.newer and not self.storage.read_only:
                await self.engine.db.close()
                self.engine.db = LocalStoreDB.inactive(self.layout)
                raise PynixdError(
                    f"store {self.store_id}: {schema.reason} This pynixd does not start on it, because its collector"
                    " would free nothing: run the newer pynixd, or roll the schema back as that release's upgrade"
                    " notes say (nixidae/nixidae#2195)"
                )
            if schema.older:
                # `Server` waited for the step before this open. A program that opens the store itself did not.
                await self.engine.db.close()
                self.engine.db = LocalStoreDB.inactive(self.layout)
                raise PynixdError(
                    f"store {self.store_id}: {schema.reason}. 'migrate' is off, so another pynixd must make it"
                )
            await self._claim_bucket()
            lower = self.engine.lower
            if lower is not None and self.engine.db.active:
                if await lower.open():
                    if lower.kind is LowerKind.FARM:
                        log.info("lower_store_loaded", store_id=str(self.store_id), paths=len(lower.names))
                elif lower.kind is LowerKind.FARM:
                    raise PynixdError(f"store {self.store_id}: the lower store's database does not open")
                else:
                    # The upper database alone would call each lower path invalid.
                    log.warning("lower_store_db_unavailable", store_id=str(self.store_id))
                    await self.engine.db.close()
                    self.engine.db = LocalStoreDB.inactive(self.layout)
        self.engine.hashes_self_reference_positions = hashes_self_reference_positions(self.host.nix_version)
        self._optimises = (await self.engine.settings()).auto_optimise_store
        if self.engine.writes and self.engine.writable and self.engine.db.active and not self.storage.read_only:
            self._share_bucket_locks()
            await self._start_sync()
            if self.engine.keeps_files:
                self._background.spawn(self._sync_loop)
            if (
                self._deferred_optimise
                and self._optimises
                and self.engine.keeps_files
                and self.engine.db.optimise_queue.usable
            ):
                self.engine.optimiser = DeferredOptimiser(self.engine)
                self._background.spawn(self.engine.optimiser.run)
        self.db.start(self._background)
        sandbox = self.sandbox_builder
        if sandbox is not None and self._probes_own_builder():
            await self._prove(sandbox)
            if not self._proof_complete:
                self._background.spawn(self._prove_later, sandbox)
        elif sandbox is not None and (named := self.host.feature_matrix):
            self.host.feature_matrix = await sandbox.with_own_terms(named)

    async def _prove(self, sandbox: SandboxBuilder) -> None:
        proof = await sandbox.probe()
        self.host.feature_matrix = proof.matrix
        self._proof_complete = proof.complete

    async def _prove_later(self, sandbox: SandboxBuilder) -> None:
        """Probe again what did not answer at :meth:`start`, until it does, and run a scheduling pass for what is new."""
        delay = _PROVE_AGAIN_SECONDS
        while not self._proof_complete:
            await anyio.sleep(delay)
            delay = min(2 * delay, _PROVE_AGAIN_MAX_SECONDS)
            before = self.host.feature_matrix
            await self._prove(sandbox)
            if self.host.feature_matrix != before and self.host.on_capacity is not None:
                self.host.on_capacity()

    async def _claim_bucket(self) -> None:
        """Refuse a bucket this catalog did not write, before anything writes or deletes in it (nixidae/nixidae#1923).

        A bucket that cannot answer refuses the start too (maintainer, 2026-12-26): systemd or Kubernetes starts
        pynixd again, and no write meets a bucket nobody checked.
        """
        content = self.engine.content
        if not isinstance(content, BucketContent) or not self.engine.db.active:
            return
        writable = self.engine.writes and self.engine.writable and not self.storage.read_only
        try:
            await content.claim(writable=writable)
        except ForeignBucket:
            await self._refuse_database()
            raise
        except (BucketFault, DatabaseError) as exc:
            await self._refuse_database()
            raise PynixdError(
                f"store {self.store_id}: pynixd does not start on a bucket it has not checked, and the check of"
                f" its id failed: {exc} (nixidae/nixidae#1923)"
            ) from exc

    async def _refuse_database(self) -> None:
        await self.engine.db.close()
        self.engine.db = LocalStoreDB.inactive(self.layout)

    def _share_bucket_locks(self) -> None:
        """A second pynixd on this bucket, during a hand-over, waits for the path locks of this one (nixidae/nixidae#2154)."""
        content = self.engine.content
        if not isinstance(content, BucketContent):
            return
        shared = self.engine.db.backend.shared_locks()
        if shared is None:
            log.warning("bucket_path_locks_not_shared", store_id=str(self.store_id))
            return
        shared.start(self._background)
        content.share_locks(shared)

    async def _start_sync(self) -> None:
        """Check the paths that a stop of the machine may have damaged, and start the steps that sync new ones.

        docs/design/unsynced-paths.md. Beside another pynixd it checks nothing: the machine has not stopped since
        that one started.
        """
        keeps_files = self.engine.keeps_files
        if self._sync == "background":
            if not (await self.engine.settings()).fsync_metadata:
                # `fsync-metadata = false` sets SQLite's `synchronous = OFF`: a crash can damage the database, and no
                # row in it proves anything.
                raise PynixdError(f"store {self.store_id}: sync = background needs fsync-metadata")
            if not keeps_files:
                log.info("background_sync_ignored", store_id=str(self.store_id), reason="the store keeps no files here")
        steps = None
        if keeps_files:
            steps = await anyio.to_thread.run_sync(
                functools.partial(
                    BackgroundSync,
                    self.engine.db.unsynced,
                    self.layout.real_store_dir,
                    background=self._sync == "background",
                )
            )
        state_dir = self.layout.state_dir
        check = StartCheck(str(self.store_id))
        async with unclean.checking(state_dir, check.waits):
            found = await anyio.to_thread.run_sync(unclean.find, state_dir)
            checked = not found.live and await self._check_store(found.last, check, steps)
            # Not before the check: a start that ends during it closes the store, and the last step of
            # :meth:`finish_sync` would delete the rows of paths that nobody checked.
            self.engine.background_sync = steps
            # The paths of an older pynixd have no row, and the check may have read them from memory.
            covered = await self._sync_step(always=found.last is not None)
            # The files of the dead runs go last: a machine that stops before that leaves them to the next start.
            if checked and covered:
                await anyio.to_thread.run_sync(unclean.remove, found.dead)
            self._run_lock = await anyio.to_thread.run_sync(unclean.RunLock, state_dir)

    async def _check_store(self, marker: int | None, check: StartCheck, steps: BackgroundSync | None) -> bool:
        """Whether the store could be checked. *marker* is the last heartbeat of an older pynixd that did not stop."""
        started = time.monotonic()
        check.goes_on()
        since = None if marker is None else max(0, marker - unclean.WRITEBACK_MARGIN)
        repaired = await self.engine.check_after_unclean_stop(since, check.progress)
        if repaired is None:
            # The store directory is not mounted. Another pynixd would find this one running, and check nothing.
            if steps is not None:
                await steps.fail()
            return False
        if steps is not None and self.engine.db.unsynced.usable:
            await self.engine.db.unsynced.unblock()
        removed, kept = repaired
        if check.paths or removed or kept:
            log.warning(
                "unclean_stop_checked",
                store_id=str(self.store_id),
                paths=check.paths,
                since=since,
                removed=removed,
                kept=kept,
                seconds=round(time.monotonic() - started, 2),
            )
        for path in kept:
            log.error("unclean_stop_damaged_path_kept", store_id=str(self.store_id), path=path)
        return True

    async def _sync_step(self, *, always: bool = False) -> bool:
        """:meth:`BackgroundSync.step <pynixd_store.background_sync.BackgroundSync.step>`, and the metric."""
        steps = self.engine.background_sync
        if steps is None:
            return True
        done = await steps.step(always=always)
        if steps.waiting is not None:
            metrics.UNSYNCED_PATHS.labels(store_id=str(self.store_id)).set(steps.waiting)
        return done

    async def _sync_loop(self) -> None:
        while True:
            await anyio.sleep(STEP_SECONDS)
            await self._sync_step()

    async def finish_sync(self) -> None:
        """The last step, at a clean stop. A second call does nothing.

        :meth:`Server.close <pynixd.instance.Server.close>` calls it once nothing writes the store, and before it closes
        the store's database, which a step reads.
        """
        steps = self.engine.background_sync
        if steps is None:
            return
        with anyio.CancelScope(shield=True):
            with anyio.move_on_after(SYNC_STOP_SECONDS) as bound:
                await self._sync_step()
            if bound.cancelled_caught:
                log.warning("background_sync_stop_step_late", store_id=str(self.store_id), seconds=SYNC_STOP_SECONDS)
            self.engine.background_sync = None
            await anyio.to_thread.run_sync(steps.close)

    async def close(self) -> None:
        """Sync the last paths, close the SQLite databases, and let go of the locks."""
        await self.finish_sync()
        run_lock, self._run_lock = self._run_lock, None
        if run_lock is not None:
            with anyio.CancelScope(shield=True):
                await anyio.to_thread.run_sync(run_lock.release)
        await self.db.close()
        if self.engine.lower is not None:
            await self.engine.lower.close()
        if self.bucket is not None:
            await self.bucket.close()
        if self.seed is not None:
            await self.seed.close()
        # The lock file is a regular file: its close may flush on a network mount. Teardown, so shielded.
        with anyio.CancelScope(shield=True):
            while self._big_locks:
                await anyio.to_thread.run_sync(os.close, self._big_locks.pop())


def write_router(store: Store) -> StoreWrites:
    """Who writes *store*: the engine of a store pynixd manages, or a relay's daemon."""
    if isinstance(store, EngineStore):
        return store.router
    client = store.daemon_client
    if client is None:
        raise TypeError(f"store {store.store_id} has no daemon to write to")
    return RelayWrites(DaemonWrites(client))


def delta_sink(store: Store) -> EngineWrites | None:
    """The engine's writes of *store* when a peer may add a path to it as a delta (:attr:`Store.takes_deltas`).

    A relay takes none, whatever its daemon names: its daemon would need the exchange forwarded.
    """
    if isinstance(store, EngineStore) and store.takes_deltas:
        return store.router
    return None


def delta_source(store: Store) -> EngineStore | None:
    """*store* when a peer may read a path of it as a delta (:attr:`Store.gives_deltas`). A relay gives none."""
    if isinstance(store, EngineStore) and store.gives_deltas:
        return store
    return None
