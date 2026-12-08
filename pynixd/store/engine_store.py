"""EngineStore: pynixd's engine as a store, with its parts, their lifetime and their one writer.

`RoutedStore` holds one and routes each operation between it and the daemon
(`docs/design/store-architecture.md`, step 9).
"""

from __future__ import annotations

import contextlib
import functools
import os
import time
from typing import TYPE_CHECKING, Any, ClassVar

import anyio
import anyio.to_thread
import structlog

from nix_daemon_protocol.constants import FEATURE_REALISATION_WITH_PATH
from nix_daemon_protocol.nar_from_path import NarFromPathRequest
from nix_daemon_protocol.operations import STANDARD_OPERATIONS
from nix_daemon_protocol.protocol import GCAction, Verbosity
from nix_daemon_protocol.realisation import Realisation
from nix_daemon_protocol.unkeyed_realisation import UnkeyedRealisation
from pynixd_store import collect, unclean
from pynixd_store.autogc import AutoGC, free_space
from pynixd_store.bucket_content import BucketContent
from pynixd_store.create_store import check_read_only_store, open_local_store
from pynixd_store.drv_parser import drv_bytes
from pynixd_store.engine import StoreEngine, hashes_self_reference_positions, lower_store
from pynixd_store.errors import PynixdError
from pynixd_store.hintfmt import magenta, missing_feature
from pynixd_store.local_store_db import LocalStoreDB
from pynixd_store.lower import LowerKind, LowerPathNeedsSync
from pynixd_store.nix_config import nix_environment, read_nix_config
from pynixd_store.overlay import OverlayContent, check_mount
from pynixd_store.source import Pieces

from .. import metrics, store as store_package, substitutable
from ..op_routes import OpRoute, Owned, Routes
from ..serde import StorePath
from ..session import current, detached
from ..write_router import Dump, Write, WriteClient, WriteRouter
from .base import Store, marking
from .daemon_writes import DaemonWrites
from .local_daemon import LocalStore
from .marks import referenced_paths
from .no_daemon import NoDaemonStore
from .sandbox_builder import input_rejected

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, AsyncIterator, Awaitable, Iterable, Mapping, Set as AbstractSet
    from contextlib import AbstractAsyncContextManager

    from nix_daemon_protocol.signature import Signature
    from nix_daemon_protocol.valid_path_info import ValidPathInfo
    from nix_daemon_protocol.wire_ops import WireRequest
    from pynixd_store.add import ImportSettings
    from pynixd_store.drv_parser import Derivation
    from pynixd_store.local_store_db import SyncReader
    from pynixd_store.source import Source
    from pynixd_store.temp_roots import RootWriter

    from ..config import LocalSocketStoreSpec
    from ..connection import Connection
    from ..serde import SetOptionsRequest
    from ..session_options import DaemonHeader
    from ..substitution_queue import SubstitutionQueue
    from ..trust import TrustPolicy

log = structlog.get_logger(__name__)

_HASH_PART_LENGTH = 32  # `StorePath::HashLen`
_OP_NAMES = {op.code: op.name for op in STANDARD_OPERATIONS}


async def _auto_gc_report(level: Verbosity, text: str) -> None:
    """An auto-GC has no client to tell: its lines go to the log."""
    log.debug("auto_gc_line", level=level.name, text=text)


class EngineStore(Store):
    """The engine of one store (`StoreEngine`): its catalog, its content, its lower part, and the writer over them.

    The host (`LocalHost`) is this machine's side of the store: its nix.conf, its Nix version, its temporary roots,
    its path-info cache, and the daemon client when the mode runs a daemon. The engine store holds the host's
    lifetime, and the engine opens inside it: the daemon creates the database, and `open_local_store` reads the
    Nix version that the host learns as it starts.
    """

    def __init__(self, spec: LocalSocketStoreSpec, table: Routes) -> None:
        super().__init__(spec)
        #: Who answers, and whether the storage may change (`pynixd/store_mode.py`).
        self.mode = spec.mode
        self.routes = table.routes
        self.configured_routes = table.configured
        self.host: LocalStore | NoDaemonStore = (LocalStore if self.mode.has_daemon else NoDaemonStore)(spec)
        self.engine_store: EngineStore = self
        # One cache: an engine write forgets the entry that a daemon answer reads.
        self.path_info_cache = self.host.path_info_cache
        self.layout = self.host.layout
        self.settings = self.host.settings
        # The substituter list reads `nix_config` with `getattr`, because it takes any store.
        # The collector reads `gc_allow_execute` the same way, and a missing one denies.
        self.nix_config = spec.nix_config
        self.gc_max_age = spec.gc_max_age
        self.gc_target_usage = spec.gc_target_usage
        self.gc_allow_execute = spec.gc_allow_execute
        self._postgres = spec.postgres
        #: The binary cache that holds the NARs of a bucket store (`LocalSocketStoreSpec.bucket`).
        self.bucket = spec.bucket.to_store(f"{self.store_id}-bucket") if spec.bucket is not None else None

        def read_config() -> Awaitable[Mapping[str, Any]]:
            return read_nix_config(spec.nix_bin, nix_environment(self.layout, spec.environment))

        if self.bucket is not None:
            self.engine: StoreEngine = StoreEngine(
                self.layout,
                writes=self.mode.pynixd_writes,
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
                writes=self.mode.pynixd_writes,
                read_config=read_config,
                on_change=self.forget_path_info,
                name=str(self.store_id),
                roots=self.host.root_writer,
                content=content,
                lower=lower,
            )
        self.managed = self.host.managed
        #: The scheduler's race over the substituters; the instance sets it at start.
        self.substitution_queue: SubstitutionQueue | None = None
        #: Each layer's big lock (`open_local_store`), held shared while a store with no daemon is open.
        self._big_locks: list[int] = []
        #: Held for each write of `unclean.MARKER`; `None` while this store keeps no marker.
        self._marker_lock: anyio.Lock | None = None
        #: Who writes: the engine or the daemon (`write_router.py`).
        self.router = WriteRouter(
            self.routes,
            self.engine,
            DaemonWrites(self.host),
            str(self.store_id),
            self.add_path_info,
            # `min-free` measures this machine's disk, which holds none of a bucket store's paths.
            new_auto_gc=None
            if self.bucket is not None
            else lambda: AutoGC(free=self._free_space, collect=self._auto_collect, spawn=self._background.spawn),
        )

    async def _free_space(self) -> int:
        return await anyio.to_thread.run_sync(free_space, str(self.layout.real_store_dir))

    async def _auto_collect(self, max_freed: int, overrides: Mapping[str, str]) -> None:
        """The collection of `autoGC` (`gc.cc:1077`): the dead paths, until *max_freed* bytes are gone."""
        await self.engine.collect_garbage(
            collect.GCOptions(GCAction.DELETE_DEAD, max_freed=max_freed),
            settings=await self.engine.gc_settings(overrides),
            report=_auto_gc_report,
        )

    # ── The host ───────────────────────────────────────────────────

    @property
    def daemon_client(self) -> LocalStore | NoDaemonStore:
        return self.host

    @property
    def local_builder(self) -> LocalStore | NoDaemonStore | None:
        """The daemon, or pynixd's own builder when the mode runs none; none for a store with no files here."""
        return None if self.bucket is not None else self.host

    @property
    def features(self) -> AbstractSet[str]:
        return self.host.features

    @property
    def feature_matrix(self) -> dict[str, set[str]]:
        return self.host.feature_matrix

    @property
    def proven_feature_matrix(self) -> dict[str, set[str]] | None:
        """`SandboxBuilder.probe`'s matrix; a daemon's own comes from nix.conf or its probe, which no build here proved."""
        if self._probes_own_builder():
            return self.host.feature_matrix
        return None

    def _probes_own_builder(self) -> bool:
        return (
            isinstance(self.host, NoDaemonStore) and self.host.probes_own_builder and self.sandbox_builder is not None
        )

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
        """Both writers and the fast reads keep it: the database, when pynixd reads one, and the daemon, when one runs."""
        db = self.engine.db
        if db.active and not db.sql.nix.provenance:
            return False
        return self.host.keeps_provenance if self.mode.has_daemon else db.active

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
        """SignPathInfo (op 107) on the host. With no daemon the instance `Signer` signs (nixidae/nixidae#1742)."""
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

    @property
    def nar_route(self) -> OpRoute:
        """The route of NarFromPath (op 38): the store's files, its daemon, or both compared."""
        return route_of(self, NarFromPathRequest.op)

    async def read_nar(self, path: StorePath, nar_size: int) -> AsyncGenerator[bytes]:
        """The NAR of *path* on the route of op 38 (`NarReader`)."""
        # Imported here: `nar_reader` imports this module.
        from .nar_reader import NarReader  # noqa: PLC0415 -- the import cycle above

        async with NarReader(self, self.nar_route) as nars, contextlib.aclosing(nars.read(path, nar_size)) as chunks:
            async for chunk in chunks:
                yield chunk

    @property
    def root_writer(self) -> RootWriter:
        """The host's writer, which the engine shares: one per state directory."""
        return self.host.root_writer

    @property
    def db(self) -> LocalStoreDB:
        """The engine's database. `start` replaces it; a start that fails before then still reaches `close`."""
        return self.engine.db

    async def read_derivation(self, drv_store_path: StorePath | str) -> Derivation | None:
        """The engine's parse of the file; the daemon reads one the engine cannot, when the mode runs one."""
        parsed = await self.engine.read_derivation(str(drv_store_path))
        if parsed is not None or not self.mode.has_daemon:
            return parsed
        return await self.host.read_derivation(drv_store_path)

    # ── Nix's store methods, over the engine ─────────────────────────

    def _session_reader(self) -> SyncReader | None:
        """The session's synchronous reader when it reads this store's database, else `None`.

        A session opens its reader on the local store. A backend that answers for that session, a path
        `ctx.output_locations` maps to it, reads its own database through the pool (nixidae/nixidae#1358).
        """
        client = current().client
        reader = client.sync_reader if client is not None else None
        return reader if reader is not None and reader.db_path == self.db.db_path else None

    async def query_path_infos(self, paths: Iterable[StorePath]) -> list[ValidPathInfo]:
        """The info of each of *paths* the store holds: the database, never the path-info cache."""
        names = [str(path) for path in paths]
        return await self.engine.query_path_infos(names) if names else []

    async def query_all_valid_paths(self) -> set[StorePath]:
        """`queryAllValidPaths`."""
        return await self.engine.query_all_valid_paths()

    async def query_referrers(self, path: StorePath) -> set[StorePath]:
        """`queryReferrers`."""
        return await self.engine.query_referrers(str(path))

    async def query_valid_derivers(self, path: StorePath) -> set[StorePath]:
        """`queryValidDerivers`."""
        return await self.engine.query_valid_derivers(str(path))

    async def query_closure_sizes(self, paths: Iterable[StorePath]) -> dict[StorePath, int]:
        """From the database alone: a placement asks once per build, and needs no info but the size."""
        return await self.engine.query_closure_sizes([str(path) for path in paths])

    async def query_path_from_nar_hash(self, nar_hash: str) -> StorePath | None:
        """The database's index, or `None` when pynixd reads no database."""
        if not self.engine.db.active:
            return None
        return await self.engine.query_path_from_nar_hash(nar_hash)

    async def find_roots(self) -> list[tuple[str, str]]:
        """`findRoots`, uncensored (`gc.cc:319`): each link and the path it names.

        As on the daemon route (`find_roots` of `DaemonStore`), the host's idle
        pooled workers go first: each holds a temporary root for each path it
        took, which no client holds. Nix tidies in the walk; pynixd only with `pynixd_writes`.
        """
        await self.host.retire_idle_connections()
        return await self.engine.find_roots(tidy=self.mode.pynixd_writes)

    async def contents_good(self, path: str) -> bool:
        """`Worker::pathContentsGood` (`worker.cc:553`) without its cache and its lines."""
        return await self.engine.contents_good(path)

    async def import_settings(self) -> ImportSettings:
        """What `addToStore` reads of this store's Nix settings. Read once, as the daemon reads them."""
        return await self.engine.settings()

    async def nar_pieces(self, path: StorePath) -> AsyncGenerator[bytes]:
        """The NAR of *path*, as the engine holds it (`StoreEngine.nar_pieces`)."""
        async with contextlib.aclosing(self.engine.nar_pieces(path)) as pieces:
            async for piece in pieces:
                yield piece

    # ── Writes, through the router ─────────────────────────────────

    async def add_to_store(
        self, info: ValidPathInfo, source: Source, *, repair: bool = False, dont_check_sigs: bool = False
    ) -> None:
        """Op 39 on the route the router picks: the engine or the daemon."""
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
        """Op 44 on the route the router picks: the engine, the daemon, or the engine with the daemon per path."""
        write = Write(op="AddMultipleToStore", repair=repair)
        with detached():
            await self.router.add_multiple_to_store(
                write, count, paths, dont_check_sigs=dont_check_sigs, client=WriteClient()
            )

    async def add_text_to_store(self, name: str, text: str, references: AbstractSet[str]) -> str:
        """`Store::addTextToStore`: an AddToStore of `text:sha256`, on that op's route."""

        async def body() -> AsyncIterator[bytes]:
            yield drv_bytes(text)

        async def unsigned(info: ValidPathInfo, conn: Connection | None) -> ValidPathInfo:
            return info

        with detached():
            async with Pieces(body()) as source:
                info = await self.router.add_to_store_from_dump(
                    Write(op="AddToStore", dump=Dump(name, "text:sha256", frozenset(references))),
                    source,
                    client=WriteClient(),
                    sign=unsigned,
                )
        return str(info.path)

    async def add_signatures(self, path: StorePath, sigs: Iterable[Signature]) -> None:
        """AddSignatures (op 37) on the route the router picks."""
        await self.router.add_signatures(str(path), sigs)

    async def register_valid_paths(self, infos: Iterable[ValidPathInfo]) -> None:
        """Make *infos* valid in Nix's own tables, as `LocalStore::registerValidPaths` does.

        Only a store with `pynixd_writes` on may call this (`StoreEngine.register_valid_paths`).
        """
        await self.engine.register_valid_paths(infos)

    # ── The wire answers ───────────────────────────────────────────

    #: pynixd's answer to each operation it can answer, by op code.
    OWNED: ClassVar[dict[int, Owned]] = {
        1: Owned("own_is_valid_path", default=OpRoute.pynixd),
        6: Owned("own_query_referrers", default=OpRoute.pynixd),
        14: Owned("own_find_roots", default=OpRoute.pynixd, unordered=frozenset({"roots"})),
        23: Owned("own_query_all_valid_paths", default=OpRoute.pynixd),
        26: Owned("own_query_path_info", default=OpRoute.pynixd),
        29: Owned("own_query_path_from_hash_part", default=OpRoute.pynixd),
        31: Owned("own_query_valid_paths", default=OpRoute.pynixd),
        # The daemon in a deployment: the shadow reads every NAR twice. The test stores run it in shadow.
        38: Owned("own_nar_from_path"),
        # It writes through the route of AddToStoreNar; `writes` keeps it off the shadow and off by default.
        10: Owned("own_ensure_path", writes=True),
        7: Owned("own_add_to_store", writes=True),
        39: Owned("own_add_to_store_nar", writes=True),
        44: Owned("own_add_multiple_to_store", writes=True),
        12: Owned("own_add_indirect_root", writes=True),
        37: Owned("own_add_signatures", writes=True),
        47: Owned("own_add_perm_root", writes=True),
        32: Owned("own_query_substitutable_paths", default=OpRoute.pynixd),
        21: Owned("own_query_substitutable_path_info"),
        30: Owned("own_query_substitutable_path_infos"),
        33: Owned("own_query_valid_derivers", default=OpRoute.pynixd),
        41: Owned("own_query_derivation_output_map", default=OpRoute.pynixd),
        42: Owned("own_register_drv_output", writes=True),
        45: Owned("own_add_build_log", writes=True),
        34: Owned("own_optimise_store", writes=True),
        35: Owned("own_verify_store", writes=True),
        20: Owned("own_collect_garbage", writes=True),
        43: Owned("own_query_realisation", default=OpRoute.pynixd),
        # The scheduler calls the sandbox builder's `local_build_settings` and `build_here` itself.
        36: Owned("own_build_derivation", writes=True),
    }

    #: Batch operations that the engine answers. They take no route: upstream
    #: Nix has no such operation, and the daemon's fallback for each asks one
    #: path at a time. Op 50 is Determinate Nix's; the rest are pynixd's own. The scheduler answers op 48.
    EXTENDED: ClassVar[dict[int, str]] = {
        50: "op_query_path_infos",
        104: "op_query_closure",
        105: "op_query_closure_with_info",
        106: "op_query_derivation_output_map_batch",
    }

    async def own_answer(self, owned: Owned, request: WireRequest, suppress_last: bool) -> Any:
        """pynixd's answer, or `None` where it has none and the daemon answers."""
        if not self.db.active:
            return None
        method = getattr(self, owned.method)
        try:
            return await method(request, suppress_last=suppress_last)
        except LowerPathNeedsSync:
            return None

    async def own_ensure_path(self, request: Any, suppress_last: bool = False) -> Any:
        """None: `DaemonProxy._substitute` runs the goals on this route (`goals/substitute_paths.py`).

        It stays None: the goal engine sends EnsurePath here to reach the
        daemon's substituters (`EnsureDerivedPathGoal._try_substitute_upstream`).
        """
        return None

    async def own_nar_from_path(self, request: Any, suppress_last: bool = False) -> Any:
        """None: a NAR is a stream, which `NarFromPathHandler` takes from `nar_pieces` on this route."""
        return None

    async def own_add_to_store(self, request: Any, suppress_last: bool = False) -> Any:
        """None: the dump follows the request, and `AddToStoreHandler` adds it with `store/add.py`."""
        return None

    async def own_add_to_store_nar(self, request: Any, suppress_last: bool = False) -> Any:
        """None: the NAR follows the request, and `AddToStoreNarHandler` imports it with `store/add.py`."""
        return None

    async def own_add_multiple_to_store(self, request: Any, suppress_last: bool = False) -> Any:
        """None: the paths follow the request, and `AddMultipleToStoreHandler` imports each with `store/add.py`."""
        return None

    async def own_add_indirect_root(self, request: Any, suppress_last: bool = False) -> Any:
        """None: `AddIndirectRootHandler` adds the root through the write router."""
        return None

    async def own_add_signatures(self, request: Any, suppress_last: bool = False) -> Any:
        """None: `AddSignaturesHandler` merges the signatures through the write router."""
        return None

    async def own_add_perm_root(self, request: Any, suppress_last: bool = False) -> Any:
        """None: `AddPermRootHandler` adds the root through the write router, with the session's temporary root."""
        return None

    async def own_add_build_log(self, request: Any, suppress_last: bool = False) -> Any:
        """None: `AddBuildLogHandler` records the log through the write router, after the framed body."""
        return None

    async def own_optimise_store(self, request: Any, suppress_last: bool = False) -> Any:
        """None: `OptimiseStoreHandler` deduplicates the store through the write router, holding each path."""
        return None

    async def own_verify_store(self, request: Any, suppress_last: bool = False) -> Any:
        """None: `VerifyStoreHandler` verifies the store through the write router, under the GC read lock."""
        return None

    async def own_collect_garbage(self, request: Any, suppress_last: bool = False) -> Any:
        """None: `CollectGarbageHandler` collects through the write router, under the GC write lock."""
        return None

    async def own_build_derivation(self, request: Any, suppress_last: bool = False) -> Any:
        """pynixd's sandbox builds it (`SandboxBuilder.build_derivation`), or `None` and the daemon does.

        The scheduler refuses what no store builds when it places it; op 36 here has no scheduler.
        """
        if self.sandbox_builder is not None:
            return await self.sandbox_builder.build_derivation(request)
        if self.mode.has_daemon:
            return None
        return input_rejected(
            f"store {magenta(self.store_id)} keeps no files on this machine, so pynixd builds nothing into it, "
            "and it runs no daemon: a build needs a remote builder"
        )

    async def own_is_valid_path(self, request: Any, suppress_last: bool = False) -> Any:
        """IsValidPath, from the engine. The session's synchronous reader answers when it can: it skips the
        `aiosqlite` thread hop, which is most of the cost, and one build asks once for each derivation of its closure."""
        from pynixd.serde import IsValidPathResponse

        return IsValidPathResponse.fast(
            valid=await self.engine.is_valid_path(str(request.path), reader=self._session_reader())
        )

    async def own_query_path_info(self, request: Any, suppress_last: bool = False) -> Any:
        """QueryPathInfo: the engine's database, never the path-info cache.

        Another process writes the same database: the host's daemon on a node
        that shares the host's `/nix`, and its collector deletes paths this
        process never hears of. A cached entry then answers valid for up to
        300 s for a path that is gone (nixkube's `ciStoreServer` guest test,
        2026-11-28). The session reader answers in microseconds, so the cache
        buys nothing here.
        """
        from pynixd.serde import QueryPathInfoResponse

        info = await self.engine.query_path_info(str(request.path), reader=self._session_reader())
        if info is None:
            return QueryPathInfoResponse.fast(valid=False)
        return QueryPathInfoResponse.fast(valid=True, info=info.info)

    async def own_query_all_valid_paths(self, request: Any, suppress_last: bool = False) -> Any:
        """QueryAllValidPaths, from the engine."""
        from pynixd.serde import QueryAllValidPathsResponse

        return QueryAllValidPathsResponse(paths=await self.query_all_valid_paths())

    async def own_query_referrers(self, request: Any, suppress_last: bool = False) -> Any:
        """QueryReferrers (`daemon.cc:397`), from the engine."""
        from nix_daemon_protocol.query_referrers import QueryReferrersResponse

        return QueryReferrersResponse.fast(paths=await self.query_referrers(request.path))

    async def own_query_valid_derivers(self, request: Any, suppress_last: bool = False) -> Any:
        """QueryValidDerivers (`daemon.cc:398`), from the engine."""
        from nix_daemon_protocol.query_valid_derivers import QueryValidDeriversResponse

        return QueryValidDeriversResponse.fast(paths=await self.query_valid_derivers(request.path))

    async def own_query_realisation(self, request: Any, suppress_last: bool = False) -> Any:
        """QueryRealisation: the build trace of one derivation output, in both wire shapes.

        The table and its key follow the shape this store's daemon reads, the
        way `query_realisation` of `DaemonStore` turns the request. Without
        `ca-derivations` there is none to read: `Store::queryRealisation` answers
        nothing (`store-api.cc:657`).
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
            found = await self.engine.query_realisation(keyed.drv_path.name, keyed.output_name, by_path=True)
        else:
            drv_output = shaped.drv_output
            found = await self.engine.query_realisation(drv_output.drv_hash, drv_output.output_name, by_path=False)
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

    async def own_register_drv_output(self, request: Any, suppress_last: bool = False) -> Any:
        """RegisterDrvOutput: record one build-trace entry, as `LocalStore::registerDrvOutput` does.

        The table and its key follow the shape this store's daemon reads, the
        way `register_drv_output` of `DaemonStore` turns the request. Without
        `ca-derivations` it refuses as `registerDrvOutput` does (`local-store.cc:656`).
        This op runs through `execute` on both the client wire and the scheduler's
        own registration (`goals/ensure.py`).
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

    # The route of ops 32, 21 and 30 names these methods (`OWNED`), and the shadow compares them, until 9c.
    async def own_query_substitutable_paths(self, request: Any, suppress_last: bool = False) -> Any:
        """QuerySubstitutablePaths over the goals' queue (`substitutable.substitutable_paths`)."""
        return await substitutable.substitutable_paths(self.substitution_queue, request)

    async def own_query_substitutable_path_info(self, request: Any, suppress_last: bool = False) -> Any:
        """QuerySubstitutablePathInfo over the goals' queue (`substitutable.substitutable_path_info`)."""
        return await substitutable.substitutable_path_info(self.substitution_queue, request)

    async def own_query_substitutable_path_infos(self, request: Any, suppress_last: bool = False) -> Any:
        """QuerySubstitutablePathInfos over the goals' queue (`substitutable.substitutable_path_infos`)."""
        return await substitutable.substitutable_path_infos(self.substitution_queue, request)

    async def own_find_roots(self, request: Any, suppress_last: bool = False) -> Any:
        """FindRoots: every root and the links that name it, uncensored (`gc.cc:319`).

        The handler censors for an untrusted client. Nix walks the roots in
        the daemon, so the walk sees what the daemon's user sees. A managed
        daemon is pynixd's own child, and root sees everything; any other
        daemon may see more than pynixd, and it answers instead.
        """

        from nix_daemon_protocol.find_roots import FindRootsEntry, FindRootsResponse

        if not self.managed and os.geteuid() != 0:
            return None
        roots = await self.find_roots()
        return FindRootsResponse.fast(roots=[FindRootsEntry(link=link, target=path) for link, path in roots])

    async def own_query_derivation_output_map(self, request: Any, suppress_last: bool = False) -> Any:
        """QueryDerivationOutputMap: the outputs of a derivation (`store-api.cc:467`).

        `DerivationOutputs` holds the outputs whose path is known statically.
        With `ca-derivations`, each output of the derivation then takes its
        realisation, and an output with none and no row maps to the empty
        path (`outputs-query.cc:119`). Nix master keys the realisation by the
        derivation path; Nix 2.34 by the hash of each output
        (`staticOutputHashes`, `store-api.cc:406` of 2.34).

        A derivation that is not valid gets Nix's refusal of `queryValidPathId`
        (`local-store.cc:900`), with or without a daemon. One whose file pynixd
        cannot read, or whose hashes the closure cannot give, goes to the daemon.
        """
        from nix_daemon_protocol.query_derivation_output_map import QueryDerivationOutputMapResponse
        from pynixd_store.drv_hash import output_hashes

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
            hashes = await output_hashes(parsed, self.read_derivation)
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
        """QueryValidPaths — fast-path via SQLite."""
        if request.substitute:
            # The daemon substitutes before it queries: `daemon.cc:377` runs
            # `substitutePaths` ahead of `queryValidPaths`, so a missing path
            # its substituters hold comes back valid. SQLite holds no
            # substituter, so answering from it would call such a path
            # invalid. Yield to the wire instead, where the daemon does the
            # fetching. This also carries the flag the deployment forces
            # (`force_substitute_on_destination`): without it, forcing would
            # answer from the mirror and substitute nothing. Issue #54.
            return None  # fall through
        from pynixd.serde import QueryValidPathsResponse

        return QueryValidPathsResponse(paths=await self.engine.query_valid_paths(str(path) for path in request.paths))

    async def own_query_path_from_hash_part(self, request: Any, suppress_last: bool = False) -> Any:
        """QueryPathFromHashPart: the valid path whose hash part this is (`local-store.cc:958`).

        A miss is the empty path. A hash part of another length goes to the
        daemon, which refuses it with Nix's own error.
        """
        from pynixd.serde import QueryPathFromHashPartResponse

        if len(request.path) != _HASH_PART_LENGTH:
            return None
        found = await self.engine.query_path_from_hash_part(str(request.path))
        return QueryPathFromHashPartResponse.fast(value=found)

    async def op_query_closure(self, request: Any, suppress_last: bool = False) -> Any:
        """QueryClosure, from the engine."""
        from pynixd.serde import QueryClosureResponse

        return QueryClosureResponse(paths=await self.engine.query_closure(str(path) for path in request.paths))

    async def op_query_closure_with_info(self, request: Any, suppress_last: bool = False) -> Any:
        """QueryClosureWithInfo, from the engine."""
        from pynixd.serde import QueryClosureWithInfoResponse

        if not request.paths:
            return QueryClosureWithInfoResponse(infos=[])
        return QueryClosureWithInfoResponse(
            infos=await self.engine.query_closure_with_info(str(path) for path in request.paths)
        )

    async def op_query_path_infos(self, request: Any, suppress_last: bool = False) -> Any:
        """QueryPathInfos: the engine's database, never the path-info cache (`own_query_path_info` says why)."""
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
        """Note the paths of *request*, then answer it: the engine's answer on the `pynixd` route, else the host's.

        A routed store (`RoutedStore`) sends this its batch operations and those on the `pynixd` route, with
        `mark=False`, as it marked already. `mark` is `RoutedStore.execute`'s. Nix's base defaults
        (`wire_adapter`) never answer here: the engine answers derivers, and the host refuses a temporary root.
        """
        if mark and marking():
            self.db.mark_paths(referenced_paths(request))
        host = self.host
        if (extended := self.EXTENDED.get(request.op)) is not None:
            if not skip_probe:
                await host.probe()
            if answer := await getattr(self, extended)(request, suppress_last=suppress_last):
                return answer
            return await host.call(request, suppress_last=suppress_last)
        owned = self.OWNED.get(request.op)
        if owned is None or route_of(self, request.op) is not OpRoute.pynixd:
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
        """Why this store must not use SQLite, or `None` when it may.

        Only the store URI can answer this, and pynixd builds the managed
        daemon's URI itself -- `StoreLayout.daemon_arguments` passes `--store
        <root>` for a chroot store and nothing at all for a relocated one, and
        both are a plain local store. `extra_args` is the one way a different
        store reaches the daemon, because it is appended after those arguments
        and a later `--store` wins.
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
        """The host's lifetime holds the engine's: the database opens after the daemon creates it.

        An overlay's mount is checked first, as Nix checks it when it opens the store
        (`local-overlay-store.cc:49`). The daemon checks it per connection, so it starts, and each probe of
        its socket fails until `_DAEMON_START_TIMEOUT`: measured 30 s.
        """
        await anyio.to_thread.run_sync(check_mount, self.layout)
        async with self.host, super()._run():
            yield

    async def start(self, sync_paths: bool = True) -> None:
        """Open the store database. The host is running."""
        if self.bucket is not None:
            await self.bucket.start()
        refusal = self.refuses_a_database()
        if refusal is not None:
            log.warning("local_store_db_refused", store_id=str(self.store_id), reason=refusal)
            self.engine.db = LocalStoreDB.inactive(self.layout)
        else:
            if self.mode.read_only:
                await anyio.to_thread.run_sync(check_read_only_store, self.layout)
            elif not self.mode.has_daemon:
                # A daemon opens its store when it starts; with none, pynixd opens it. An overlay
                # opens its lower store as a plain local store, which makes it (`local-overlay-store.cc:50`).
                config = await self.engine.nix_config()
                layouts = [self.layout]
                if self.engine.lower is not None and self.engine.lower.makes_store:
                    layouts.append(self.engine.lower.layout)
                sqlite = self._postgres is None
                for layout in layouts:
                    self._big_locks.append(
                        await anyio.to_thread.run_sync(
                            functools.partial(open_local_store, layout, config, self.host.nix_version, sqlite=sqlite)
                        )
                    )
            if self._postgres is not None:
                self.engine.db = await store_package.open_postgres_db(self._postgres, self.layout)
            else:
                self.engine.db = await LocalStoreDB.open(self.layout)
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
        if self.engine.writes and self.engine.writable and self.engine.db.active and not self.mode.read_only:
            await self._check_unclean_stop()
            self._marker_lock = anyio.Lock()
            self._background.spawn(self._heartbeat)
        self.db.start(self._background)
        self._refuse_routes_without_a_database()
        sandbox = self.sandbox_builder
        if sandbox is not None and self._probes_own_builder():
            self.host.feature_matrix = await sandbox.probe()

    def _refuse_routes_without_a_database(self) -> None:
        """A route set by hand to an answer that reads SQLite needs SQLite.

        A default route falls through instead, and the fall-through counter
        shows it. A route set by hand says the operator wants pynixd's answer,
        so a store that cannot give one says so at start.
        """
        if self.db.active:
            return
        asked = sorted(_OP_NAMES[op] for op, route in self.configured_routes.items() if route is not OpRoute.daemon)
        if asked:
            raise RuntimeError(
                f"op_routes: {', '.join(asked)} need the store database, and pynixd cannot read it: "
                f"{self.refuses_a_database() or 'the database did not open'}"
            )

    async def _check_unclean_stop(self) -> None:
        """After a run with no clean stop, the paths it registered last are hashed again (`pynixd_store.unclean`)."""
        state_dir = self.layout.state_dir
        last = await anyio.to_thread.run_sync(unclean.last_heartbeat, state_dir)
        if last is not None:
            since = max(0, last - unclean.WRITEBACK_MARGIN)
            started = time.monotonic()
            removed, kept = await self.engine.check_after_unclean_stop(since)
            log.warning(
                "unclean_stop_checked",
                store_id=str(self.store_id),
                since=since,
                removed=removed,
                kept=kept,
                seconds=round(time.monotonic() - started, 2),
            )
            for path in kept:
                log.error("unclean_stop_damaged_path_kept", store_id=str(self.store_id), path=path)
        await anyio.to_thread.run_sync(unclean.beat, state_dir, int(time.time()))

    async def _heartbeat(self) -> None:
        while True:
            await anyio.sleep(unclean.HEARTBEAT_SECONDS)
            lock = self._marker_lock
            if lock is None:
                return
            async with lock:
                if self._marker_lock is None:
                    return
                try:
                    await anyio.to_thread.run_sync(unclean.beat, self.layout.state_dir, int(time.time()))
                except OSError:
                    log.exception("unclean_marker_not_written", store_id=str(self.store_id))

    async def close(self) -> None:
        """Close the SQLite databases, and let go of the big lock. A clean stop: the marker goes."""
        lock, self._marker_lock = self._marker_lock, None
        if lock is not None:
            with anyio.CancelScope(shield=True):
                async with lock:
                    await anyio.to_thread.run_sync(unclean.clear, self.layout.state_dir)
        await self.db.close()
        if self.engine.lower is not None:
            await self.engine.lower.close()
        if self.bucket is not None:
            await self.bucket.close()
        # The lock file is a regular file: its close may flush on a network mount. Teardown, so shielded.
        with anyio.CancelScope(shield=True):
            while self._big_locks:
                await anyio.to_thread.run_sync(os.close, self._big_locks.pop())


def engine_store_of(store: Store | None) -> EngineStore | None:
    """The engine store that answers for *store*: the store itself, the one a routed store holds, or `None`."""
    return None if store is None else store.engine_store


def route_of(store: Store, op: int) -> OpRoute:
    """Who answers *op* on *store*: its route, or the daemon where pynixd has no answer there."""
    return store.routes.get(op, OpRoute.daemon)


def write_router(store: Store) -> WriteRouter:
    """Who writes *store*: its own router, or the daemon alone for a store pynixd does not write."""
    engine_store = engine_store_of(store)
    if engine_store is not None:
        return engine_store.router
    client = store.daemon_client
    if client is None:
        raise TypeError(f"store {store.store_id} has no daemon to write to")
    return WriteRouter.daemon_only(client)
