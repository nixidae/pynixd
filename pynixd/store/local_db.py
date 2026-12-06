"""LocalDBStore — LocalStore with SQLite database for fast-path queries."""

from __future__ import annotations

import contextlib
import functools
import os
import time
import types
from enum import Enum
from typing import TYPE_CHECKING, Any, ClassVar, Union, final, get_args, get_origin

import anyio
import anyio.to_thread
import structlog
from pydantic import BaseModel

from nix_daemon_protocol.constants import FEATURE_REALISATION_WITH_PATH
from nix_daemon_protocol.nar_from_path import NarFromPathRequest
from nix_daemon_protocol.operations import STANDARD_OPERATIONS
from nix_daemon_protocol.protocol import GCAction, Verbosity
from nix_daemon_protocol.realisation import Realisation
from nix_daemon_protocol.signature import Signature
from nix_daemon_protocol.unkeyed_realisation import UnkeyedRealisation
from pynixd_store import collect, unclean
from pynixd_store.autogc import AutoGC, free_space
from pynixd_store.bucket_engine import BucketEngine
from pynixd_store.builder import capabilities, local as local_builder
from pynixd_store.builder.settings import BuildSettings, NotBuiltHere
from pynixd_store.create_store import check_read_only_store, open_local_store
from pynixd_store.drv_parser import drv_bytes
from pynixd_store.engine import StoreEngine, hashes_self_reference_positions
from pynixd_store.errors import PynixdError
from pynixd_store.hintfmt import magenta, missing_feature
from pynixd_store.local_store_db import LocalStoreDB
from pynixd_store.lower_store_engine import LowerStoreEngine
from pynixd_store.nix_config import nix_environment, read_nix_config
from pynixd_store.overlay_engine import LowerPathNeedsSync, OverlayEngine, check_mount
from pynixd_store.source import Pieces

from .. import metrics, store as store_package, substitutable
from ..op_routes import OpRoute, Owned
from ..serde import (
    StorePath,
)
from ..session import current, detached
from ..write_router import Dump, Write, WriteClient, WriteRouter
from .abilities import (
    LocalBuildStore,
    LogStore,
    NarHashIndex,
    OptimiseStore,
    PolicyGcStore,
    SignatureStore,
    VerifyStore,
)
from .base import Store, marking
from .daemon_writes import DaemonWrites
from .local_daemon import LocalStore
from .no_daemon import NoDaemonStore
from .probe import ACCEPTED, probe_features, probe_request, probe_systems, refusal
from .sandbox_builder import PostBuildHook, SandboxBuilder, build_overrides, input_rejected
from .wire_methods import WireBuilds, WireIndex, WireWrites

if TYPE_CHECKING:
    from collections.abc import (
        AsyncGenerator,
        AsyncIterator,
        Awaitable,
        Iterable,
        Mapping,
        Set as AbstractSet,
    )
    from contextlib import AbstractAsyncContextManager
    from pathlib import Path

    from nix_daemon_protocol.logs import LogMessage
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

_OP_CODES = {op.name: op.code for op in STANDARD_OPERATIONS}
_OP_NAMES = {op.code: op.name for op in STANDARD_OPERATIONS}
_HASH_PART_LENGTH = 32  # `StorePath::HashLen`
_PROBE_SECONDS = 60.0
"""A bound on one probe build, an `echo` with no inputs: past it the sandbox does not build, and start goes on."""

#: The most of one value a shadow mismatch logs: `QueryAllValidPaths` answers the whole store.
_LOGGED_CHARACTERS = 2000


def _value(response: Any, unordered: frozenset[str] = frozenset()) -> Any:
    """What an answer says, without the log messages that came with it.

    The fields in *unordered* are sorted, because their order says nothing.
    """
    if isinstance(response, BaseModel):
        dumped = response.model_dump(exclude={"logs"})
        for name in unordered & dumped.keys():
            dumped[name] = sorted(dumped[name], key=repr)
        return dumped
    return response


def _bounded(value: Any) -> str:
    text = repr(value)
    if len(text) <= _LOGGED_CHARACTERS:
        return text
    return f"{text[:_LOGGED_CHARACTERS]}... ({len(text)} characters)"


_SCALAR_ANNOTATIONS = (str, bytes, int, float, bool)
"""Annotations whose values never pass the `isinstance` below.

A field keeps its scan unless its annotation is one of these, an enum, a
non-`StorePath` model, or a dict: the runtime only unwraps a `StorePath`
and a flat container of them, so anything else contributes nothing.
Everything uncertain -- `Any`, a missing annotation, a union, a container,
a custom class -- keeps its scan, and a new operation that carries a
`StorePath` is still counted on the day it is added.
"""


def _may_hold_paths(annotation: Any) -> bool:
    """Whether a value of `annotation` could pass the scan in `referenced_paths`."""
    if annotation is None or annotation is Any:
        return True
    if annotation is StorePath:
        return True
    if isinstance(annotation, type):
        if issubclass(annotation, StorePath):
            return True
        if issubclass(annotation, (list, set, frozenset, tuple)):
            return True
        # Certain non-carriers: scalars, enums, nested models, anything else
        # the runtime `isinstance` cannot match.
        return not issubclass(annotation, (*_SCALAR_ANNOTATIONS, Enum, BaseModel, dict))
    origin = get_origin(annotation)
    if origin in (list, set, frozenset, tuple):
        return True
    if origin is dict:
        # The runtime only unwraps a `StorePath` and a flat container of
        # them; a mapping is never scanned, so its paths stay uncounted
        # either way.
        return False
    if origin is Union or origin is types.UnionType:
        return any(_may_hold_paths(arg) for arg in get_args(annotation) if arg is not type(None))
    return True


@functools.lru_cache(maxsize=256)
def _path_field_names(cls: type) -> tuple[str, ...]:
    """The fields of `cls` that can name a store path, resolved once.

    A build sends an operation for every derivation of its closure, and the
    scan below runs for each one. The declaration does not change between
    operations, so the field selection is per class and the values per
    operation.
    """
    try:
        fields = cls.model_fields
    except AttributeError:
        return ()
    return tuple(name for name, field in fields.items() if _may_hold_paths(field.annotation))


def referenced_paths(request: object) -> set[str]:
    """Every store path that a request names in its own fields.

    The fields are the declaration, so this reads the model rather than a
    list of operations that somebody has to keep current. A new operation
    that carries a `StorePath` is counted on the day it is added.

    Only the fields of the request itself. A nested model, such as the
    `BasicDerivation` of a build, names the paths that the build will
    *produce*, and a path that does not exist yet was referenced by nothing.
    """
    if not isinstance(request, BaseModel):
        return set()
    names = _path_field_names(type(request))  # type: ignore[arg-type]  # zuban-bug: zuban checks type[BaseModel] against Hashable through BaseModel's __eq__-derived __hash__ = None; mypy accepts the class object
    if not names:
        return set()
    found: set[str] = set()
    for name in names:
        value = getattr(request, name, None)
        if isinstance(value, StorePath):
            found.add(str(value))
        elif isinstance(value, (set, frozenset, list, tuple)):
            found.update(str(item) for item in value if isinstance(item, StorePath))
    found.discard("")
    return found


async def _auto_gc_report(level: Verbosity, text: str) -> None:
    """An auto-GC has no client to tell: its lines go to the log."""
    log.debug("auto_gc_line", level=level.name, text=text)


class LocalDBStore(WireWrites, WireIndex, WireBuilds, PolicyGcStore, SignatureStore, NarHashIndex):
    """pynixd's local store: the engine, the managed daemon, and the router between them.

    `WireBuilds` is a stage: the goals send EnsurePath and QueryMissing here to reach the daemon, until
    `DaemonSubstitution` takes them (`docs/design/store-architecture.md`, step 3).

    The daemon client (`LocalStore`) builds, and answers every operation the
    engine does not. The scheduler builds on it through `daemon_client`.

    Each `own_*` method answers from the engine when the database is open,
    and returns `None` when it is not. `execute` then asks the daemon, so a
    database pynixd cannot open costs correctness nothing.

    An overlay store (`StoreLayout.overlay`) gets an `OverlayEngine`, which
    reads the lower store's database too. A read that must copy a lower path
    up, with `pynixd_writes` off, raises `LowerPathNeedsSync`, and the daemon
    answers. A collection and an optimisation delete through the upper
    layer and run the remount hook. A build writes through the merged
    directory, as a `LocalStore` build does.
    """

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

    def __new__(cls, spec: LocalSocketStoreSpec) -> LocalDBStore:
        """The class the spec names, as `pathlib.Path()` gives a `PosixPath`: `BucketDBStore` for a `bucket`, else
        `DiskDBStore`. Each declares exactly the abilities its storage has."""
        target: type[LocalDBStore] = cls
        if cls is LocalDBStore:
            target = BucketDBStore if spec.bucket is not None else DiskDBStore
        return object.__new__(target)

    def __init__(self, spec: LocalSocketStoreSpec) -> None:
        super().__init__(spec)
        #: Who answers, and whether the storage may change (`pynixd/store_mode.py`).
        self.mode = spec.mode
        self._daemon = (LocalStore if self.mode.has_daemon else NoDaemonStore)(spec)
        # One cache: an engine write forgets the entry that a daemon answer reads.
        self.path_info_cache = self._daemon.path_info_cache
        self.layout = self._daemon.layout
        self.managed = self._daemon.managed
        self.settings = self._daemon.settings
        # The substituter list reads `nix_config` with `getattr`, because it takes any store.
        # The collector reads `gc_allow_execute` the same way, and a missing one denies.
        self.nix_config = spec.nix_config
        self.gc_max_age = spec.gc_max_age
        self.gc_target_usage = spec.gc_target_usage
        self.gc_allow_execute = spec.gc_allow_execute
        self._postgres = spec.postgres
        #: The binary cache that holds the NARs of a bucket store (`LocalSocketStoreSpec.bucket`).
        self.bucket = spec.bucket.to_store(f"{self.store_id}-bucket") if spec.bucket is not None else None
        #: pynixd's own local store (`docs/design/store-engine.md`).

        def read_config() -> Awaitable[Mapping[str, Any]]:
            return read_nix_config(spec.nix_bin, nix_environment(self.layout, spec.environment))

        if self.bucket is not None:
            self.engine: StoreEngine = BucketEngine(
                self.layout,
                bucket=self.bucket,
                writes=self.mode.pynixd_writes,
                read_config=read_config,
                on_change=self.forget_path_info,
                name=str(self.store_id),
                roots=self._daemon.root_writer,
            )
        else:
            engine_class = (
                OverlayEngine
                if self.layout.overlay is not None
                else LowerStoreEngine
                if self.layout.lower is not None
                else StoreEngine
            )
            self.engine = engine_class(
                self.layout,
                writes=self.mode.pynixd_writes,
                read_config=read_config,
                on_change=self.forget_path_info,
                name=str(self.store_id),
                roots=self._daemon.root_writer,
            )
        #: The scheduler's race over the substituters; the instance sets it at start.
        self.substitution_queue: SubstitutionQueue | None = None
        #: Nix's post-build hook, after a build into this store here or elsewhere.
        self.post_build_hook = PostBuildHook(self, spec)
        #: pynixd's own sandbox, which builds into this store; none for a store that keeps no files here.
        self.sandbox_builder: SandboxBuilder | None = None
        self.configured_routes = {_OP_CODES[name]: route for name, route in spec.op_routes.items()}
        for op, route in self.configured_routes.items():
            if route is OpRoute.daemon:
                continue
            owned = self.OWNED.get(op)
            if owned is None:
                raise ValueError(f"op_routes: pynixd has no answer to {_OP_NAMES[op]}; its route is daemon")
            if route is OpRoute.shadow and owned.writes:
                raise ValueError(f"op_routes: {_OP_NAMES[op]} writes, so it cannot run beside the daemon in shadow")
            if owned.writes and not self.mode.pynixd_writes:
                raise ValueError(f"op_routes: {_OP_NAMES[op]} writes the store, and pynixd_writes is off")
        # An answer that writes defaults to the daemon even with writes on: only a route set by hand takes it.
        # With no daemon, every answer is pynixd's.
        self.routes = {
            op: self.configured_routes.get(
                op, OpRoute.pynixd if not self.mode.has_daemon else OpRoute.daemon if owned.writes else owned.default
            )
            for op, owned in self.OWNED.items()
        }
        #: Each layer's big lock (`open_local_store`), held shared while a store with no daemon is open.
        self._big_locks: list[int] = []
        #: Held for each write of `unclean.MARKER`; `None` while this store keeps no marker.
        self._marker_lock: anyio.Lock | None = None
        #: Who writes: the engine or the daemon (`write_router.py`).
        self.router = WriteRouter(
            self.routes,
            self.engine,
            DaemonWrites(self._daemon),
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

    # ── The daemon client ───────────────────────────────────────────

    @property
    def daemon_client(self) -> LocalStore | NoDaemonStore:
        return self._daemon

    @property
    def local_builder(self) -> LocalStore | NoDaemonStore | None:
        """The daemon, or pynixd's own builder when the mode runs none; none for a store with no files here."""
        return None if self.bucket is not None else self._daemon

    @property
    def features(self) -> AbstractSet[str]:
        return self._daemon.features

    @property
    def feature_matrix(self) -> dict[str, set[str]]:
        return self._daemon.feature_matrix

    @property
    def proven_feature_matrix(self) -> dict[str, set[str]] | None:
        """`probe_own_builder`'s matrix; a daemon's own comes from nix.conf or its probe, which no build here proved."""
        if isinstance(self._daemon, NoDaemonStore) and self._daemon.probes_own_builder and self.bucket is None:
            return self._daemon.feature_matrix
        return None

    @property
    def is_healthy(self) -> bool:
        return self._daemon.is_healthy

    @property
    def in_flight(self) -> int:
        return self._daemon.in_flight

    @property
    def version(self) -> int:
        return self._daemon.version

    async def trust_policy(self) -> TrustPolicy:
        return await self._daemon.trust_policy()

    async def daemon_header(self) -> DaemonHeader:
        return await self._daemon.daemon_header()

    async def read_nix_config(self) -> dict[str, Any]:
        return await self._daemon.read_nix_config()

    async def probe(self) -> None:
        await self._daemon.probe()

    async def create_conn(self) -> Connection:
        return await self._daemon.create_conn()

    def transfer_conn(self, options: SetOptionsRequest | None = None) -> AbstractAsyncContextManager[Connection]:
        return self._daemon.transfer_conn(options)

    async def call(
        self,
        request: WireRequest,
        suppress_last: bool = False,
        raise_on_error: bool = False,
        skip_probe: bool = False,
    ) -> Any:
        return await self._daemon.call(
            request, suppress_last=suppress_last, raise_on_error=raise_on_error, skip_probe=skip_probe
        )

    async def read_derivation(self, drv_store_path: StorePath | str) -> Derivation | None:
        parsed = await self.engine.read_derivation(str(drv_store_path))
        if parsed is not None or not self.mode.has_daemon:
            return parsed
        return await self._daemon.read_derivation(drv_store_path)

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

    async def retire_idle_connections(self) -> int:
        return await self._daemon.retire_idle_connections()

    async def op_sign_path_info(self, request: Any, suppress_last: bool = False, conn: Connection | None = None) -> Any:
        """SignPathInfo (op 107) on the daemon. With no daemon the instance `Signer` signs (nixidae/nixidae#1742)."""
        return await self._daemon.op_sign_path_info(request, suppress_last=suppress_last, conn=conn)

    async def query_path_from_nar_hash(self, nar_hash: str) -> StorePath | None:
        """`NarHashIndex`: the database's index, or `None` when pynixd reads no database."""
        if not self.engine.db.active:
            return None
        return await self.engine.query_path_from_nar_hash(nar_hash)

    async def add_signatures(self, path: StorePath, sigs: Iterable[Signature]) -> None:
        """`SignatureStore`: AddSignatures (op 37) on the route the router picks."""
        await self.router.add_signatures(str(path), sigs)

    # The five operations `Store` declares abstract. `execute` never reaches
    # them: it gives the daemon client every operation the engine does not answer.

    async def op_is_valid_path(self, request: Any, suppress_last: bool = False) -> Any:
        return await self._daemon.op_is_valid_path(request, suppress_last=suppress_last)

    async def op_query_path_info(self, request: Any, suppress_last: bool = False) -> Any:
        return await self._daemon.op_query_path_info(request, suppress_last=suppress_last)

    async def op_query_path_from_hash_part(self, request: Any, suppress_last: bool = False) -> Any:
        return await self._daemon.op_query_path_from_hash_part(request, suppress_last=suppress_last)

    async def op_query_valid_paths(self, request: Any, suppress_last: bool = False) -> Any:
        return await self._daemon.op_query_valid_paths(request, suppress_last=suppress_last)

    async def op_nar_from_path(self, request: Any, suppress_last: bool = False) -> Any:
        return await self._daemon.op_nar_from_path(request, suppress_last=suppress_last)

    # ── The engine ──────────────────────────────────────────────────

    @property
    def root_writer(self) -> RootWriter:
        """The daemon client's writer, which the engine shares: one per state directory."""
        return self._daemon.root_writer

    @property
    def db(self) -> LocalStoreDB:
        """The engine's database. `start` replaces it; a start that fails before then still reaches `close`."""
        return self.engine.db

    async def query_closure_sizes(self, paths: Iterable[StorePath]) -> dict[StorePath, int]:
        """From SQLite alone: a placement asks once per build, and needs no info but the size."""
        return await self.engine.query_closure_sizes([str(path) for path in paths])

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
                f"{self._refuses_a_database() or 'the database did not open'}"
            )

    def _refuses_a_database(self) -> str | None:
        """Why this store must not use SQLite, or `None` when it may.

        Only the store URI can answer this, and pynixd builds the managed
        daemon's URI itself -- `StoreLayout.daemon_arguments` passes `--store
        <root>` for a chroot store and nothing at all for a relocated one, and
        both are a plain local store. `extra_args` is the one way a different
        store reaches the daemon, because it is appended after those arguments
        and a later `--store` wins.
        """
        overlay = next((arg for arg in self._daemon.extra_args if "local-overlay" in arg), None)
        if overlay is not None:
            return (
                f"the daemon is started with {overlay!r}; the store spec's `overlay` names an overlay "
                f"store, so that pynixd reads the lower store too"
            )
        return None

    @contextlib.asynccontextmanager
    async def _run(self) -> AsyncIterator[None]:
        """The daemon client's lifetime holds the engine's: the database opens after the daemon creates it.

        An overlay's mount is checked first, as Nix checks it when it opens the store
        (`local-overlay-store.cc:49`). The daemon checks it per connection, so it starts, and each probe of
        its socket fails until `_DAEMON_START_TIMEOUT`: measured 30 s.
        """
        await anyio.to_thread.run_sync(check_mount, self.layout)
        async with self._daemon, super()._run():
            yield

    async def start(self, sync_paths: bool = True) -> None:
        """Open the store database. The daemon client is running."""
        if self.bucket is not None:
            await self.bucket.start()
        refusal = self._refuses_a_database()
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
                if isinstance(self.engine, OverlayEngine):
                    layouts.append(self.engine.lower.layout)
                sqlite = self._postgres is None
                for layout in layouts:
                    self._big_locks.append(
                        await anyio.to_thread.run_sync(
                            functools.partial(open_local_store, layout, config, self._daemon.nix_version, sqlite=sqlite)
                        )
                    )
            if self._postgres is not None:
                self.engine.db = await store_package.open_postgres_db(self._postgres, self.layout)
            else:
                self.engine.db = await LocalStoreDB.open(self.layout)
            if isinstance(self.engine, OverlayEngine) and self.engine.db.active:
                self.engine.lower.db = await LocalStoreDB.open(self.engine.lower.layout, read_only=True)
                if not self.engine.lower.db.active:
                    # The upper database alone would call each lower path invalid.
                    log.warning("lower_store_db_unavailable", store_id=str(self.store_id))
                    await self.engine.db.close()
                    self.engine.db = LocalStoreDB.inactive(self.layout)
            if isinstance(self.engine, LowerStoreEngine) and self.engine.db.active:
                # The layout says immutable: the open reads no `-wal` and takes no lock.
                self.engine.lower.db = await LocalStoreDB.open(self.engine.lower.layout)
                if not self.engine.lower.db.active:
                    raise PynixdError(f"store {self.store_id}: the lower store's database does not open")
                await self.engine.load_lower()
                log.info("lower_store_loaded", store_id=str(self.store_id), paths=len(self.engine.lower_names))
        self._refuse_routes_without_a_database()
        self.engine.hashes_self_reference_positions = hashes_self_reference_positions(self._daemon.nix_version)
        if self.engine.writes and self.engine.writable and self.engine.db.active and not self.mode.read_only:
            await self._check_unclean_stop()
            self._marker_lock = anyio.Lock()
            self._background.spawn(self._heartbeat)
        self.db.start(self._background)
        if (
            isinstance(self._daemon, NoDaemonStore)
            and self._daemon.probes_own_builder
            and self.sandbox_builder is not None
        ):
            self._daemon.feature_matrix = await self.probe_own_builder(self.sandbox_builder)

    async def probe_own_builder(self, sandbox: SandboxBuilder) -> dict[str, set[str]]:
        """What pynixd's sandbox builds into this store: nix.conf's systems and features, proven by builds.

        Each system nix.conf names builds a probe, and so does each of `BUILT_FEATURES` it names on each
        system that built. Its other features go with each system that built.

        Before the server serves: a store that has not proved a system builds
        nothing, and placement fails a build for which no store is left
        (`Placer._fail_no_compatible_store`). sg1's pynixd-0 took every build
        and failed each in 0.33 s, as its sandbox could not mount `/proc`.
        """
        settings = BuildSettings.from_nix_config(await self.engine.nix_config(), build_overrides(None))
        systems = {settings.system, *settings.extra_platforms}
        features = capabilities.offered(settings, sandbox.sandbox)
        built = {feature for feature in features if capabilities.kind_of(feature) is capabilities.FeatureKind.BUILT}
        labels = set(features - built)
        store_id = str(self.store_id)
        log.info("store_probing", store_id=store_id, systems=sorted(systems), features=sorted(features))
        started = time.monotonic()
        # All at once: `PROBE_CONCURRENCY` is for an SSH server's sessions, and no SSH runs here.
        limiter = anyio.CapacityLimiter(max(1, len(systems) * max(1, len(built))))
        send = functools.partial(self._send_probe, sandbox)
        proven = await probe_systems(store_id, send, systems, limiter)
        tested = await probe_features(store_id, send, proven, built, limiter)
        matrix = {system: features | labels for system, features in tested.items()}
        log.info(
            "store_probed",
            store_id=store_id,
            feature_matrix={k: sorted(v) for k, v in matrix.items()},
            seconds=round(time.monotonic() - started, 2),
        )
        return matrix

    async def _send_probe(
        self,
        sandbox: SandboxBuilder,
        name: str,
        system: str,
        required_features: str,
        args: list[str],
        extra_env: dict[str, str] | None = None,
    ) -> tuple[str, bool, str]:
        """Build one probe in pynixd's sandbox: its name, whether it built, and why it did not."""
        request = probe_request(name, system, required_features, args, extra_env)
        messages: list[LogMessage] = []

        async def keep(message: LogMessage) -> None:
            messages.append(message)

        try:
            with anyio.fail_after(_PROBE_SECONDS):
                session = await sandbox.session_build_settings(request, None)
                if session is None:
                    return name, False, "pynixd's builder does not build into this store"
                rejected = local_builder.rejection(request.drv_path, request.derivation, session)
                if rejected is not None:
                    return name, False, rejected
                settings = await sandbox.local_build_settings(request, None, count=False)
                if isinstance(settings, NotBuiltHere):
                    return name, False, settings.reason
                roots = self.engine.temp_roots()
                try:
                    for path in request.derivation.output_paths().values():
                        await roots.add(path)
                    resp = await sandbox.build_here(request, settings, keep, Verbosity.INFO)
                finally:
                    with anyio.CancelScope(shield=True), anyio.move_on_after(_PROBE_SECONDS):
                        await roots.close()
        except Exception as e:
            # A probe answers whether the sandbox builds; a raise or a hang here is a no, not a failed start.
            log.warning("probe_crashed", store_id=str(self.store_id), probe=name, exc_info=True)
            return name, False, f"{type(e).__name__}: {e}"
        if resp.result.status in ACCEPTED:
            return name, True, ""
        return name, False, refusal(resp.result.error_msg, resp.result.status, messages)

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
        if isinstance(self.engine, OverlayEngine | LowerStoreEngine):
            await self.engine.lower.db.close()
        if self.bucket is not None:
            await self.bucket.close()
        # The lock file is a regular file: its close may flush on a network mount. Teardown, so shielded.
        with anyio.CancelScope(shield=True):
            while self._big_locks:
                await anyio.to_thread.run_sync(os.close, self._big_locks.pop())

    async def execute(
        self,
        request: WireRequest,
        suppress_last: bool = False,
        skip_probe: bool = False,
        mark: bool = True,
    ) -> Any:
        """Note the paths of the request, then run it.

        This is the one place that sees every operation, whichever route
        answers it: a fast path over SQLite, or the wire. `LocalStoreDB`
        collects the paths and writes them a few seconds later.

        `mark` is for the collector's own bookkeeping queries: weighing
        names dead candidates to read their sizes, and recording those
        names as referenced would freshen exactly the paths the pass is
        judging. A dry-run must not move what it measures, so those calls
        pass `mark=False`, or run inside `unmarked()`. The veto keeps its marks: its seeds are live
        roots, and recording last-seen-live is what the access table is for.

        `mark_path` and `mark_paths` had no caller anywhere, in any project of
        this repository. The set they fill was therefore always empty,
        `flush_references` returned at its first line every time, and the
        background task woke every five seconds to do nothing. So
        `registrationTime` was never refreshed, and the LRU garbage collection
        that the refresh exists for never had an input. Issue nixidae/nixidae#205.

        Then the route of the operation picks who answers (`op_routes.py`).
        """
        if mark and marking():
            self.db.mark_paths(referenced_paths(request))
        daemon = self._daemon
        if (extended := self.EXTENDED.get(request.op)) is not None:
            if not skip_probe:
                await daemon.probe()
            if answer := await getattr(self, extended)(request, suppress_last=suppress_last):
                return answer
            return await daemon.call(request, suppress_last=suppress_last)
        owned = self.OWNED.get(request.op)
        route = self.routes.get(request.op, OpRoute.daemon)
        if owned is None or route is OpRoute.daemon:
            return await daemon.execute(request, suppress_last=suppress_last, skip_probe=skip_probe)
        if route is OpRoute.pynixd:
            if not skip_probe:
                await daemon.probe()
            answer = await self._own_answer(owned, request, suppress_last)
            if answer is not None:
                return answer
            metrics.OP_FALLTHROUGH.labels(store_id=self.store_id, op=request.name).inc()
            return await daemon.execute(request, suppress_last=suppress_last, skip_probe=True)
        theirs = await daemon.execute(request, suppress_last=suppress_last, skip_probe=skip_probe)
        await self._shadow(owned, request, theirs)
        return theirs

    async def _own_answer(self, owned: Owned, request: WireRequest, suppress_last: bool) -> Any:
        """pynixd's answer, or `None` where it has none and the daemon answers."""
        if not self.db.active:
            return None
        method = getattr(self, owned.method)
        try:
            return await method(request, suppress_last=suppress_last)
        except LowerPathNeedsSync:
            return None

    async def _shadow(self, owned: Owned, request: WireRequest, theirs: Any) -> None:
        """Compute pynixd's answer beside the daemon's, and count how they compare.

        The daemon's answer is the one the client gets, whatever happens here.
        The logs are left out of the comparison: pynixd notes its own answers
        there (`"pynixd: IsValidPath (SQLite hit)"`). A match logs nothing,
        because `IsValidPath` comes once for each derivation of a closure.
        """
        counter = metrics.OP_SHADOW
        try:
            ours = await self._own_answer(owned, request, suppress_last=True)
        except Exception:
            log.warning("op_shadow_error", op=request.name, exc_info=True)
            counter.labels(store_id=self.store_id, op=request.name, outcome="error").inc()
            return
        if ours is None:
            counter.labels(store_id=self.store_id, op=request.name, outcome="declined").inc()
            return
        mine, its = _value(ours, owned.unordered), _value(theirs, owned.unordered)
        if mine == its:
            counter.labels(store_id=self.store_id, op=request.name, outcome="match").inc()
            return
        counter.labels(store_id=self.store_id, op=request.name, outcome="mismatch").inc()
        log.warning(
            "op_shadow_mismatch",
            op=request.name,
            request=_bounded(request.model_dump(exclude={"logs"})),
            pynixd=_bounded(mine),
            daemon=_bounded(its),
        )

    # ── pynixd's answers, by route ─────────────────────────────────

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

    async def external_builder_systems(self, options: SetOptionsRequest | None) -> frozenset[str]:
        """The systems this store's external builders take under the session's settings, the daemon's or pynixd's."""
        settings = BuildSettings.from_nix_config(await self.engine.nix_config(), build_overrides(options))
        return frozenset().union(*(builder.systems for builder in settings.external_builders))

    async def contents_good(self, path: str) -> bool:
        """`Worker::pathContentsGood` (`worker.cc:553`) without its cache and its lines."""
        return await self.engine.contents_good(path)

    async def import_settings(self) -> ImportSettings:
        """What `addToStore` reads of this store's Nix settings. Read once, as the daemon reads them."""
        return await self.engine.settings()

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

    @property
    def nar_route(self) -> OpRoute:
        """The route of NarFromPath (op 38): the store's files, its daemon, or both compared."""
        return self.routes.get(NarFromPathRequest.op, OpRoute.daemon)

    async def read_nar(self, path: StorePath, nar_size: int) -> AsyncGenerator[bytes]:
        """The NAR of *path* on the route of op 38 (`NarReader`)."""
        # Imported here: `nar_reader` imports this module.
        from .nar_reader import NarReader  # noqa: PLC0415 -- the import cycle above

        async with NarReader(self, self.nar_route) as nars, contextlib.aclosing(nars.read(path, nar_size)) as chunks:
            async for chunk in chunks:
                yield chunk

    async def nar_pieces(self, path: StorePath) -> AsyncGenerator[bytes]:
        """The NAR of *path*, as the engine holds it (`StoreEngine.nar_pieces`)."""
        async with contextlib.aclosing(self.engine.nar_pieces(path)) as pieces:
            async for piece in pieces:
                yield piece

    async def register_valid_paths(self, infos: Iterable[ValidPathInfo]) -> None:
        """Make *infos* valid in Nix's own tables, as `LocalStore::registerValidPaths` does.

        Only a store with `pynixd_writes` on may call this (`StoreEngine.register_valid_paths`).
        """
        await self.engine.register_valid_paths(infos)

    async def own_is_valid_path(self, request: Any, suppress_last: bool = False) -> Any:
        """IsValidPath, from the engine.

        The session's synchronous reader answers when it can. It skips the
        `aiosqlite` thread hop, which is most of the cost of the query: one
        build sends an `IsValidPath` for every derivation of its closure.
        """
        from pynixd.serde import IsValidPathResponse

        valid = await self.engine.is_valid_path(str(request.path), reader=self._session_reader())
        return IsValidPathResponse.fast(valid=valid)

    def _session_reader(self) -> SyncReader | None:
        """The session's synchronous reader when it reads this store's database, else `None`.

        A session opens its reader on the local store. A backend that answers for that session, a path
        `ctx.output_locations` maps to it, reads its own database through the pool (nixidae/nixidae#1358).
        """
        client = current().client
        reader = client.sync_reader if client is not None else None
        return reader if reader is not None and reader.db_path == self.db.db_path else None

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

        return QueryAllValidPathsResponse(paths=await self.engine.query_all_valid_paths())

    async def own_query_referrers(self, request: Any, suppress_last: bool = False) -> Any:
        """QueryReferrers (`daemon.cc:397`), from the engine."""
        from nix_daemon_protocol.query_referrers import QueryReferrersResponse

        return QueryReferrersResponse.fast(paths=await self.engine.query_referrers(str(request.path)))

    async def own_query_valid_derivers(self, request: Any, suppress_last: bool = False) -> Any:
        """QueryValidDerivers (`daemon.cc:398`), from the engine."""
        from nix_daemon_protocol.query_valid_derivers import QueryValidDeriversResponse

        return QueryValidDeriversResponse.fast(paths=await self.engine.query_valid_derivers(str(request.path)))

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
        if self._daemon.query_this_store_cannot_key(request):
            return QueryRealisationResponse()
        shaped = await self._daemon.request_in_the_shape_this_store_reads(request)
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
        shaped = await self._daemon.request_in_the_shape_this_store_reads(request)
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
        import os

        from nix_daemon_protocol.find_roots import FindRootsEntry, FindRootsResponse

        if not self.managed and os.geteuid() != 0:
            return None
        # As on the daemon route (`find_roots` of `DaemonStore`): an idle pooled
        # worker holds a temporary root for each path it took, which no client holds.
        await self.retire_idle_connections()
        # Nix tidies in the walk; pynixd only with `pynixd_writes`.
        roots = await self.engine.find_roots(tidy=self.mode.pynixd_writes)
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

        return QueryValidPathsResponse(paths=await self.engine.query_valid_paths(str(p) for p in request.paths))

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

        return QueryClosureResponse(paths=await self.engine.query_closure(str(p) for p in request.paths))

    async def op_query_closure_with_info(self, request: Any, suppress_last: bool = False) -> Any:
        """QueryClosureWithInfo, from the engine."""
        from pynixd.serde import QueryClosureWithInfoResponse

        if not request.paths:
            return QueryClosureWithInfoResponse(infos=[])
        return QueryClosureWithInfoResponse(
            infos=await self.engine.query_closure_with_info(str(p) for p in request.paths)
        )

    @property
    def keeps_provenance(self) -> bool:
        """Both writers and the fast reads keep it: the database, when pynixd reads one, and the daemon, when one runs."""
        db = self.engine.db
        if db.active and not db.sql.nix.provenance:
            return False
        return self._daemon.keeps_provenance if self.mode.has_daemon else db.active

    async def op_query_path_infos(self, request: Any, suppress_last: bool = False) -> Any:
        """QueryPathInfos: the engine's database, never the path-info cache (`own_query_path_info` says why)."""
        from pynixd.serde import QueryPathInfosResponse

        paths = [str(path) for path in request.paths]
        return QueryPathInfosResponse(infos=await self.engine.query_path_infos(paths) if paths else [])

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


@final
class DiskDBStore(LocalDBStore, LogStore, VerifyStore, OptimiseStore, LocalBuildStore):
    """pynixd's store whose paths are files on this machine: a chroot, an overlay, a lower store, or `/`.

    A read-only one declares the same: it refuses at its first write, as Nix's `local?read-only=true` does
    (`test_nixft_read_only_store.py` holds the text).
    """

    def __init__(self, spec: LocalSocketStoreSpec) -> None:
        super().__init__(spec)
        self.sandbox_builder = SandboxBuilder(self, spec, self.post_build_hook)

    def files_of(self, path: StorePath) -> Path:
        return self.engine.files_of(path)


@final
class BucketDBStore(LocalDBStore):
    """pynixd's store whose NARs and narinfos are in a bucket (nixidae/nixidae#1845): no file on this machine, so no
    logs, verify, optimise or builds here yet."""


def write_router(store: Store) -> WriteRouter:
    """Who writes *store*: its own router, or the daemon alone for a store pynixd does not write."""
    if isinstance(store, LocalDBStore):
        return store.router
    client = store.daemon_client
    if client is None:
        raise TypeError(f"store {store.store_id} has no daemon to write to")
    return WriteRouter.daemon_only(client)
