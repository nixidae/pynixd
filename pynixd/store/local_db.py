"""LocalDBStore — LocalStore with SQLite database for fast-path queries."""

from __future__ import annotations

import contextlib
import functools
import types
from enum import Enum
from typing import TYPE_CHECKING, Any, Union, final, get_args, get_origin

import structlog
from pydantic import BaseModel

from nix_daemon_protocol.nar_from_path import NarFromPathRequest
from nix_daemon_protocol.operations import STANDARD_OPERATIONS
from nix_daemon_protocol.signature import Signature
from pynixd_store.engine import StoreEngine
from pynixd_store.local_store_db import LocalStoreDB

from .. import metrics
from ..op_routes import OpRoute, Owned, routes_for
from ..serde import (
    StorePath,
)
from ..write_router import WriteRouter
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
from .engine_store import EngineStore
from .local_daemon import LocalStore
from .no_daemon import NoDaemonStore
from .sandbox_builder import PostBuildHook, SandboxBuilder
from .wire_methods import WireBuilds, WireIndex, WireWrites

if TYPE_CHECKING:
    from collections.abc import (
        AsyncGenerator,
        AsyncIterator,
        Iterable,
        Set as AbstractSet,
    )
    from contextlib import AbstractAsyncContextManager
    from pathlib import Path

    from nix_daemon_protocol.valid_path_info import ValidPathInfo
    from nix_daemon_protocol.wire_ops import WireRequest
    from pynixd_store.add import ImportSettings
    from pynixd_store.drv_parser import Derivation
    from pynixd_store.source import Source
    from pynixd_store.temp_roots import RootWriter

    from ..config import LocalSocketStoreSpec
    from ..connection import Connection
    from ..serde import SetOptionsRequest
    from ..session_options import DaemonHeader
    from ..substitution_queue import SubstitutionQueue
    from ..trust import TrustPolicy

log = structlog.get_logger(__name__)

_OP_NAMES = {op.code: op.name for op in STANDARD_OPERATIONS}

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


class LocalDBStore(WireWrites, WireIndex, WireBuilds, PolicyGcStore, SignatureStore, NarHashIndex):
    """pynixd's local store: the engine, the managed daemon, and the router between them.

    `WireBuilds` is a stage: the goals send EnsurePath and QueryMissing here to reach the daemon, until
    `DaemonSubstitution` takes them (`docs/design/store-architecture.md`, step 3).

    The daemon client (`LocalStore`) builds, and answers every operation the
    engine does not. The scheduler builds on it through `daemon_client`.

    Each `own_*` method answers from the engine when the database is open,
    and returns `None` when it is not. `execute` then asks the daemon, so a
    database pynixd cannot open costs correctness nothing.

    An overlay store (`StoreLayout.overlay`) gets an `OverlayContent` and a `Lower`, which
    reads the lower store's database too. A read that must copy a lower path
    up, with `pynixd_writes` off, raises `LowerPathNeedsSync`, and the daemon
    answers. A collection and an optimisation delete through the upper
    layer and run the remount hook. A build writes through the merged
    directory, as a `LocalStore` build does.
    """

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
        table = routes_for(
            EngineStore.OWNED,
            spec.op_routes,
            has_daemon=self.mode.has_daemon,
            pynixd_writes=self.mode.pynixd_writes,
        )
        self.configured_routes = table.configured
        self.routes = table.routes
        #: pynixd's own local store (`docs/design/store-engine.md`): the engine, its lifetime and its writer.
        self.engine_store = EngineStore(spec, self.routes)
        self._daemon = self.engine_store.host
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
        #: The binary cache that holds the NARs of a bucket store (`LocalSocketStoreSpec.bucket`).
        self.bucket = self.engine_store.bucket
        self.engine: StoreEngine = self.engine_store.engine
        #: Who writes: the engine or the daemon (`write_router.py`).
        self.router: WriteRouter = self.engine_store.router
        #: Nix's post-build hook, after a build into this store here or elsewhere.
        self.post_build_hook: PostBuildHook = PostBuildHook(self, spec)
        self.sandbox_builder = None

    @property
    def substitution_queue(self) -> SubstitutionQueue | None:
        """The engine store's: ops 32, 21 and 30 answer over it."""
        return self.engine_store.substitution_queue

    @substitution_queue.setter
    def substitution_queue(self, queue: SubstitutionQueue | None) -> None:
        self.engine_store.substitution_queue = queue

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
        """`SandboxBuilder.probe`'s matrix; a daemon's own comes from nix.conf or its probe, which no build here proved."""
        if (
            isinstance(self._daemon, NoDaemonStore)
            and self._daemon.probes_own_builder
            and self.sandbox_builder is not None
        ):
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
        return await self.engine_store.read_derivation(drv_store_path)

    async def add_text_to_store(self, name: str, text: str, references: AbstractSet[str]) -> str:
        return await self.engine_store.add_text_to_store(name, text, references)

    async def retire_idle_connections(self) -> int:
        return await self._daemon.retire_idle_connections()

    async def op_sign_path_info(self, request: Any, suppress_last: bool = False, conn: Connection | None = None) -> Any:
        """SignPathInfo (op 107) on the daemon. With no daemon the instance `Signer` signs (nixidae/nixidae#1742)."""
        return await self._daemon.op_sign_path_info(request, suppress_last=suppress_last, conn=conn)

    async def query_path_from_nar_hash(self, nar_hash: str) -> StorePath | None:
        """`NarHashIndex`: the engine store's index."""
        return await self.engine_store.query_path_from_nar_hash(nar_hash)

    async def add_signatures(self, path: StorePath, sigs: Iterable[Signature]) -> None:
        """`SignatureStore`: the engine store's, on the route its router picks."""
        await self.engine_store.add_signatures(path, sigs)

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
        return self.engine_store.root_writer

    @property
    def db(self) -> LocalStoreDB:
        """The engine's database. `start` replaces it; a start that fails before then still reaches `close`."""
        return self.engine.db

    async def query_closure_sizes(self, paths: Iterable[StorePath]) -> dict[StorePath, int]:
        """From SQLite alone: a placement asks once per build, and needs no info but the size."""
        return await self.engine_store.query_closure_sizes(paths)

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
                f"{self.engine_store.refuses_a_database() or 'the database did not open'}"
            )

    @contextlib.asynccontextmanager
    async def _run(self) -> AsyncIterator[None]:
        """The engine store's lifetime, which holds the daemon client's, holds this store's."""
        async with self.engine_store, super()._run():
            yield

    async def start(self, sync_paths: bool = True) -> None:
        """Check the routes against the database that the engine store opened, and probe pynixd's own builder."""
        self._refuse_routes_without_a_database()
        if (
            isinstance(self._daemon, NoDaemonStore)
            and self._daemon.probes_own_builder
            and self.sandbox_builder is not None
        ):
            self._daemon.feature_matrix = await self.sandbox_builder.probe()

    async def close(self) -> None:
        """Nothing of its own: the engine store closes the engine, and then the daemon client."""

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
        if (extended := EngineStore.EXTENDED.get(request.op)) is not None:
            if not skip_probe:
                await daemon.probe()
            if answer := await getattr(self.engine_store, extended)(request, suppress_last=suppress_last):
                return answer
            return await daemon.call(request, suppress_last=suppress_last)
        owned = EngineStore.OWNED.get(request.op)
        route = self.routes.get(request.op, OpRoute.daemon)
        if owned is None or route is OpRoute.daemon:
            return await daemon.execute(request, suppress_last=suppress_last, skip_probe=skip_probe)
        if route is OpRoute.pynixd:
            if not skip_probe:
                await daemon.probe()
            answer = await self.engine_store.own_answer(owned, request, suppress_last)
            if answer is not None:
                return answer
            metrics.OP_FALLTHROUGH.labels(store_id=self.store_id, op=request.name).inc()
            return await daemon.execute(request, suppress_last=suppress_last, skip_probe=True)
        theirs = await daemon.execute(request, suppress_last=suppress_last, skip_probe=skip_probe)
        await self._shadow(owned, request, theirs)
        return theirs

    async def _shadow(self, owned: Owned, request: WireRequest, theirs: Any) -> None:
        """Compute pynixd's answer beside the daemon's, and count how they compare.

        The daemon's answer is the one the client gets, whatever happens here.
        The logs are left out of the comparison: pynixd notes its own answers
        there (`"pynixd: IsValidPath (SQLite hit)"`). A match logs nothing,
        because `IsValidPath` comes once for each derivation of a closure.
        """
        counter = metrics.OP_SHADOW
        try:
            ours = await self.engine_store.own_answer(owned, request, suppress_last=True)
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

    async def contents_good(self, path: str) -> bool:
        return await self.engine_store.contents_good(path)

    async def import_settings(self) -> ImportSettings:
        return await self.engine_store.import_settings()

    async def add_to_store(
        self, info: ValidPathInfo, source: Source, *, repair: bool = False, dont_check_sigs: bool = False
    ) -> None:
        await self.engine_store.add_to_store(info, source, repair=repair, dont_check_sigs=dont_check_sigs)

    async def add_multiple_to_store(
        self,
        count: int,
        paths: AsyncIterator[tuple[ValidPathInfo, Source]],
        *,
        repair: bool = False,
        dont_check_sigs: bool = False,
    ) -> None:
        await self.engine_store.add_multiple_to_store(count, paths, repair=repair, dont_check_sigs=dont_check_sigs)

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
        """The NAR of *path*, as the engine holds it."""
        async with contextlib.aclosing(self.engine_store.nar_pieces(path)) as pieces:
            async for piece in pieces:
                yield piece

    async def register_valid_paths(self, infos: Iterable[ValidPathInfo]) -> None:
        await self.engine_store.register_valid_paths(infos)

    @property
    def keeps_provenance(self) -> bool:
        """Both writers and the fast reads keep it: the database, when pynixd reads one, and the daemon, when one runs."""
        db = self.engine.db
        if db.active and not db.sql.nix.provenance:
            return False
        return self._daemon.keeps_provenance if self.mode.has_daemon else db.active


@final
class DiskDBStore(LocalDBStore, LogStore, VerifyStore, OptimiseStore, LocalBuildStore):
    """pynixd's store whose paths are files on this machine: a chroot, an overlay, a lower store, or `/`.

    A read-only one declares the same: it refuses at its first write, as Nix's `local?read-only=true` does
    (`test_nixft_read_only_store.py` holds the text).
    """

    def __init__(self, spec: LocalSocketStoreSpec) -> None:
        super().__init__(spec)
        self.sandbox_builder = SandboxBuilder(self, spec, self.post_build_hook)
        # Op 36 is the engine store's answer, and it builds in this sandbox.
        self.engine_store.sandbox_builder = self.sandbox_builder

    def files_of(self, path: StorePath) -> Path:
        return self.engine.files_of(path)


@final
class BucketDBStore(LocalDBStore, LogStore, VerifyStore):
    """pynixd's store whose NARs and narinfos are in a bucket (nixidae/nixidae#1845): no file on this machine, so no
    optimise or builds here yet. Build logs go to the bucket; verify checks its objects against the database."""


def write_router(store: Store) -> WriteRouter:
    """Who writes *store*: its own router, or the daemon alone for a store pynixd does not write."""
    if isinstance(store, LocalDBStore):
        return store.router
    client = store.daemon_client
    if client is None:
        raise TypeError(f"store {store.store_id} has no daemon to write to")
    return WriteRouter.daemon_only(client)
