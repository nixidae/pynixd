"""
Base Store ABC for pynixd.

Defines the minimal contract that every store backend must fulfill:
signing keys, operation execution, and lifecycle management.  Daemon-specific logic (connection pooling, probing,
feature matrices, circuit breaking) lives in DaemonStore.
"""

from __future__ import annotations

import contextlib
from abc import ABC, abstractmethod
from collections.abc import Callable
from contextvars import ContextVar
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, ClassVar, Protocol, Self, TypeVar, cast

import anyio
import structlog
from cachetools import TTLCache

from nix_daemon_protocol.add_temp_root import AddTempRootRequest
from nix_daemon_protocol.is_valid_path import IsValidPathRequest
from nix_daemon_protocol.logging import reply_error
from nix_daemon_protocol.logs import LogError
from nix_daemon_protocol.query_path_from_hash_part import QueryPathFromHashPartRequest
from nix_daemon_protocol.query_path_info import QueryPathInfoRequest
from nix_daemon_protocol.query_valid_derivers import QueryValidDeriversRequest
from nix_daemon_protocol.query_valid_paths import QueryValidPathsRequest
from nix_daemon_protocol.store_dir import store_dir
from nix_daemon_protocol.valid_path_info import ValidPathInfo
from pynixd_store.background import Background
from pynixd_store.drv_hash import output_hashes
from pynixd_store.errors import PynixdError
from pynixd_store.store_path import StorePath

from ..daemon_extensions.delta import DeltaCodec
from ..daemon_extensions.query_closure import QueryClosureRequest
from ..daemon_extensions.query_closure_with_info import QueryClosureWithInfoRequest
from ..exceptions import BackendError, OpNotImplementedError
from ..experiments import active
from ..session_options import DaemonHeader
from ..trust import TrustPolicy
from .copied import as_copied
from .nar_reader import NarReader
from .realisation_query import query_realisation_over_wire

if TYPE_CHECKING:
    from collections.abc import (
        AsyncGenerator,
        AsyncIterator,
        Collection,
        Hashable,
        Iterable,
        Iterator,
        Mapping,
        Set as AbstractSet,
    )
    from types import TracebackType

    from nix_daemon_protocol.ids import StoreId
    from nix_daemon_protocol.is_valid_path import IsValidPathResponse
    from nix_daemon_protocol.query_path_from_hash_part import QueryPathFromHashPartResponse
    from nix_daemon_protocol.query_path_info import QueryPathInfoResponse
    from nix_daemon_protocol.query_valid_derivers import QueryValidDeriversResponse
    from nix_daemon_protocol.query_valid_paths import QueryValidPathsResponse
    from nix_daemon_protocol.wire_ops import WireRequest, WireResponse
    from pynixd_store.background_sync import SyncState
    from pynixd_store.db_slots import DatabaseSlots
    from pynixd_store.deferred_optimise import OptimiseProgress
    from pynixd_store.drv_hash import OutputHashes
    from pynixd_store.drv_parser import Derivation
    from pynixd_store.local_store_db import LocalStoreDB
    from pynixd_store.signing import SecretKey

    from ..auto_gc import AutoGcService
    from ..config import StoreSpecBase
    from ..connection import Connection
    from ..daemon_extensions.query_closure import QueryClosureResponse
    from ..daemon_extensions.query_closure_with_info import QueryClosureWithInfoResponse
    from ..serde import DrvOutput, Realisation
    from ..state_models import ExperimentRow
    from .sandbox_builder import PostBuildHook, SandboxBuilder
    from .scheduled import ScheduledStore


log = structlog.get_logger(__name__)

_F = TypeVar("_F", bound=Callable[..., Any])

_UNMARKED: ContextVar[bool] = ContextVar("pynixd_store_unmarked", default=False)


@contextlib.contextmanager
def unmarked() -> Iterator[None]:
    """The store calls in this block record no access marks.

    The collector weighs dead candidates with ordinary queries, and a mark
    would freshen exactly the paths the pass judges. Only a store with an engine
    marks, so this is a context and not a parameter of every method.
    """
    token = _UNMARKED.set(True)
    try:
        yield
    finally:
        _UNMARKED.reset(token)


def marking() -> bool:
    """Whether a store call now records the paths it names as used."""
    return not _UNMARKED.get()


@dataclass(frozen=True, slots=True)
class AnsweredClient:
    """The client a store call answers (:func:`for_client`)."""

    holder: Hashable | None
    """What holds the paths the client is told of, until :meth:`Store.release_holds`; ``None`` holds each for a time only."""


_FOR_CLIENT: ContextVar[AnsweredClient | None] = ContextVar("pynixd_store_for_client", default=None)


@contextlib.contextmanager
def for_client(holder: Hashable | None = None) -> Iterator[None]:
    """The store calls in this block answer a client, which can copy a path that they name as valid.

    A collection keeps such a path (:mod:`pynixd_store.asked`): until *holder* is released, and for a time after the
    answer. Whoever names a *holder* releases it (:meth:`Store.release_holds`). Not every call: pynixd asks its own
    store about each path that it builds or imports, and a pass on a full disk must be able to delete those.
    """
    token = _FOR_CLIENT.set(AnsweredClient(holder))
    try:
        yield
    finally:
        _FOR_CLIENT.reset(token)


def answered_client() -> AnsweredClient | None:
    """The client a store call answers now (:func:`for_client`), or ``None`` for pynixd's own question."""
    return _FOR_CLIENT.get()


def _answered[R: WireResponse](response: R) -> R:
    """*response*, or the daemon's error as :exc:`BackendError`.

    A daemon's error normally raises while the response is read. A response that
    carries a :class:`LogError` in its logs has a body of defaults: an empty set
    reads as "nothing valid". So a plain method raises for it too.
    """
    for message in response.logs.messages:
        if isinstance(message, LogError):
            raise reply_error(BackendError(message.msg))
    return response


class _TaggedExecutor(Protocol):
    """A method that :meth:`Store.executor` has tagged with its operation."""

    _pynixd_op: int


class Store(ABC):
    """Minimal store contract.

    Subclasses implement create_conn() and the operation executors.
    Daemon-backed stores extend DaemonStore, which adds connection
    pooling, probing, and circuit-breaking.
    """

    _executors: ClassVar[dict[int, str]] = {}
    reconnects_on_close: ClassVar[bool] = False
    """The far end opened this store's connection and opens it again when it closes: a reverse builder."""
    sandbox_builder: SandboxBuilder | None = None
    """pynixd's sandbox, which builds into this store; only a store whose files are on this machine has one."""
    enforce_sandbox: bool = False
    """:attr:`~pynixd.config.LocalSocketStoreSpec.enforce_sandbox`. Of the store and not of its :attr:`sandbox_builder`:
    a store that builds nothing itself still says which builders a client may name."""
    post_build_hook: PostBuildHook | None = None
    """Nix's post-build hook of this store, which a build on another store runs too; every local store has one."""
    managed: bool | None = None
    """Whether pynixd manages the store (:attr:`LocalSocketStoreSpec.owned`); ``None`` for a store that is not local."""
    auto_gc: AutoGcService | None = None
    """``min-free`` collection (``auto_gc.py``), for a store whose paths are on this machine's disk."""

    @property
    def gc_waits_for(self) -> str | None:
        """What each collection that deletes waits for (:attr:`StoreEngine.gc_waits_for <engine.StoreEngine.gc_waits_for>`)."""
        return None

    def __init_subclass__(cls, **kwargs: Any) -> None:
        super().__init_subclass__(**kwargs)
        for name, method in cls.__dict__.items():
            if callable(method) and hasattr(method, "_pynixd_op"):
                cls._executors[method._pynixd_op] = name  # type: ignore[union-attr]

    def __init__(self, spec: StoreSpecBase) -> None:
        """Initialize store identity, feature matrix, signing keys, and path info cache."""
        if spec.store_id is None:
            raise RuntimeError("store_id must be set on the spec before Store construction")
        self.store_id: StoreId = spec.store_id
        self.spec = spec
        """The spec this store came from; :meth:`spec.to_substituter` makes its substituter."""
        self.priority = spec.priority
        self.want_mass_query = bool(spec.want_mass_query)
        """Nix's ``want-mass-query``: the URL's, else false, and a binary cache's ``nix-cache-info`` sets the default."""
        self.no_schedule = spec.no_schedule
        self.nix_bin = spec.nix_bin
        self.session_only = False
        """A store of a client's ``builders``: only that client's builds go here (``pynixd/session_builders.py``)."""
        self.pool: str | None = spec.pool
        """The provisioning pool that launched this builder; ``None`` for a configured store."""
        self.reference_key: object | None = spec.reference_key()
        """The key of the substituter URL this store stands for: :meth:`StoreSpecBase.reference_key`."""
        self.experiments: list[ExperimentRow] = active(spec, str(spec.store_id))
        self.gc_defer = spec.gc_defer
        """Here and not in :class:`DaemonStore`: an HTTP binary cache is the store
        this flag exists for, and it speaks no worker protocol."""
        self.gc_stable = spec.stable_by_default() if spec.gc_stable is None else spec.gc_stable
        self.held_key = f"store:{self.store_id}"
        """This store's name in ``PynixdHeldBy``; a binary cache names its URL, which outlives a renamed id."""
        self._feature_matrix: dict[str, set[str]] | None = spec._effective_feature_matrix()
        self.asked_systems: frozenset[str] = frozenset()
        """The systems a probe asked this store about, when its spec names none. It may build others."""
        self._signing_keys: dict[str, SecretKey] = {}
        self.path_info_cache = cast(
            "TTLCache[str, ValidPathInfo, float]",
            TTLCache(
                maxsize=10000,
                ttl=300,
            ),
        )
        self._started: bool = False
        self._background = Background(f"store {self.store_id}")
        self._running: contextlib.AbstractAsyncContextManager[None] | None = None

    def human_readable_uri(self) -> str:
        """The name a log line gives this store, as ``StoreConfig::getHumanReadableURI``; a store with a URL gives that."""
        return str(self.store_id)

    @property
    def feature_matrix(self) -> dict[str, set[str]]:
        if self._feature_matrix is not None:
            return self._feature_matrix
        return {}

    @property
    def proven_feature_matrix(self) -> dict[str, set[str]] | None:
        """What builds proved this store builds, or ``None`` when nothing proved it."""
        return None

    @property
    def builds_itself(self) -> bool:
        """Whether op 36 sent to this store builds, with no scheduler: a daemon behind the store builds it."""
        return True

    @property
    def optimise_progress(self) -> OptimiseProgress | None:
        """What the deferred ``auto-optimise-store`` pass linked; ``None`` for a store that links no outputs later."""
        return None

    @property
    def sync_state(self) -> SyncState | None:
        """How the store syncs its new paths; ``None`` for a store that writes no files here."""
        return None

    @property
    def database_queues(self) -> dict[str, DatabaseSlots]:
        """What callers of the store's SQLite database wait for, by kind; empty for a store that pynixd reads no such file of."""
        return {}

    @property
    def features(self) -> AbstractSet[str]:
        """The worker-protocol features this store advertises.

        Empty here, and :class:`DaemonStore` overrides it with what the handshake
        returned. A store that speaks no worker protocol -- an HTTP binary
        cache -- advertises nothing, and that is the honest answer rather
        than a missing attribute.

        :attr:`DaemonProxy.honourable_features` unions these: one store with a
        feature is enough for pynixd to name it. That store is kept out by
        :attr:`no_schedule`, not by the absence of this property.
        """
        return frozenset()

    @property
    def keeps_provenance(self) -> bool:
        """Whether each path this store adds keeps the provenance its client sent, and each path info carries it back."""
        return False

    @property
    def takes_deltas(self) -> bool:
        """Whether pynixd may add a path to this store as a manifest and the files it lacks
        (``docs/design/delta-transfer.md``)."""
        return False

    @property
    def gives_deltas(self) -> bool:
        """Whether pynixd may read a path of this store as a manifest and the files it lacks
        (``docs/design/delta-transfer.md``)."""
        return False

    @property
    def delta_codec(self) -> DeltaCodec:
        """The codec of a delta with this store: the one every pynixd that takes or gives deltas reads."""
        return DeltaCodec.NONE

    @property
    def store_dir(self) -> str:
        """The store directory whose paths this store names (``StoreDirConfig::storeDir``): pynixd's own here."""
        return store_dir()

    @property
    def db(self) -> LocalStoreDB | None:
        """The store's own database, which pynixd reads directly. Only a store with an engine has one."""
        return None

    @property
    def is_healthy(self) -> bool:
        return True

    @property
    def in_flight(self) -> int:
        return 0

    def take_built_outputs(self, local: Store, paths: Iterable[StorePath]) -> None:
        """*paths*, outputs a build just put in *local*; a store that keeps built outputs queues them."""
        del local, paths

    @property
    def daemon_client(self) -> ScheduledStore | None:
        """The worker-protocol client that builds and transfers for this store, or ``None``.

        The scheduler builds on it and the substitution queue streams a NAR
        from it. An HTTP binary cache speaks no worker protocol and has none.
        """
        return None

    @property
    def local_builder(self) -> ScheduledStore | None:
        """The builder that builds into this store, or ``None``: the scheduler then builds on other stores only."""
        return self.daemon_client

    async def trust_policy(self) -> TrustPolicy:
        """Who may use this store and who is trusted. Nix's defaults here;
        :class:`LocalStore` reads what its Nix reads."""
        return TrustPolicy()

    async def daemon_header(self) -> DaemonHeader:
        """The header settings this store's Nix has with no ``SetOptions``. Nix's defaults here."""
        return DaemonHeader()

    # ── Lifecycle ───────────────────────────────────────────────────

    @abstractmethod
    async def start(self, sync_paths: bool = True) -> None:
        """Explicitly start the store and ensure it is ready for operations."""
        ...

    @abstractmethod
    async def close(self) -> None:
        """Close all resources."""
        ...

    async def __aenter__(self) -> Self:
        if self._running is not None:
            raise RuntimeError(f"store {self.store_id} is already open")
        running = self._run()
        await running.__aenter__()
        self._running = running
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> bool | None:
        running, self._running = self._running, None
        if running is None:
            raise RuntimeError(f"{type(self).__name__}.__aexit__ without __aenter__")
        return await running.__aexit__(exc_type, exc_val, exc_tb)

    @contextlib.asynccontextmanager
    async def _run(self) -> AsyncIterator[None]:
        """The store's lifetime: its background loops live in this block.

        A loop that raises leaves ``async with store`` as an :exc:`ExceptionGroup`,
        and the store closes.
        """
        async with self._background.running():
            try:
                await self.start()
                yield
            finally:
                # Shielded: a failed loop has cancelled this scope. The loops
                # stop before the connections they use close.
                with anyio.CancelScope(shield=True):
                    await self._background.aclose()
                    await self.close()

    # ── Connection / execution ──────────────────────────────────────

    @abstractmethod
    async def create_conn(self) -> Connection:
        """Create transport, construct Connection, and connect it."""
        ...

    @abstractmethod
    async def call(
        self,
        request: WireRequest,
        suppress_last: bool = False,
        raise_on_error: bool = False,
        skip_probe: bool = False,
    ) -> Any:
        """Send an operation to this store."""
        ...

    @abstractmethod
    async def execute(
        self,
        request: WireRequest,
        suppress_last: bool = False,
        skip_probe: bool = False,
    ) -> Any:
        """Execute an operation on this store."""
        ...

    # ── Nix's store methods (`docs/design/store-interface.md`) ───────
    #
    # Each one asks `execute` here, so a store that speaks the wire has them
    # with no code of its own. A store that answers without the wire
    # overrides them.

    async def is_valid_path(self, path: StorePath) -> bool:
        """Nix's ``isValidPath``."""
        response: IsValidPathResponse = await self.execute(IsValidPathRequest(path=path))
        return _answered(response).valid

    async def query_path_info(self, path: StorePath) -> ValidPathInfo | None:
        """Nix's ``queryPathInfo``: the info of *path*, or ``None`` when the store does not hold it."""
        response: QueryPathInfoResponse = _answered(await self.execute(QueryPathInfoRequest(path=path)))
        if not response.valid or response.info is None:
            return None
        return ValidPathInfo(path=path, info=response.info)

    async def query_path_from_hash_part(self, hash_part: str) -> StorePath | None:
        """Nix's ``queryPathFromHashPart``."""
        response: QueryPathFromHashPartResponse | None = await self.execute(
            QueryPathFromHashPartRequest(path=hash_part)
        )
        return None if response is None else _answered(response).value

    async def query_valid_paths(self, paths: Iterable[StorePath], *, substitute: bool = False) -> set[StorePath]:
        """Nix's ``queryValidPaths``. A substitution streams its log lines to the session's client as they come."""
        request = QueryValidPathsRequest(paths=set(paths), substitute=int(substitute))
        response: QueryValidPathsResponse = await self.execute(request)
        return _answered(response).paths

    async def query_closure(self, paths: Iterable[StorePath]) -> set[StorePath]:
        """Nix's ``computeFSClosure`` over the references of *paths*."""
        response: QueryClosureResponse = await self.execute(QueryClosureRequest(paths=set(paths)))
        return _answered(response).paths

    async def query_closure_with_info(self, paths: Iterable[StorePath]) -> list[ValidPathInfo]:
        """The closure of *paths* with each path's info, references first: op 105, pynixd's own."""
        response: QueryClosureWithInfoResponse = await self.execute(QueryClosureWithInfoRequest(paths=set(paths)))
        return _answered(response).infos

    async def query_closure_sizes(self, paths: Iterable[StorePath]) -> dict[StorePath, int]:
        """The closure of *paths*, each with its NAR size."""
        return {info.path: info.info.nar_size for info in await self.query_closure_with_info(paths)}

    async def signed_by(self, key: str, paths: Collection[StorePath]) -> set[StorePath]:
        """Those of *paths* with a signature that names *key*. The signature is not checked: a guess reads this."""
        del key, paths
        return set()

    async def hold(self, paths: Collection[str], holder: Hashable | None) -> None:
        """Keep *paths* from a collection until *holder* is released, as :func:`for_client` does for a request it answers.

        With no *holder*, only for the time after an answer.
        """
        del paths, holder

    def held_by(self, holder: Hashable) -> frozenset[str]:
        """The paths *holder* was told of (:func:`for_client`); empty for a store pynixd does not collect."""
        del holder
        return frozenset()

    def holds_file(self, holder: Hashable) -> str | None:
        """The name of the file under ``temproots`` with what :meth:`held_by` answers; ``None`` when there is none."""
        del holder
        return None

    def release_holds(self, holder: Hashable) -> None:
        """*holder* reads no path it was told of any more."""
        del holder

    async def add_temp_root(self, path: StorePath) -> None:
        """Nix's ``addTempRoot``."""
        _answered(await self.execute(AddTempRootRequest(path=path)))

    async def download_size(self, path: StorePath) -> int:
        """The bytes a substitute of *path* downloads, 0 when unknown (``misc.cc:139``)."""
        return 0

    async def read_nar(self, path: StorePath, nar_size: int) -> AsyncGenerator[bytes]:
        """The NAR of *path*, piece by piece: Nix's ``narFromPath``. A worker-protocol store reads it over a transfer connection."""
        client = self.daemon_client
        if client is None:
            raise TypeError(f"store {self.store_id} cannot stream NARs")
        # Closed inside the block: an unfinished read marks its connection dirty in the generator's
        # `finally`, and that has to happen before the pool gets the connection back.
        async with (
            NarReader(client) as nars,
            contextlib.aclosing(nars.read(path, nar_size)) as chunks,
        ):
            async for chunk in chunks:
                yield chunk

    async def find_realisation(self, key: DrvOutput, drv_path: StorePath, *, by_path: bool) -> Realisation | None:
        """The realisation of *key* this store holds: Nix's ``queryRealisation``. *by_path* names a binary cache's file layout."""
        del by_path
        return await query_realisation_over_wire(self, key, drv_path)

    async def query_valid_derivers(self, path: StorePath) -> set[StorePath]:
        """The `.drv` files in this store that give *path*: Nix's `queryValidDerivers` (`store-api.hh:603`)."""
        response: QueryValidDeriversResponse = _answered(await self.execute(QueryValidDeriversRequest(path=path)))
        return set(response.paths)

    @abstractmethod
    async def read_derivation(self, drv_store_path: StorePath | str) -> Derivation | None:
        """Fetch and parse a .drv file from this store."""
        ...

    async def read_derivations(self, drv_store_paths: Iterable[str]) -> dict[str, Derivation | None]:
        """:meth:`read_derivation` of each; ``None`` also for one that cannot be read, whose fault that method raises."""
        found: dict[str, Derivation | None] = {}
        for path in drv_store_paths:
            try:
                found[path] = await self.read_derivation(path)
            except (OSError, ValueError, PynixdError):
                found[path] = None
        return found

    async def output_hashes(self, parsed: Derivation) -> OutputHashes | None:
        """:func:`pynixd_store.drv_hash.output_hashes` of *parsed*, whose input derivations this store holds."""
        return await output_hashes(parsed, self.read_derivation)

    async def retire_idle_connections(self) -> int:
        """Close each connection to this store that nobody uses now.

        A garbage collection calls this first. A worker of the daemon holds a
        temporary root for each path that it took, and an idle connection
        keeps that worker alive, so the collector frees nothing that passed
        through pynixd. A store that pools no connection holds no such root
        and answers zero. Issue #20.
        """
        return 0

    # ── Signing ─────────────────────────────────────────────────────

    @property
    def signing_keys(self) -> Mapping[str, SecretKey]:
        """Read-only mapping of signing keys configured on this store."""
        return self._signing_keys

    @property
    def signing_key_names(self) -> list[str]:
        """List of signing key names configured on this store."""
        return list(self._signing_keys.keys())

    def get_signing_key(self, name: str) -> SecretKey:
        """Get a signing key by name."""
        key = self._signing_keys.get(name)
        if key is None:
            raise KeyError(f"Signing key '{name}' not found")
        return key

    # ── Path info cache ──────────────────────────────────────────────

    def add_path_info(self, info: ValidPathInfo) -> None:
        """Cache a single ValidPathInfo entry."""
        self.path_info_cache[str(info.path)] = info

    def add_path_infos(self, infos: Iterable[ValidPathInfo]) -> None:
        """Cache multiple ValidPathInfo entries."""
        for info in infos:
            self.path_info_cache[str(info.path)] = info

    def remember_copied(self, infos: Iterable[ValidPathInfo]) -> None:
        """Cache the path info of each path a copy just added, as the store registered it: a copy is never
        ``ultimate`` (``daemon.cc:516``). nixidae/nixidae#1008."""
        self.add_path_infos(as_copied(info) for info in infos)

    def get_path_info(self, path: object) -> ValidPathInfo | None:
        """Retrieve a cached ValidPathInfo entry, or None."""
        return self.path_info_cache.get(str(path))

    def forget_path_info(self, path: object) -> None:
        """Drop the cached entry for *path*, because something changed it.

        **A cache that nothing invalidates answers with the past.** This one
        has a 300 s TTL, and an operation that changes what ``QueryPathInfo``
        returns has to call this or the store keeps answering with the value
        from before its own write. ``nix-daemon`` holds no such cache and cannot
        have the fault, so every case of it is a divergence.

        ``AddSignatures`` and ``SignPathInfo`` are the operations that do it
        today: ``nix store sign`` used to succeed and ``nix path-info`` then
        reported no signature for the next five minutes.
        """
        self.path_info_cache.pop(str(path), None)

    # ── Executor infrastructure ─────────────────────────────────────

    @classmethod
    def _register_executor(cls, op: int, name: str) -> None:
        """Register a method as the executor for an operation."""
        cls._executors[op] = name

    @staticmethod
    def executor(op: int) -> Callable[[_F], _F]:
        """Decorator: register a method as the executor for an operation."""

        def decorator(method: _F) -> _F:
            cast("_TaggedExecutor", method)._pynixd_op = op
            return method

        return decorator

    # ── Wire executors ──────────────────────────────────────────────

    @executor(op=1)
    async def op_is_valid_path(self, request: Any, suppress_last: bool = False) -> Any:
        """IsValidPath (op 1). A wire store answers it; a native store answers through its plain methods."""
        raise OpNotImplementedError(f"{type(self).__name__} does not support {type(request).__name__}")

    @executor(op=26)
    async def op_query_path_info(self, request: Any, suppress_last: bool = False) -> Any:
        """QueryPathInfo (op 26). A wire store answers it; a native store answers through its plain methods."""
        raise OpNotImplementedError(f"{type(self).__name__} does not support {type(request).__name__}")

    @executor(op=29)
    async def op_query_path_from_hash_part(self, request: Any, suppress_last: bool = False) -> Any:
        """QueryPathFromHashPart (op 29). A wire store answers it; a native store answers through its plain methods."""
        raise OpNotImplementedError(f"{type(self).__name__} does not support {type(request).__name__}")

    @executor(op=31)
    async def op_query_valid_paths(self, request: Any, suppress_last: bool = False) -> Any:
        """QueryValidPaths (op 31). A wire store answers it; a native store answers through its plain methods."""
        raise OpNotImplementedError(f"{type(self).__name__} does not support {type(request).__name__}")

    @executor(op=38)
    async def op_nar_from_path(self, request: Any, suppress_last: bool = False) -> Any:
        """NarFromPath (op 38). A wire store answers it; a native store answers through its plain methods."""
        raise OpNotImplementedError(f"{type(self).__name__} does not support {type(request).__name__}")


def get_current_system() -> str:
    """Return the current system identifier (e.g., x86_64-linux)."""
    import platform

    machine = platform.machine()
    system = platform.system().lower()
    if system == "darwin":
        system = "darwin"
    return f"{machine}-{system}"


# Populate Store._executors from methods decorated with @executor (__init_subclass__
# only fires for subclasses, not the base class itself).
for _name, _method in Store.__dict__.items():
    if callable(_method) and (op := getattr(_method, "_pynixd_op", None)) is not None:
        Store._executors[op] = _name
