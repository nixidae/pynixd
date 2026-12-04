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
from typing import TYPE_CHECKING, Any, ClassVar, Protocol, Self, TypeVar, cast

import anyio
import structlog
from cachetools import TTLCache

from nix_daemon_protocol.add_temp_root import AddTempRootRequest
from nix_daemon_protocol.ensure_path import EnsurePathRequest
from nix_daemon_protocol.is_valid_path import IsValidPathRequest
from nix_daemon_protocol.keyed_drv_output import KeyedDrvOutput
from nix_daemon_protocol.logging import reply_error
from nix_daemon_protocol.logs import LogError
from nix_daemon_protocol.query_all_valid_paths import QueryAllValidPathsRequest
from nix_daemon_protocol.query_missing import QueryMissingRequest
from nix_daemon_protocol.query_path_from_hash_part import QueryPathFromHashPartRequest
from nix_daemon_protocol.query_path_info import QueryPathInfoRequest
from nix_daemon_protocol.query_valid_paths import QueryValidPathsRequest
from nix_daemon_protocol.register_drv_output import RegisterDrvOutputRequest
from nix_daemon_protocol.store_dir import store_dir
from nix_daemon_protocol.unkeyed_realisation import UnkeyedRealisation
from nix_daemon_protocol.valid_path_info import ValidPathInfo
from pynixd_store.background import Background
from pynixd_store.store_path import StorePath

from ..daemon_extensions.query_closure import QueryClosureRequest
from ..daemon_extensions.query_closure_with_info import QueryClosureWithInfoRequest
from ..exceptions import BackendError, OpNotImplementedError
from ..experiments import active
from ..session_options import DaemonHeader
from ..trust import TrustPolicy
from .copied import as_copied
from .daemon_writes import DaemonWrites
from .realisation_query import query_realisation_over_wire

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, AsyncIterator, Iterable, Iterator, Mapping, Set as AbstractSet
    from pathlib import Path
    from types import TracebackType

    from nix_daemon_protocol.derived_path import DerivedPath
    from nix_daemon_protocol.ids import StoreId
    from nix_daemon_protocol.is_valid_path import IsValidPathResponse
    from nix_daemon_protocol.query_all_valid_paths import QueryAllValidPathsResponse
    from nix_daemon_protocol.query_missing import QueryMissingResponse
    from nix_daemon_protocol.query_path_from_hash_part import QueryPathFromHashPartResponse
    from nix_daemon_protocol.query_path_info import QueryPathInfoResponse
    from nix_daemon_protocol.query_valid_paths import QueryValidPathsResponse
    from nix_daemon_protocol.wire_ops import WireRequest, WireResponse
    from pynixd_store.drv_parser import Derivation
    from pynixd_store.local_store_db import LocalStoreDB
    from pynixd_store.signing import SecretKey
    from pynixd_store.source import Source

    from ..config import StoreSpecBase
    from ..connection import ClientConn, Connection
    from ..daemon_extensions.query_closure import QueryClosureResponse
    from ..daemon_extensions.query_closure_with_info import QueryClosureWithInfoResponse
    from ..serde import DrvOutput, Realisation, SetOptionsRequest
    from ..state_models import ExperimentRow
    from .daemon import DaemonStore
    from .local_db import LocalDBStore
    from .scheduled import ScheduledStore


log = structlog.get_logger(__name__)

_F = TypeVar("_F", bound=Callable[..., Any])

_UNMARKED: ContextVar[bool] = ContextVar("pynixd_store_unmarked", default=False)


@contextlib.contextmanager
def unmarked() -> Iterator[None]:
    """The store calls in this block record no access marks.

    The collector weighs dead candidates with ordinary queries, and a mark
    would freshen exactly the paths the pass judges. Only `LocalDBStore`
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


def _answered[R: WireResponse](response: R) -> R:
    """*response*, or the daemon's error as `BackendError`.

    `call` reads with `raise_on_error=False`, so an error arrives as a
    `LogError` in the logs and the body keeps its defaults: an empty set
    reads as "nothing valid". A plain method raises instead.
    """
    for message in response.logs.messages:
        if isinstance(message, LogError):
            raise reply_error(BackendError(message.msg))
    return response


class _TaggedExecutor(Protocol):
    """A method that `Store.executor` has tagged with its operation."""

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
        self.priority = spec.priority
        self.trusted = spec.trusted
        self.want_mass_query = bool(spec.want_mass_query)
        """Nix's `want-mass-query`: the URL's, else false, and a binary cache's `nix-cache-info` sets the default."""
        self.no_schedule = spec.no_schedule
        self.nix_bin = spec.nix_bin
        self.session_only = False
        """A store of a client's `builders`: only that client's builds go here (`pynixd/session_builders.py`)."""
        self.pool: str | None = spec.pool
        """The provisioning pool that launched this builder; `None` for a configured store."""
        self.reference_key: object | None = spec.reference_key()
        """The key of the substituter URL this store stands for: `StoreSpecBase.reference_key`."""
        self.experiments: list[ExperimentRow] = active(spec, str(spec.store_id))
        self.gc_defer = spec.gc_defer
        """Here and not in `DaemonStore`: an HTTP binary cache is the store
        this flag exists for, and it speaks no worker protocol."""
        self.gc_stable = spec.stable_by_default() if spec.gc_stable is None else spec.gc_stable
        self.held_key = f"store:{self.store_id}"
        """This store's name in `PynixdHeldBy`; a binary cache names its URL, which outlives a renamed id."""
        self._feature_matrix: dict[str, set[str]] | None = spec._effective_feature_matrix()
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
        """The name a log line gives this store, as `StoreConfig::getHumanReadableURI`; a store with a URL gives that."""
        return str(self.store_id)

    @property
    def feature_matrix(self) -> dict[str, set[str]]:
        if self._feature_matrix is not None:
            return self._feature_matrix
        return {}

    @property
    def proven_feature_matrix(self) -> dict[str, set[str]] | None:
        """What builds proved this store builds, or `None` when nothing proved it."""
        return None

    @property
    def features(self) -> AbstractSet[str]:
        """The worker-protocol features this store advertises.

        Empty here, and `DaemonStore` overrides it with what the handshake
        returned. A store that speaks no worker protocol -- an HTTP binary
        cache -- advertises nothing, and that is the honest answer rather
        than a missing attribute.

        `DaemonProxy.honourable_features` unions these: one store with a
        feature is enough for pynixd to name it. That store is kept out by
        `no_schedule`, not by the absence of this property.
        """
        return frozenset()

    @property
    def answers_active_builds(self) -> bool:
        """Whether this store answers `QueryActiveBuilds` (op 48) with every build it runs."""
        return False

    @property
    def keeps_provenance(self) -> bool:
        """Whether each path this store adds keeps the provenance its client sent, and each path info carries it back."""
        return False

    @property
    def store_dir(self) -> str:
        """The store directory whose paths this store names (`StoreDirConfig::storeDir`): pynixd's own here."""
        return store_dir()

    @property
    def db(self) -> LocalStoreDB | None:
        """The store's own database, which pynixd reads directly. Only `LocalDBStore` has one."""
        return None

    @property
    def is_healthy(self) -> bool:
        return True

    @property
    def opened(self) -> bool:
        """Whether the store opened; a binary cache whose `nix-cache-info` failed is in no substituter list."""
        return True

    @property
    def in_flight(self) -> int:
        return 0

    @property
    def asked_last(self) -> bool:
        """Whether a substitution asks this store only after every other one missed the path."""
        return False

    @property
    def joins_every_client(self) -> bool:
        """Whether this substituter joins the list of a client that names its own: no client can name it by URL."""
        return False

    def vouches_for(self, info: ValidPathInfo) -> bool:
        """Whether this store's own key signed *info*, so a substitution takes it whatever keys the client trusts."""
        del info
        return False

    def take_built_outputs(self, local: Store, paths: Iterable[StorePath]) -> None:
        """*paths*, outputs a build just put in *local*; a store that keeps built outputs queues them."""
        del local, paths

    @property
    def daemon_client(self) -> ScheduledStore | None:
        """The worker-protocol client that builds and transfers for this store, or `None`.

        The scheduler builds on it and the substitution queue streams a NAR
        from it. An HTTP binary cache speaks no worker protocol and has none.
        """
        return None

    async def external_builder_systems(self, options: SetOptionsRequest | None) -> frozenset[str]:
        """The systems that the external builders of this store take under the session's settings; none here."""
        del options
        return frozenset()

    @property
    def local_builder(self) -> ScheduledStore | None:
        """The builder that builds into this store, or `None`: the scheduler then builds on other stores only."""
        return self.daemon_client

    @property
    def output_source(self) -> DaemonStore | LocalDBStore | None:
        """The store that answers for and streams what this store built, or `None`: an HTTP binary cache builds
        nothing."""
        return None

    async def trust_policy(self) -> TrustPolicy:
        """Who may use this store and who is trusted. Nix's defaults here;
        `LocalStore` reads what its Nix reads."""
        return TrustPolicy()

    async def daemon_header(self) -> DaemonHeader:
        """The header settings this store's Nix has with no `SetOptions`. Nix's defaults here."""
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

        A loop that raises leaves `async with store` as an `ExceptionGroup`,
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
        client: ClientConn | None = None,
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
        client: ClientConn | None = None,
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
        """Nix's `isValidPath`."""
        response: IsValidPathResponse = await self.execute(IsValidPathRequest(path=path))
        return _answered(response).valid

    async def query_path_info(self, path: StorePath) -> ValidPathInfo | None:
        """Nix's `queryPathInfo`: the info of *path*, or `None` when the store does not hold it."""
        response: QueryPathInfoResponse = _answered(await self.execute(QueryPathInfoRequest(path=path)))
        if not response.valid or response.info is None:
            return None
        return ValidPathInfo(path=path, info=response.info)

    async def query_path_from_hash_part(self, hash_part: str) -> StorePath | None:
        """Nix's `queryPathFromHashPart`."""
        response: QueryPathFromHashPartResponse | None = await self.execute(
            QueryPathFromHashPartRequest(path=hash_part)
        )
        return None if response is None else _answered(response).value

    async def query_valid_paths(
        self, paths: Iterable[StorePath], *, substitute: bool = False, logs: ClientConn | None = None
    ) -> set[StorePath]:
        """Nix's `queryValidPaths`. A substitution streams its log lines to *logs* as they come."""
        request = QueryValidPathsRequest(paths=set(paths), substitute=int(substitute))
        response: QueryValidPathsResponse = await self.execute(request, client=logs)
        return _answered(response).paths

    async def query_all_valid_paths(self) -> set[StorePath]:
        """Nix's `queryAllValidPaths`."""
        response: QueryAllValidPathsResponse = await self.execute(QueryAllValidPathsRequest())
        return _answered(response).paths

    async def query_closure(self, paths: Iterable[StorePath]) -> set[StorePath]:
        """Nix's `computeFSClosure` over the references of *paths*."""
        response: QueryClosureResponse = await self.execute(QueryClosureRequest(paths=set(paths)))
        return _answered(response).paths

    async def query_closure_with_info(self, paths: Iterable[StorePath]) -> list[ValidPathInfo]:
        """The closure of *paths* with each path's info, references first: op 105, pynixd's own."""
        response: QueryClosureWithInfoResponse = await self.execute(QueryClosureWithInfoRequest(paths=set(paths)))
        return _answered(response).infos

    async def query_closure_sizes(self, paths: Iterable[StorePath]) -> dict[StorePath, int]:
        """The closure of *paths*, each with its NAR size."""
        return {info.path: info.info.nar_size for info in await self.query_closure_with_info(paths)}

    async def register_drv_output(self, realisation: Realisation, drv_path: StorePath) -> None:
        """Nix's `registerDrvOutput`: *realisation* of an output of *drv_path*.

        The request carries both wire shapes, and the codec writes the one the
        peers agreed on (`realisation-with-path-not-hash`).
        """
        if realisation.out_path is None:
            raise ValueError(f"realisation {realisation.id} has no output path")
        request = RegisterDrvOutputRequest(
            realisation=realisation,
            keyed_drv_output=KeyedDrvOutput(drv_path=drv_path, output_name=realisation.id.output_name),
            # The whole path: `Realisation` carries the bare `<hash>-<name>`,
            # and the feature shape writes a `StorePath`. The bare name made the
            # daemon answer "not an absolute path", and `ca:build-cache` read it.
            unkeyed_realisation=UnkeyedRealisation(
                out_path=StorePath(str(realisation.out_path)), signatures=set(realisation.signatures)
            ),
        )
        _answered(await self.execute(request))

    async def add_temp_root(self, path: StorePath) -> None:
        """Nix's `addTempRoot`."""
        _answered(await self.execute(AddTempRootRequest(path=path)))

    async def ensure_path(self, path: StorePath, *, logs: ClientConn | None = None) -> None:
        """Nix's `ensurePath`: substitute *path* when the store lacks it. The substitution streams its log lines to *logs*."""
        _answered(await self.execute(EnsurePathRequest(path=path), client=logs))

    async def query_missing(
        self, targets: Iterable[DerivedPath], *, logs: ClientConn | None = None
    ) -> QueryMissingResponse:
        """Nix's `queryMissing`: what *targets* need built, substituted, or cannot be known."""
        response: QueryMissingResponse = await self.execute(
            QueryMissingRequest(derived_paths=set(targets)), client=logs
        )
        return _answered(response)

    async def download_size(self, path: StorePath) -> int:
        """The bytes a substitute of *path* downloads, 0 when unknown (`misc.cc:139`)."""
        return 0

    def local_tree(self, path: StorePath) -> Path | None:
        """*path*'s files on this machine, for a copy by the kernel instead of a NAR; `None` when they are elsewhere."""
        del path
        return None

    async def read_nar(self, path: StorePath, nar_size: int) -> AsyncGenerator[bytes]:
        """The NAR of *path*, piece by piece: Nix's `narFromPath`. A worker-protocol store reads it over a transfer connection."""
        client = self.daemon_client
        if client is None:
            raise TypeError(f"store {self.store_id} cannot stream NARs")
        # Imported here: `nar_reader` imports `local_db`, which imports this module.
        from .nar_reader import NarReader  # noqa: PLC0415 -- the import cycle above

        # Closed inside the block: an unfinished read marks its connection dirty in the generator's
        # `finally`, and that has to happen before the pool gets the connection back.
        async with (
            NarReader(client) as nars,
            contextlib.aclosing(nars.read(path, nar_size)) as chunks,
        ):
            async for chunk in chunks:
                yield chunk

    async def add_to_store(
        self, info: ValidPathInfo, source: Source, *, repair: bool = False, dont_check_sigs: bool = False
    ) -> None:
        """Nix's `addToStore(info, source)`: the path *info* names, its NAR read from *source*. The daemon takes op 39."""
        client = self.daemon_client
        if client is None:
            raise OpNotImplementedError(f"{type(self).__name__} does not support AddToStoreNarRequest")
        await DaemonWrites(client).add_to_store(info, source, repair=repair, dont_check_sigs=dont_check_sigs)

    async def add_multiple_to_store(
        self,
        count: int,
        paths: AsyncIterator[tuple[ValidPathInfo, Source]],
        *,
        repair: bool = False,
        dont_check_sigs: bool = False,
    ) -> None:
        """Nix's `addMultipleToStore`: *count* paths, each NAR read to its end before the next path.

        The daemon takes them as one op 44. A store with no daemon adds each path with `add_to_store`, in
        the order *paths* gives, as `Store::addMultipleToStore` does (`store-api.cc:220`).
        """
        client = self.daemon_client
        if client is None:
            async for info, nar in paths:
                await self.add_to_store(info, nar, repair=repair, dont_check_sigs=dont_check_sigs)
            return
        await DaemonWrites(client).add_multiple_to_store(count, paths, repair=repair, dont_check_sigs=dont_check_sigs)

    async def find_realisation(self, key: DrvOutput, drv_path: StorePath, *, by_path: bool) -> Realisation | None:
        """The realisation of *key* this store holds: Nix's `queryRealisation`. *by_path* names a binary cache's file layout."""
        del by_path
        return await query_realisation_over_wire(self, key, drv_path)

    @abstractmethod
    async def read_derivation(self, drv_store_path: StorePath | str) -> Derivation | None:
        """Fetch and parse a .drv file from this store."""
        ...

    async def add_text_to_store(self, name: str, text: str, references: AbstractSet[str]) -> str:
        """Put a text file in this store, and answer the path it took.

        `Store::addTextToStore` of Nix, which `writeDerivation` uses to put a
        resolved derivation in the store. A store that cannot do this raises,
        and the caller then keeps the derivation it has.
        """
        raise NotImplementedError(f"{type(self).__name__} cannot add a text file to its store")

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
        `ultimate` (`daemon.cc:516`). nixidae/nixidae#1008."""
        self.add_path_infos(as_copied(info) for info in infos)

    def get_path_info(self, path: object) -> ValidPathInfo | None:
        """Retrieve a cached ValidPathInfo entry, or None."""
        return self.path_info_cache.get(str(path))

    def forget_path_info(self, path: object) -> None:
        """Drop the cached entry for *path*, because something changed it.

        **A cache that nothing invalidates answers with the past.** This one
        has a 300 s TTL, and an operation that changes what `QueryPathInfo`
        returns has to call this or the store keeps answering with the value
        from before its own write. `nix-daemon` holds no such cache and cannot
        have the fault, so every case of it is a divergence.

        `AddSignatures` and `SignPathInfo` are the operations that do it
        today: `nix store sign` used to succeed and `nix path-info` then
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
    async def op_is_valid_path(self, request: Any, client: Any = None, suppress_last: bool = False) -> Any:
        """IsValidPath (op 1). A wire store answers it; a native store answers through its plain methods."""
        raise OpNotImplementedError(f"{type(self).__name__} does not support {type(request).__name__}")

    @executor(op=26)
    async def op_query_path_info(self, request: Any, client: Any = None, suppress_last: bool = False) -> Any:
        """QueryPathInfo (op 26). A wire store answers it; a native store answers through its plain methods."""
        raise OpNotImplementedError(f"{type(self).__name__} does not support {type(request).__name__}")

    @executor(op=29)
    async def op_query_path_from_hash_part(self, request: Any, client: Any = None, suppress_last: bool = False) -> Any:
        """QueryPathFromHashPart (op 29). A wire store answers it; a native store answers through its plain methods."""
        raise OpNotImplementedError(f"{type(self).__name__} does not support {type(request).__name__}")

    @executor(op=31)
    async def op_query_valid_paths(self, request: Any, client: Any = None, suppress_last: bool = False) -> Any:
        """QueryValidPaths (op 31). A wire store answers it; a native store answers through its plain methods."""
        raise OpNotImplementedError(f"{type(self).__name__} does not support {type(request).__name__}")

    @executor(op=38)
    async def op_nar_from_path(self, request: Any, client: Any = None, suppress_last: bool = False) -> Any:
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
