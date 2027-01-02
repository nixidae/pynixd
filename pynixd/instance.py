"""Core pynixd instance orchestration."""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import errno
import importlib
import math
import os
import random
import socket
import sys
import time
from collections import Counter
from pathlib import Path
from typing import TYPE_CHECKING, Any, Final

import anyio
import anyio.lowlevel
import anyio.to_thread
import structlog

from nix_daemon_protocol.add_multiple_to_store import UNVERSIONED_PATH_INFO
from nix_daemon_protocol.experimental_features import set_experimental_features
from nix_daemon_protocol.ids import LOCAL_STORE_ID, StoreId
from nix_daemon_protocol.store_dir import set_real_store_dir, set_store_dir
from pynixd_store import developer
from pynixd_store.background import Background
from pynixd_store.bucket_content import BucketContent
from pynixd_store.bucket_gc import footprint
from pynixd_store.builder.cgroup import default_cores, limits_memory
from pynixd_store.database import DatabaseBusy
from pynixd_store.db_migrations import REQUIRED_VERSION
from pynixd_store.developer import Subsystem
from pynixd_store.drv_hash import configure_memos, sweep_memos
from pynixd_store.drv_parser import PARSED
from pynixd_store.errors import BucketFault
from pynixd_store.gc import LivenessWatch, over_target
from pynixd_store.instance_db import InstanceDB
from pynixd_store.instance_state import InstanceState
from pynixd_store.local_store_db import DatabaseError, unmigrated_schema
from pynixd_store.parts import observe as observe_parts
from pynixd_store.store_layout import DEFAULT_STORE_DIR

from . import _optional, builder_platforms, metrics, store as store_package, wire
from ._lazy import ssh_connection_lost
from .allocator import outside_the_session
from .bucket_logs import BuildLogSweep
from .bucket_losses import BucketLossWatch
from .config import (
    LeaseSpec,
    LocalSocketStoreSpec,
    PynixdSettings,
    SuccessorStoreSpec,
    UndecidedStoreError,
)
from .context import PynixdContext, StoreStart
from .end_notice import EndNotice
from .exceptions import GCNotPermittedError, StoreUnreachable, error_text
from .execution import vouched_outputs
from .gc import Collector, cold_tier_of, store_usage
from .gc_root_sources import RootSet, keep_links, make_root_sets, tell_others
from .goals import GoalEngine
from .goals.substitute_paths import staging_importer, valid_substituting
from .handover import HandoverControl, ListenerName, local_store_key, raw_socket
from .health import HealthReport, LoopLagMonitor, StallWatchdog, WorkerThreadMonitor
from .host_rules import HostRuleError, read_host_rules
from .housekeeping import Housekeeping
from .large_results import POOL_STORE, RESULTS, LargeResults, bucket_of_results
from .liveness_watch import DirtyFlag, StableRootsWatch
from .operation_parts import PartsObserver, time_the_worker_threads
from .placement import StartFailure, hands_off
from .recursive import RecursiveNix
from .rule_plugin import rule_plugin
from .scheduler import Scheduler
from .serde.auth import Role
from .serde.protocol import PynixdGCAction
from .server_plugins import END_TIMEOUT, load_server_plugins, named
from .session_builders import SessionBuilders
from .signer import Signer
from .state import upstream_in_flight
from .store import LocalStore, Store, is_build_pod_store, is_s3_binary_cache
from .store.abilities import SignatureStore
from .store.bucket_store import BucketStore
from .store.engine_store import EngineStore
from .store.http_binary_cache import configure_transfer
from .store.served import ServedLocalStore
from .store.successor import SuccessorStore
from .store_start import start_limit
from .store_url import reference_key, substituter_spec
from .system_features import effective_required_features
from .tcp_listen import adopt_tcp
from .tracing import NO_TRACING
from .tracing_log import LoggedTracing
from .trusted_file import Owners
from .unix_server import UnixServer, bind_unix_server, serve_adopted, serve_unix_clients
from .unvouched import UnvouchedPaths
from .worker_threads import WorkerThreadUse

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Awaitable, Callable, Iterable, Mapping, Sequence
    from types import TracebackType

    import asyncssh
    from aiohttp import web
    from anyio.abc import TaskStatus

    from pynixd_store.lease import Lease
    from pynixd_store.local_store_db import LocalStoreDB
    from pynixd_store.store_path import StorePath

    from .build_queue import QueuedBuild
    from .cold_tier import ColdTier, ColdUploader, LossWatch
    from .daemon_extensions.pynixd_collect_garbage import PynixdCollectGarbageResponse
    from .handover import Inherited, Offer, SessionState
    from .holder_route import HolderRoute
    from .http_server import PynixdHttpServer
    from .provisioning.kubernetes import KubernetesProvider, NodeCache
    from .provisioning.provider import Provider
    from .provisioning.provisioner import Provisioner
    from .reverse_client import ReverseInitiator
    from .reverse_server import Joiner
    from .serde import BuildDerivationResponse
    from .tracing import Tracing

log = structlog.get_logger(__name__)


_SCHEMA_POLL_SECONDS: Final = 2.0


class StandbyStopped(Exception):  # noqa: N818 -- a stop on request, not an error
    """A stop ended the wait for the lease or for a schema step: the start raises this, and the daemon exits 0."""


@dataclasses.dataclass(frozen=True, slots=True)
class _StoreHost:
    """The task that holds one store open: cancel *scope*, then await *done*."""

    scope: anyio.CancelScope = dataclasses.field(default_factory=anyio.CancelScope)
    done: anyio.Event = dataclasses.field(default_factory=anyio.Event)


# The size of `sun_path` in `struct sockaddr_un`, per platform. The kernel
# copies the path into that array, so a longer one cannot be bound at all.
# `sys.platform` and not a `uname` call, because the value is a property of
# the C library this process was built against.
LIVENESS_RETRY = 30.0
"""The wait after a liveness refresh that found the database locked."""

LIVENESS_BUSY_LIMIT = 10
"""The locked refreshes in a row that are an error: with :data:`LIVENESS_RETRY`, five minutes without one."""

SILENT_UPSTREAM_WARN = 600.0
"""Seconds of silence after which an upstream operation is logged once."""
SILENT_UPSTREAM_CHECK = 60.0
DRAIN_POLL = 1.0
HAND_OFF_BACKOFF: Final = (1.0, 30.0)
"""The first and the longest wait between two tries to reach the successor (docs/design/handover-queue.md)."""
HAND_OFF_LIMIT: Final = 60.0
"""How long a draining process's scheduler may take to end one pass before the waiting clients hear of it. Three old
processes ran no pass for up to 146 minutes, and their clients waited in silence (nixidae/nixidae#2379)."""
HAND_OFF_CHECK: Final = 10.0
"""Seconds between two looks at the builds that wait in a draining process."""
_BUILD_POD_TEMPLATES: Final = "build pod templates"
"""Who holds the paths that the templates of the build pods name."""

_PATH_ACCESS_PRUNE_S: Final = 3600.0
"""Between two prunes of ``PynixdPathAccess`` (:meth:`LocalStoreDB.prune_path_access`)."""
_AGE_STEPS: Final = 24
"""A drive that ``gc_min_life`` ended over the target waits this part of it for paths to age: 15 minutes of 6 hours."""

STORE_START_BACKOFF: Final = (1.0, 60.0)
"""Seconds before the first restart of a store whose start failed, and the most between two: :class:`SSHStore`'s
``INITIAL_BACKOFF`` and ``MAX_BACKOFF``, so a store that never started and one that lost its link wait alike."""
STORES_OPEN_LIMIT: Final = 30.0
"""How long the store set may wait for its slowest store before :meth:`Server._open_stores` says it is open. A cache
not open by then is not asked, so the limit stays above the slowest healthy start: 1.3 to 5.1 s on dynhetz on
2026-12-28, and more than 10 s for a test server's builder on a loaded CI runner. A store whose start never ended
held every cache question for good: nixidae/nixidae#2377."""

_SUN_PATH_LIMIT = {"linux": 108, "darwin": 104}
_SUN_PATH_LIMIT_DEFAULT = 104
"""The smaller of the two, for a platform this table does not name. A path
that a stricter limit accepts is bindable everywhere."""


_UNREACHABLE_ERRNOS: Final = frozenset({errno.EHOSTUNREACH, errno.ENETUNREACH, errno.EHOSTDOWN, errno.ENETDOWN})
"""What a connect to an address with no host behind it gives, as a pod's address after the pod is gone."""


class _StartTookTooLong(TimeoutError):
    """A start that :func:`~pynixd.store_start.start_limit` cut: unreachable, as :func:`failed_to_connect` reads a TimeoutError."""


def _start_of(store: Store) -> StoreStart:
    return StoreStart(store, time.monotonic(), time.strftime("%H:%M:%S UTC", time.gmtime()))


def failed_to_connect(exc: BaseException) -> bool:
    """Whether a store's start failed for want of a connection, and not for a refusal such as a key the store denies.

    asyncssh's :exc:`ConnectionLost` is the answer of a TCP proxy with no backend: it accepts, then closes. Not
    every :exc:`OSError`: a missing key file or socket path is a mistake in the configuration, and fails at once.
    """
    if isinstance(exc, BaseExceptionGroup):
        return all(failed_to_connect(one) for one in exc.exceptions)
    if isinstance(exc, OSError) and exc.errno in _UNREACHABLE_ERRNOS:
        return True
    return isinstance(exc, (StoreUnreachable, ConnectionError, TimeoutError, socket.gaierror, *ssh_connection_lost()))


def _lease_spec(settings: PynixdSettings) -> LeaseSpec | None:
    spec = settings.stores.get(str(LOCAL_STORE_ID))
    return spec.postgres.lease if isinstance(spec, LocalSocketStoreSpec) and spec.postgres is not None else None


def _has_lease(settings: PynixdSettings) -> bool:
    """Whether the local store's PostgreSQL database names a lease: an HA pair, or one instance that holds it."""
    return _lease_spec(settings) is not None


def _adopt_store_dir(local_store: Store) -> None:
    """Take the two store directories from the store that pynixd serves.

    **They are not always the same directory, and which one moves depends on
    the shape of the store.** ``--store <root>`` puts the files at
    ``<root>/nix/store`` and leaves ``builtins.storeDir`` at ``/nix/store``.
    Measured against Nix 2.34.8: ``nix --store $T eval --expr
    builtins.storeDir`` answers ``"/nix/store"``, and the layout appears under
    ``$T/nix/store``. ``NIX_STORE_DIR`` moves both, because a relocated store
    keeps its files at the directory that its paths name.

    :class:`StoreLayout` answers both, so this reads the layout of the store rather
    than a root. It used to set the real directory alone, from the root, and
    a relocated store then got ``/nix/store`` for the logical one and answered
    a store path that no client could read. Issue nixidae/nixidae#215.

    A store at ``/`` changes neither, and it is the default.

    Issue nixidae/nixidae#212 holds what one constant did instead: it put ``/nix/store/`` in
    front of a path that already named another store, and reported nothing.
    """
    layout = getattr(local_store, "layout", None)
    if layout is None:
        return
    if layout.real_store_dir != DEFAULT_STORE_DIR:
        set_real_store_dir(layout.real_store_dir)
    if layout.store_dir != DEFAULT_STORE_DIR:
        set_store_dir(layout.store_dir)


def _signer(local_store: Store) -> Signer | None:
    """The instance :class:`Signer` over a local store pynixd writes; ``None`` over a daemon alone, which signs nothing.

    The keys are the local store's ``secret-key-files``.
    """
    if not isinstance(local_store, EngineStore) or not isinstance(local_store, SignatureStore):
        return None
    engine = local_store.engine

    async def key_files() -> tuple[str, ...]:
        return tuple((await engine.settings()).secret_key_files)

    return Signer(
        local_store,
        key_files,
        sign_added_paths=local_store.host.settings.sign_added_paths,
        unvouched=UnvouchedPaths(local_store),
        build_trace=engine,
    )


def _configured_substituters(local_store: Store) -> Sequence[str] | None:
    """The substituters the local store's :attr:`nix_config` names, or ``None`` without one.

    ``None`` defers to what the daemon's own nix.conf says, which :meth:`Server.start`
    reads. In a given :attr:`nix_config`, an unset ``substituters`` is Nix's default.
    """
    nix_config = getattr(local_store, "nix_config", None)
    if nix_config is None:
        return None
    configured = getattr(nix_config, "substituters", None)
    return ["https://cache.nixos.org/"] if configured is None else configured


def _add_substituter_stores(
    stores: dict[StoreId, Store], configured: Sequence[str], settings: PynixdSettings
) -> list[Store]:
    """A store in *stores* for each substituter of *configured* the registry opens and *stores* lacks; returns the new ones.

    :func:`store_url.substituter_spec` leaves out this pynixd's own HTTP cache, and
    a ``file://`` directory pynixd cannot read, which the daemon may: it stays
    in :attr:`SubstitutionQueue.uncovered`, so the daemon answers for it, and its
    paths do not read as missing.
    """
    added: list[Store] = []
    keys = {store.reference_key for store in stores.values()} - {None}
    for url in configured:
        key = reference_key(url)
        if key is None or key in keys:
            continue
        spec = substituter_spec(url, settings)
        if spec is None:
            continue
        store_id = StoreId(str(spec.store_id))
        stores[store_id] = spec.to_store(str(store_id))
        added.append(stores[store_id])
        keys.add(key)
    return added


_START_PAIRS: Final = ((wire.PROTOCOL_VERSION, frozenset[str]()), (UNVERSIONED_PATH_INFO, frozenset[str]()))
"""The codec pairs no handshake names: build logs and stderr at pynixd's own version, and the path infos of an
unversioned ``AddMultipleToStore`` stream."""


def keeps_spans(settings: PynixdSettings) -> bool:
    """Whether this is a rented machine that names no collector: its controller fetches the spans. Of two controllers the
    first to ask would get those of the other's builds."""
    dials = settings.reverse_initiators
    return settings.tracing.endpoint is None and len(dials) == 1 and dials[0].join_ticket is not None


def optional_modules(settings: PynixdSettings, stores: Iterable[Store]) -> frozenset[str]:
    """The :mod:`_optional` modules a server with *settings* and *stores* runs."""
    wanted = {
        "ssh_server": settings.ssh_port is not None,
        "http_server": settings.http_port is not None or settings.https_port is not None,
        "reverse_server": settings.reverse_acceptor.enabled,
        "reverse_client": bool(settings.reverse_initiators),
        "tracing_otel": settings.tracing.endpoint is not None,
        "kept_spans": keeps_spans(settings),
        "builder_spans": settings.tracing.builders and settings.tracing.endpoint is not None,
        "holder_route": (lease := _lease_spec(settings)) is not None and lease.kubernetes is not None,
        "cold_tier": settings.gc_enabled and any(is_s3_binary_cache(store) and store.gc_cold for store in stores),
    }
    return frozenset(name for name, used in wanted.items() if used)


def preload(modules: Iterable[str]) -> None:
    """Load what a server needs later, so its first use does not load it on the event loop. It blocks.

    The :mod:`_optional` *modules* (an import reads files), the codecs of
    :data:`_START_PAIRS` (a codec compiles at its first message), and a build's
    default cores (they come from cgroup files). A server names only the
    modules its settings run (:func:`optional_modules`): all of them are 35 MiB of a
    node agent that runs none (nixidae/nixidae#1931).
    """
    _optional.preload(modules)
    default_cores()
    limits_memory()
    for version, features in _START_PAIRS:
        wire.compile_codecs(version, features)


class Server:
    """Programmatic pynixd server instance.

    Accepts either a ``PynixdSettings`` object (from config file + env vars)
    or individual kwargs for programmatic/test use.
    """

    def __init__(
        self,
        stores: dict[StoreId, Store] | None = None,
        settings: PynixdSettings | None = None,
        *,
        inherited: Inherited | None = None,
        **kwargs: Any,
    ) -> None:
        if settings is None:
            # ``PynixdSettings`` describes the daemon CLI, whose default Unix
            # socket lives under /run.  A programmatic Server is commonly an
            # ephemeral SSH or HTTP endpoint, however, and must not require
            # permission to create a system runtime directory unless its
            # caller explicitly requested a Unix socket.
            kwargs.setdefault("unix_path", None)
            settings = PynixdSettings(**kwargs)

        chosen = rule_plugin(settings)
        for name in (*settings.unknown_settings, *(chosen.unknown_settings if chosen is not None else ())):
            log.warning("unknown_setting_skipped", setting=name)

        if stores is None:
            stores = settings.to_stores()
        elif LOCAL_STORE_ID not in stores:
            raise UndecidedStoreError(LOCAL_STORE_ID)

        local_store = stores[LOCAL_STORE_ID]
        _adopt_store_dir(local_store)
        if (bucket := bucket_of_results(local_store)) is not None:
            stores[RESULTS] = bucket.results().to_store(str(RESULTS))
            if bucket.catalog is not None:
                stores[POOL_STORE] = bucket.store().to_store(str(POOL_STORE))

        configured = _configured_substituters(local_store)
        if configured is not None:
            _add_substituter_stores(stores, configured, settings)

        self.ctx = PynixdContext(
            settings=settings,
            _stores=stores,
        )
        self._configured: set[StoreId] = set()
        """The ids that :meth:`add_store` refuses: those of the configured stores, also while one is down and starts again."""
        self._mark_starting(stores)
        cold = [store for store in stores.values() if is_s3_binary_cache(store) and store.gc_cold]
        if len(cold) > 1:
            raise ValueError(f"one gc_cold store at most, and {', '.join(sorted(s.store_id for s in cold))} set it")
        self.ctx.cold_store = next(iter(cold), None)

        self.ctx.scheduler = Scheduler(self.ctx, staging_importer(lambda: GoalEngine(self.ctx, Role.ADMIN)))
        if chosen is not None:
            self.ctx.rule_plugin = chosen.load(Owners.of_this_process(DEFAULT_STORE_DIR))
        sessions = self.ctx.sessions
        self.ctx.session_builders = SessionBuilders(
            settings,
            self.ctx.local_store.nix_bin,
            self._add_session_store,
            self.remove_store,
            lambda: [
                value
                for proxy in sessions.proxies()
                if proxy.client.options is not None
                and (value := proxy.client.options.overrides.get("builders")) is not None
            ],
            self._pending_builders,
            spawn=self._spawn,
            enforce_sandbox=self.ctx.local_store.enforce_sandbox,
        )
        metrics.watch_client_ops(lambda: [p.current_op[1] for p in sessions.proxies() if p.current_op is not None])

        self.ssh_server: asyncssh.SSHAcceptor | None = None
        self.unix_server: UnixServer | None = None
        self.reverse_acceptor: asyncssh.SSHAcceptor | None = None
        self.provisioner: Provisioner | None = None
        self.node_cache: NodeCache | None = None
        """The nodes of the cluster this instance starts build pods in; ``None`` when it starts none."""
        self._instance_db: InstanceDB | None = None
        self.lease: Lease | None = None
        """The lease this instance holds on its store database, when several instances share it (HA)."""
        self._start_wait: anyio.CancelScope | None = None
        self._route: HolderRoute | None = None
        """The holder's EndpointSlices, when the lease names Kubernetes Services (``lease.kubernetes``)."""
        self._waiting_stopped = False
        self.http_server: web.AppRunner | None = None
        self._standby_probes: web.AppRunner | None = None
        self.stall_watchdog = (
            StallWatchdog(
                self.settings.stall_traceback_threshold,
                path=self.settings.stall_traceback_path,
                max_bytes=self.settings.stall_traceback_max_bytes,
                gil_dump=self.settings.stall_traceback_gil_dump,
            )
            if self.settings.stall_traceback_threshold > 0
            else None
        )
        self.loop_lag = LoopLagMonitor(
            window=self.settings.health_loop_lag_window,
            watchdog=self.stall_watchdog,
        )
        self.ctx.loop_lag = self.loop_lag
        self.worker_threads = WorkerThreadMonitor()
        self.worker_thread_use = WorkerThreadUse()
        self.http_bound_port: int | None = None
        self.https_server: web.AppRunner | None = None
        self.https_bound_port: int | None = None
        self._http_cache: PynixdHttpServer | None = None
        self._tracing: Tracing = NO_TRACING
        self._started = False
        self._done_event = anyio.Event()
        self._background = Background("Server")
        self._singleton_loops = Background("Server singletons")
        """The singleton loops' own group: :meth:`close` ends them before the database, which they read; the store hosts
        in :attr:`_background` close after it. nixidae/nixidae#1859."""
        self._server_plugins = Background("Server plugins")
        """The plugins of :attr:`server_plugins`: the outermost group, as one that does not end must hold up nothing."""
        self._root_sets: Mapping[str, RootSet] = {}
        """The GC roots of each plugin that names some, by the plugin's name."""
        self._running: contextlib.AbstractAsyncContextManager[Server] | None = None
        self._store_hosts: dict[StoreId, _StoreHost] = {}
        self._start_again: dict[StoreId, anyio.Event] = {}
        """Set by placement when a build's wait for a failed store ends: :meth:`_restart` tries at once."""
        self._inherited = inherited
        self.handover: HandoverControl | None = None
        self.draining = False
        self._initiators: list[ReverseInitiator] = []
        self.drained = anyio.Event()
        """Set when a drain ends: no session and no build left, or the drain limit passed."""
        self._singletons: list[anyio.CancelScope] = []
        """Loops one process runs for the whole machine. A drain stops them; the successor runs its own."""
        self._passes = 0
        self.cold_uploader: ColdUploader | None = None
        self._cold_tier: ColdTier | None = None
        """The tier whose uploader and watch run, or ended because its store did not start."""
        self._tcp: dict[ListenerName, list[socket.socket]] = {}
        """The TCP listening sockets, by listener, for a hand-over."""
        self._more_acceptors: list[asyncssh.SSHAcceptor] = []
        """SSH acceptors past the first of :attr:`ssh_server` and :attr:`reverse_acceptor`: one per address of the host."""
        """Singleton passes running now: a GC pass, a cold-tier round, a liveness refresh."""

    @staticmethod
    def _ensure_unix_socket_parent(socket_path: Path) -> None:
        Server._check_unix_socket_length(socket_path)
        parent = socket_path.parent
        try:
            parent.mkdir(parents=True, exist_ok=True)
        except OSError as exc:
            raise RuntimeError(f"Cannot create unix socket directory {parent}") from exc
        if not parent.is_dir():
            raise RuntimeError(f"Unix socket parent is not a directory: {parent}")
        if not os.access(parent, os.W_OK):
            raise RuntimeError(f"Unix socket directory is not writable: {parent}")

    @staticmethod
    def _check_unix_socket_length(socket_path: Path) -> None:
        """Refuse a socket path the operating system cannot bind.

        ``sun_path`` is ``char[108]`` on Linux and ``char[104]`` on darwin, and a
        path over the limit fails at ``bind``. The failure arrives late and from
        the wrong place: the directory is made, the server starts, and uvloop
        raises ``OSError: AF_UNIX path too long`` with no path in the message.

        The check is here, beside the directory check, so the error names the
        path and the limit before anything is created.
        """
        limit = _SUN_PATH_LIMIT.get(sys.platform, _SUN_PATH_LIMIT_DEFAULT)
        encoded = len(os.fsencode(socket_path))
        if encoded > limit:
            raise RuntimeError(
                f"Unix socket path is {encoded} bytes, and {sys.platform} allows {limit}: {socket_path}. "
                f"Shorten `unix_path`."
            )

    @property
    def local_store(self) -> LocalStore | ServedLocalStore:
        """The primary local Nix daemon store."""
        return self.ctx.local_store

    @property
    def stores(self) -> Mapping[StoreId, Store]:
        """Read-only view of all connected stores (including local)."""
        return self.ctx.stores

    @property
    def settings(self) -> PynixdSettings:
        """The server's configuration settings."""
        return self.ctx.settings

    @property
    def scheduler(self) -> Scheduler | None:
        """The build scheduler, or ``None`` if scheduling is disabled."""
        return self.ctx.scheduler

    async def add_store(
        self,
        store: Store,
        dynamic: bool = False,
        admit: Callable[[Store], Awaitable[bool]] | None = None,
        limit_s: float | None = None,
    ) -> bool:
        """Start *store*, which no configuration names, and serve from it until :meth:`remove_store` or shutdown.

        The id of a configured store is refused. A reverse builder picks its own id: with the id of a store that was
        down, it ended that store's restarts. nixidae/nixidae#2507.

        With *dynamic*, the scheduler remembers the store's feature matrix
        (:meth:`Scheduler.remember_builder <pynixd.scheduler.Scheduler.remember_builder>`), so a build it supports
        waits for it after it leaves.

        *admit* runs on the started store, before any build can reach it; a
        store it refuses closes. A start that takes longer than *limit_s* seconds fails. Answers whether the
        store was added.
        """
        if store.store_id in self._configured:
            log.warning("store_id_taken", store_id=store.store_id)
            return False
        return await self._start_store(store, dynamic, admit, limit_s)

    async def _start_store(
        self,
        store: Store,
        dynamic: bool = False,
        admit: Callable[[Store], Awaitable[bool]] | None = None,
        limit_s: float | None = None,
    ) -> bool:
        """:meth:`add_store` for any id: the way in of the configured stores."""
        # Wire reconnect callback before start so the loop is ready
        captured_dynamic = dynamic
        client = store.daemon_client

        if client is not None and not client.no_schedule:
            scheduled = client

            async def _on_store_reconnect() -> None:
                if self.scheduler:
                    self.scheduler.on_store_added(scheduled, dynamic=captured_dynamic)

            scheduled._on_reconnect = _on_store_reconnect

        start = _start_of(store)
        attempted_at = start.since
        self.ctx.starting[store.store_id] = start
        limit = anyio.CancelScope(deadline=math.inf if limit_s is None else anyio.current_time() + limit_s)
        try:
            with limit:
                host = await self._background.start(self._host_store, store, dynamic, admit, False)
            if limit.cancelled_caught:
                raise _StartTookTooLong
        except Exception as exc:
            # The traceback once: a store that keeps failing logs each attempt, and the cause rarely changes.
            again = store.store_id in self.ctx.failed_starts
            # The limit's own scope, not any TimeoutError: asyncssh's connect limit raises one too, and names its cause.
            timed_out = isinstance(exc, _StartTookTooLong)
            error = f"its start took longer than {limit_s:g} s" if timed_out else error_text(exc)
            log.warning(
                "store_start_failed", store_id=store.store_id, error=error, exc_info=not again and not timed_out
            )
            # A configured store sits in `_stores` from construction. Left there, placement priced it and sent it
            # builds, which failed on its unopened task group and hid this error (nixidae/nixidae#1572).
            if self.ctx._stores.get(store.store_id) is store:
                del self.ctx._stores[store.store_id]
                if self.ctx.scheduler is not None:
                    self.ctx.scheduler.forget_store(store.store_id)
            self.ctx.failed_starts[store.store_id] = StartFailure(
                store,
                error,
                unreachable=failed_to_connect(exc),
                # A drain stops the restart loops: no build waits for an attempt after its deadline.
                attempted_at=math.inf if self.draining else attempted_at,
                again=self._start_again.setdefault(store.store_id, anyio.Event()).set,
            )
            if self.ctx.scheduler is not None:
                self.ctx.scheduler.substitution_queue.note_failed_start(store)
            return False
        finally:
            if self.ctx.starting.get(store.store_id) is start:
                del self.ctx.starting[store.store_id]
            self.ctx.start_ended()
        return host is not None

    async def _host_store(
        self,
        store: Store,
        dynamic: bool,
        admit: Callable[[Store], Awaitable[bool]] | None,
        local: bool,
        *,
        task_status: TaskStatus[_StoreHost | None],
    ) -> None:
        """Hold *store* open in the server's background task group.

        A store loop that raises closes that store alone, and the daemon
        serves on. The *local* store is the exception: without it pynixd
        serves nothing. It is never registered, because its :attr:`store_id` need
        not be the key it already has.
        """
        host = _StoreHost()
        started = False
        try:
            with host.scope:
                async with store:
                    if admit is not None and not await admit(store):
                        started = True
                        task_status.started(None)
                        return
                    # After `admit`, with no await before `_register_store`: a store added at run time,
                    # such as a reverse builder's, never takes the id of a store that serves already.
                    held = self.ctx._stores.get(store.store_id)
                    taken = store.store_id == LOCAL_STORE_ID or (held is not None and held is not store)
                    if not local and taken:
                        log.warning("store_id_taken", store_id=store.store_id)
                        started = True
                        task_status.started(None)
                        return
                    if not local:
                        self._register_store(store, dynamic)
                        self._store_hosts[store.store_id] = host
                    started = True
                    task_status.started(host)
                    await anyio.sleep_forever()
        except Exception:
            if not started or local:
                raise
            log.exception("store_background_failed", store_id=store.store_id)
            with anyio.CancelScope(shield=True):
                await self._forget_store(store.store_id, drain_timeout=0)
        finally:
            if self._store_hosts.get(store.store_id) is host:
                del self._store_hosts[store.store_id]
            host.done.set()

    def _mark_starting(self, stores: Mapping[StoreId, Store]) -> None:
        """Count each of *stores*, which are configured, but the local one as starting until it is hosted."""
        self._configured |= stores.keys()
        for store_id, store in stores.items():
            if store_id != LOCAL_STORE_ID:
                self.ctx.starting[store_id] = _start_of(store)

    def _register_store(self, store: Store, dynamic: bool) -> None:
        # Server is the primary owner and mutator of the stores collection
        self.ctx._stores[store.store_id] = store
        if is_s3_binary_cache(store) and store.gc_cold:
            self.ctx.cold_store = store
        self.ctx.failed_starts.pop(store.store_id, None)
        # Before the pass `on_store_added` asks for: a pass that ran first would find the store still starting.
        if (start := self.ctx.starting.get(store.store_id)) is not None and start.store is store:
            del self.ctx.starting[store.store_id]
            self.ctx.start_ended()

        client = store.daemon_client
        if self.scheduler and client is not None and not client.no_schedule:
            self.scheduler.on_store_added(client, dynamic=dynamic)

    async def _forget_store(self, store_id: StoreId, drain_timeout: float) -> Store | None:
        if self.scheduler:
            # First, drain the store in the scheduler to cancel/requeue jobs
            await self.scheduler.drain_store(store_id, drain_timeout=drain_timeout)
        if self.ctx.builder_spans is not None:
            await self.ctx.builder_spans.last(store_id)

        store = self.ctx._stores.pop(store_id, None)
        self._configured.discard(store_id)
        if store is not None and self.scheduler:
            self.scheduler.forget_store(store_id)
        return store

    async def remove_store(self, store_id: StoreId, drain_timeout: float = 300.0, *, missing_ok: bool = False) -> None:
        """Remove a remote store, cleaning DB records and closing connections.

        A store already gone is a warning, unless *missing_ok*: a caller that races another remover.

        NOTE: Used by external projects — do not remove.
        """
        if store_id == LOCAL_STORE_ID:
            raise RuntimeError("Cannot remove local store")
        if await self._forget_store(store_id, drain_timeout) is None and not missing_ok:
            log.warning("remove_store_not_found", store_id=store_id)
        host = self._store_hosts.pop(store_id, None)
        if host is not None:
            host.scope.cancel()
            await host.done.wait()

    async def _add_session_store(self, store: Store) -> bool:
        return await self.add_store(store, limit_s=await start_limit(store))

    async def _pending_builders(self) -> list[frozenset[StoreId] | None]:
        scheduler = self.ctx.scheduler
        if scheduler is None:
            return []
        needed: list[frozenset[StoreId] | None] = []
        for build in await scheduler.queue.get_pending():
            # The builders of a request that does not decide now count when another one leaves. And the client whose
            # builder runs the build may have left it to others.
            needed += [reach.builders for reach in build.wishes.values()]
            if build.assigned_store_id is not None:
                needed.append(frozenset({build.assigned_store_id}))
        return needed

    async def _arm_build_pods(self, host_key: str) -> None:
        """Give each build pod store what it reaches only once the server runs (nixidae/nixidae#1560, spike)."""
        kubernetes = self.settings.provisioning.kubernetes
        if kubernetes is None:
            return
        from .provisioning.kubernetes import KubernetesProvider, OwnerPod  # noqa: PLC0415 -- kr8s, for build pods only

        settings = self.settings
        owner_pod = None
        if settings.pod_name is not None and settings.pod_uid is not None:
            owner_pod = OwnerPod(name=settings.pod_name, uid=settings.pod_uid)
        local = self.ctx.stores[LOCAL_STORE_ID]
        queue = self.ctx.scheduler.substitution_queue if self.ctx.scheduler is not None else None

        async def held(paths: set[StorePath]) -> set[StorePath]:
            # Before the question, so no collection takes one between the answer and the hold.
            await local.hold({str(path) for path in paths}, _BUILD_POD_TEMPLATES)
            # Not `local.execute` with `substitute=1`: an engine store ignores the flag, so nothing would substitute.
            return await valid_substituting(GoalEngine(self.ctx, Role.ADMIN), local, queue, paths)

        stores = [store for store in self.ctx.stores.values() if is_build_pod_store(store)]
        if not stores:
            return
        # One for every store: one watch of the nodes and one of the build pods (nixidae/nixidae#1827).
        provider = KubernetesProvider(kubernetes)
        self.node_cache = provider.node_cache
        if self.ctx.scheduler is not None:
            # In any state of the scheduler: a change during a pass that read the nodes before it needs one more.
            provider.node_cache.on_change = self.ctx.scheduler.trigger
            self.ctx.scheduler.coming.reserved = provider.node_cache.reserved
            if kubernetes.node_builds_annotation is not None:
                self._note_node_builds(provider, kubernetes.node_builds_annotation, self.ctx.scheduler)
        self._spawn(provider.watch_cluster)
        for store in stores:
            await store.arm(self.ctx.grants, host_key, provider, held, owner_pod)
            # A successor of a hand-over sweeps nothing: the old process still drains its builds.
            if self._inherited is None:
                self._spawn(store.sweep)

    def _note_node_builds(self, provider: KubernetesProvider, annotation: str, scheduler: Scheduler) -> None:
        """Say on each node that takes no builds how many still run there. Each change of a node, and each end of a
        build, runs a pass of the scheduler."""
        from .provisioning.node_builds import NodeBuilds, wanted  # noqa: PLC0415 -- for a cluster only

        noted = NodeBuilds(provider, annotation)
        scheduler.pass_listeners.append(noted.wake)
        self._spawn_singleton(
            noted.run, lambda: wanted(provider.node_cache, scheduler.stores.values(), scheduler.workers_on())
        )

    def _provisioner(self, controller_key: str) -> Provisioner | None:
        """The provisioner ``provisioning.pools`` asks for, or None for no pools."""
        settings = self.ctx.settings.provisioning
        if not settings.pools:
            return None
        if self.ctx.instance_state is None or self.ctx.scheduler is None:
            raise RuntimeError("provisioning pools need the store database and the scheduler: the rows outlive pynixd")
        # Imported here: each provider loads its client library (botocore, aiohttp, kr8s), and most daemons run none.
        from .provisioning.provisioner import Provisioner  # noqa: PLC0415

        providers: list[Provider] = []
        for name in sorted(settings.providers):
            match name:
                case "vivarium":
                    from .provisioning.vivarium import VivariumProvider  # noqa: PLC0415

                    providers.append(VivariumProvider(str(settings.vivarium_socket)))
                case "ec2" if settings.ec2 is not None:
                    from .provisioning.ec2 import Ec2Provider  # noqa: PLC0415

                    providers.append(Ec2Provider(settings.ec2))
                case "gha" if settings.gha is not None:
                    from .provisioning.gha import GhaProvider  # noqa: PLC0415

                    providers.append(GhaProvider(settings.gha))
                case "nomac" if settings.nomac is not None:
                    from .provisioning.nomac import NomacProvider  # noqa: PLC0415

                    providers.append(NomacProvider(settings.nomac))
                case "kubernetes" if settings.kubernetes is not None:
                    from .provisioning.kubernetes import KubernetesProvider  # noqa: PLC0415

                    providers.append(KubernetesProvider(settings.kubernetes))
                case other:
                    raise RuntimeError(f"provider {other!r} has no settings")
        return Provisioner(
            settings,
            providers,
            self.ctx.instance_state.provisioned,
            self.ctx.scheduler,
            self.remove_store,
            controller_key,
            enforce_sandbox=self.ctx.local_store.enforce_sandbox,
        )

    def _spawn(self, fn: Callable[..., Awaitable[object]], *args: object) -> None:
        """Run *fn* for the daemon's lifetime, in the server's background task group.

        A loop that raises takes the server down with it: the error leaves
        ``async with Server(...)``, and systemd restarts the daemon.
        """
        self._background.spawn(fn, *args)

    def _spawn_singleton(self, fn: Callable[..., Awaitable[object]], *args: object) -> None:
        """:meth:`_spawn`, for a loop that a drain stops: GC, the cold tier, liveness."""
        self._singletons.append(self._singleton_loops.spawn(fn, *args))

    @contextlib.asynccontextmanager
    async def _singleton_pass(self) -> AsyncIterator[None]:
        """One pass of a singleton loop. A drain stops the loops between passes, never inside one.

        A pass cut short leaves what it started: a GC pass its deletes half recorded, an upload its NAR without
        a narinfo. The successor's first pass may overlap the last one here; the daemon serialises collectors,
        and the bucket keys a NAR by its hash. A drain counts a running pass as work, and starts no new one.
        """
        if self.draining:
            self._stop_singletons()
            await anyio.lowlevel.checkpoint()
        self._passes += 1
        try:
            yield
        finally:
            self._passes -= 1
            if self.draining and not self._passes:
                self._stop_singletons()

    def _stop_singletons(self) -> None:
        for scope in self._singletons:
            scope.cancel()

    async def handover_refusal(self, offer: Offer) -> str | None:
        """Why this process cannot overlap with a successor, or ``None``. docs/design/upgrade-handover.md."""
        if self.draining:
            return "it is draining already"
        # A moved socket or local store comes up with units the switch starts after the reload: the successor
        # found no daemon (tests.switch, beside to replace). A restart orders after them.
        unix_path = str(self.settings.unix_path) if self.settings.unix_path else ""
        if offer.unix_path is not None and offer.unix_path != unix_path:
            return f"the daemon socket moves from {unix_path or 'none'} to {offer.unix_path or 'none'}"
        if offer.local_store is not None and offer.local_store != local_store_key(self.settings):
            return "the local store's settings change"
        if self.settings.reverse_initiators:
            return "a reverse initiator would register this builder twice"
        if offer.schema_version != REQUIRED_VERSION:
            return f"the database schema moves from version {REQUIRED_VERSION} to {offer.schema_version}"
        if _has_lease(self.settings):
            # The successor says ready only once it holds the lease, and this process gives the lease up only
            # when it exits, after the drain that the ready starts. A restart releases it at once.
            return "the store database has a lease; restart instead"
        scheduler = self.ctx.scheduler
        if scheduler is not None and (waiting := sum(b.only_rented and b.is_pending for b in scheduler.queue.queue)):
            # The successor names the systems of the stores that are up, not of its pools, and this process starts no
            # machine once it drains.
            return f"{waiting} builds wait for a machine of a pool, and a build does not take its pool to a successor"
        if self.provisioner is not None:
            # The successor's `reconcile` ends every live machine; none passes over yet. With none live, the
            # old process launches none until the hand-over ends.
            self.provisioner.launches_held = True
            live = await self.provisioner.live_count()
            if live:
                self.provisioner.launches_held = False
                return f"{live} provisioned builders are live, and none passes to a successor yet"
        return None

    def adoption_refusal(self, state: SessionState) -> str | None:
        """Why this process cannot serve a client its draining predecessor offers, or ``None``."""
        if self.draining:
            return "it is draining"
        if self.unix_server is None:
            return "it serves no Unix socket"
        if not wire.MINIMUM_PROTOCOL <= state.version <= wire.PROTOCOL_VERSION:
            return f"it does not speak protocol {wire.proto_str(state.version)}"
        known = wire.STANDARD_FEATURES | wire.PYNIXD_FEATURES | {wire.FEATURE_SET_OPTIONS_BY_NAME}
        if unknown := set(state.standard_features) - known:
            return f"it does not know the features {sorted(unknown)}"
        if (
            state.temp_roots is not None
            and Path(state.temp_roots).parent != self.ctx.local_store.layout.state_dir / "temproots"
        ):
            return f"the roots file {state.temp_roots} is not this store's"
        return None

    def serve_adopted(self, state: SessionState, client: socket.socket, roots: int | None) -> None:
        held = (
            None
            if roots is None or state.temp_roots is None
            else self.ctx.local_store.root_writer.adopt(Path(state.temp_roots), roots)
        )
        serve_adopted(self.ctx, self._spawn, state, client, held)

    async def _root_held_paths(self) -> None:
        """Show the successor's collector what the sessions that stay here were told of."""
        for proxy in self.ctx.sessions.proxies():
            try:
                await proxy.root_held_paths()
            except Exception:
                log.exception("client_session_root_failed")

    async def _move_idle_sessions(self) -> None:
        """Give each idle Unix client to the successor, which listens on the control socket this process left."""
        path = self.settings.handover_path
        if path is None or not self.settings.drain_moves_sessions:
            return
        for proxy in self.ctx.sessions.proxies():
            if proxy.move_refusal() is not None:
                continue
            try:
                await proxy.move(path)
            except Exception:
                # After the successor took the client, a failed commit leaves it to nobody: the client sees EOF.
                log.exception("client_session_move_failed")

    def handover_abandoned(self) -> None:
        if self.provisioner is not None:
            self.provisioner.launches_held = False

    def _tcp_sockets(self, name: ListenerName, host: str, port: int) -> list[socket.socket]:
        handed = self._inherited.take(name) if self._inherited is not None else []
        sockets = self._tcp[name] = adopt_tcp(handed, host, port)
        return sockets

    def listener_sockets(self) -> dict[ListenerName, list[socket.socket]]:
        sockets: dict[ListenerName, list[socket.socket]] = dict(self._tcp)
        if self.unix_server is not None:
            sockets[ListenerName.UNIX] = [raw_socket(self.unix_server.listener)]
        if self.handover is not None:
            sockets[ListenerName.HANDOVER] = [raw_socket(self.handover.listener)]
        return sockets

    def unix_owns_path(self) -> bool:
        return self.unix_server is not None and self.unix_server.owns_path

    def shares_path_locks(self) -> bool:
        store = self.local_store
        return (
            isinstance(store, BucketStore)
            and isinstance(content := store.engine.content, BucketContent)
            and content.shares_locks
        )

    async def drain(self) -> None:
        """Stop accepting, stop the singleton loops, and set :attr:`drained` once no session and no build is left.

        The successor holds the same listening sockets, so every path stays.
        """
        if self.draining:
            return
        self.draining = True
        log.info("server_draining", limit=self.settings.drain_limit)
        if self.cold_uploader is not None:
            self.cold_uploader.wake()
        if self.ctx.scheduler is not None:
            self.ctx.scheduler.starts_no_machines = True
            self.ctx.scheduler.trigger()
        if self.unix_server is not None:
            self.unix_server.owns_path = False
            await self.unix_server.aclose()
            self.unix_server = None
        if self.handover is not None:
            await self.handover.aclose(unlink=False)
            self.handover = None
        # `close`, not `wait_closed`: established connections stay, and a reverse builder's carry its builds.
        for acceptor in (self.ssh_server, self.reverse_acceptor, *self._more_acceptors):
            if acceptor is not None:
                acceptor.close()
        self.ssh_server = self.reverse_acceptor = None
        self._more_acceptors.clear()
        # A site's `stop` closes its listener; the runner keeps the transfers until `close`. Each response
        # from now closes its connection, so a keep-alive scraper reconnects to the successor.
        if self._http_cache is not None:
            self._http_cache.draining = True
        for runner in (self.http_server, self.https_server):
            if runner is not None:
                for site in list(runner.sites):
                    await site.stop()
        self._tcp.clear()
        if not self._passes:
            self._stop_singletons()
        self._note_running_builds()
        # The successor takes what the stores still starting would have taken.
        if self.ctx.scheduler is not None and self.ctx.scheduler.stores_opened is not None:
            self.ctx.scheduler.stores_opened.set()
        self._spawn(self._hand_off_to_successor)
        self._spawn(self._tell_stuck_builds)
        self._end_start_waits()
        self._spawn(self._drain_watch)

    def _note_running_builds(self) -> None:
        """Log each build that runs at the drain, with its elapsed and expected seconds; ``build_completed`` names its
        end. The numbers that would decide a cancel and reissue on the successor (docs/design/handover-queue.md)."""
        scheduler = self.ctx.scheduler
        if scheduler is None:
            return
        now = time.monotonic()
        for build in scheduler.queue.building:
            log.info(
                "drain_build_running",
                build_id=build.build_id,
                drv_path=str(build.request.drv_path),
                store_id=build.assigned_store_id,
                elapsed_seconds=None if build.started_at is None else round(now - build.started_at, 3),
                expected_seconds=None if build.expected_duration is None else build.expected_duration / 1000,
            )

    async def _hand_off_to_successor(self) -> None:
        """Give the successor each build it can take, for as long as this process drains (docs/design/handover-queue.md).

        The successor serves the daemon socket now that this process closed its listener. One that does not answer is
        tried again; until then the stores here take the builds, as without a hand-off.
        """
        scheduler, path = self.ctx.scheduler, self.settings.unix_path
        if scheduler is None or path is None:
            return
        delay, longest = HAND_OFF_BACKOFF
        while True:
            store = SuccessorStore(SuccessorStoreSpec(store_id=StoreId("handover-successor"), socket_path=path))
            try:
                async with store:
                    target = await scheduler.hand_off_to(store, self.ctx.local_store)
                    log.info(
                        "drain_hands_off",
                        store_id=target.store_id,
                        feature_matrix={k: sorted(v) for k, v in target.feature_matrix.items()},
                    )
                    while True:
                        await anyio.sleep(HAND_OFF_CHECK)
                        if scheduler.handoff_misses_a_build():
                            await self._ask_the_successor_again(store)
            except Exception:
                log.warning("drain_hand_off_failed", retry_in=delay, exc_info=True)
            finally:
                scheduler.stop_hand_off()
            await anyio.sleep(delay)
            delay = min(delay * 2, longest)

    async def _ask_the_successor_again(self, store: SuccessorStore) -> None:
        """Take the systems the successor names now: a store of it that started late adds one."""
        before = store.feature_matrix
        try:
            await store.answer_handshake()
        except Exception as error:
            # The hand-off stays: builds run on it, and the next look asks again.
            log.warning("drain_successor_silent", error=error_text(error))
            return
        if store.feature_matrix != before and self.ctx.scheduler is not None:
            log.info("drain_successor_names_more", systems=sorted(store.feature_matrix))
            self.ctx.scheduler.trigger()

    async def _tell_stuck_builds(self) -> None:
        """Tell the clients whose builds wait for a scheduler that ends no pass within :data:`HAND_OFF_LIMIT`."""
        scheduler = self.ctx.scheduler
        if scheduler is None:
            return
        while True:
            waiting = sum(b.is_pending for b in scheduler.queue.queue)
            if waiting and not await scheduler.ends_a_pass(HAND_OFF_LIMIT):
                log.error("drain_scheduler_stuck", waiting=waiting, seconds=HAND_OFF_LIMIT)
                try:
                    await scheduler.tell_waiting(
                        "a new pynixd replaced this one, and this one has not passed the build on yet. "
                        "To build with the new one now, stop the command and run it again"
                    )
                except Exception:
                    # A line for a client may write a full disk; an error here would end this process and its builds.
                    log.exception("drain_tell_failed")
            await anyio.sleep(HAND_OFF_CHECK)

    def _end_start_waits(self) -> None:
        """A drain stops the restart loops, so no build waits for an attempt after its deadline."""
        for store_id, failure in self.ctx.failed_starts.items():
            self.ctx.failed_starts[store_id] = dataclasses.replace(failure, attempted_at=math.inf)

    def _holds_work(self) -> bool:
        if len(self.ctx.sessions) or self._passes:
            return True
        for runner in (self.http_server, self.https_server):
            # An idle keep-alive connection counts too, until aiohttp's keep-alive timeout closes it.
            if runner is not None and runner.server is not None and runner.server.connections:
                return True
        scheduler = self.ctx.scheduler
        if scheduler is None:
            return False
        counts = scheduler.queue.counts()
        return counts.pending + counts.building > 0

    async def _release_reverse_builders(self) -> None:
        """Close each reverse builder, so it registers with the successor, once no build here needs it.

        Not by its open connections: between a build's end and the copy of its outputs a builder has none, and a
        release there left the client waiting for ever (tests.upgrade ``remote``). Without a hand-off, a builder goes
        once no build here waits or runs: a queued build could lose the one builder of its system. With one, a builder
        goes once no build runs on it and nothing is held on it, while the target takes every waiting build that may use it.
        """
        scheduler = self.ctx.scheduler
        running: Counter[StoreId] = Counter()
        staying: list[QueuedBuild] = []
        if scheduler is not None:
            if scheduler.handoff is None:
                counts = scheduler.queue.counts()
                if counts.pending or counts.building:
                    return
            staying = self._not_for_the_successor(scheduler)
            running = scheduler.workers_on()
        for store_id, store in list(self.ctx.stores.items()):
            held = scheduler is not None and scheduler.queue.holds.holding(store_id)
            wanted = any(outside_the_session(store, build) is None for build in staying)
            if store.reconnects_on_close and not store.in_flight and not running[store_id] and not held and not wanted:
                log.info("drain_releases_reverse_builder", store_id=store_id)
                await self.remove_store(store_id, drain_timeout=0, missing_ok=True)

    @staticmethod
    def _not_for_the_successor(scheduler: Scheduler) -> list[QueuedBuild]:
        """The waiting builds that the hand-off target does not take: they need the builders of this process."""
        target = scheduler.handoff
        return [
            b
            for b in scheduler.queue.queue
            if b.is_pending and (target is None or not hands_off(target, b, effective_required_features(b.request)))
        ]

    async def _drain_watch(self) -> None:
        started = time.monotonic()
        with anyio.move_on_after(self.settings.drain_limit) as limit:
            # Polled: sessions and builds end in many places, and none of them signals a waiter.
            while self._holds_work():
                await self._root_held_paths()
                await self._move_idle_sessions()
                await self._release_reverse_builders()
                await anyio.sleep(DRAIN_POLL)
        if limit.cancelled_caught:
            log.warning(
                "server_drain_limit", sessions=len(self.ctx.sessions), seconds=round(time.monotonic() - started)
            )
        else:
            log.info("server_drained", seconds=round(time.monotonic() - started, 3))
        self.drained.set()

    async def _open_stores(self, opened: anyio.Event) -> None:
        """Open every store but the local one, at once, and set *opened* when all started or after :data:`STORES_OPEN_LIMIT`.

        A store still starting at the limit goes on in the background and joins the set when it starts.
        """
        started = time.monotonic()
        opening = {store_id: store for store_id, store in self.ctx._stores.items() if store_id != LOCAL_STORE_ID}
        waiting = set(opening)
        all_started = anyio.Event()

        async def open_one(store_id: StoreId, store: Store) -> None:
            try:
                await self._open_configured(store)
            finally:
                waiting.discard(store_id)
                if not waiting:
                    all_started.set()

        try:
            async with anyio.create_task_group() as tg:
                for store_id, store in opening.items():
                    tg.start_soon(open_one, store_id, store)
                with anyio.move_on_after(STORES_OPEN_LIMIT):
                    if waiting:
                        await all_started.wait()
                opened.set()
                seconds = round(time.monotonic() - started, 3)
                if waiting:
                    log.warning("stores_opened_without", stores=sorted(waiting), seconds=seconds)
                else:
                    log.info("stores_opened", stores=len(opening), seconds=seconds)
        finally:
            opened.set()

    async def _open_configured(self, store: Store) -> None:
        """Start a configured *store*; one whose start fails starts again in the background (:meth:`_restart`)."""
        # Not in a draining process: the drain has cancelled the singletons already, so a loop spawned now would run
        # until the process ends. The successor opens its own stores.
        if (
            not await self._start_store(store, limit_s=await start_limit(store))
            and self._failed(store)
            and not self.draining
        ):
            self._spawn_singleton(self._restart, store)

    def _failed(self, store: Store) -> bool:
        """Whether the last start of *store*'s id was *store*'s, and it failed."""
        failure = self.ctx.failed_starts.get(store.store_id)
        return failure is not None and failure.store is store

    async def _restart(self, failed: Store) -> None:
        """Start a fresh store from *failed*'s spec until one starts, with :class:`SSHStore`'s backoff.

        Without it, a configured store whose first start fails, as on a network that is not up yet, stays out
        until pynixd restarts (nixidae/nixidae#1789). A store is not opened twice, so each attempt is a new
        one. The loop ends when another start of the id succeeds, and a drain stops it: the successor opens
        its own stores.
        """
        delay = STORE_START_BACKOFF[0]
        store = failed
        while self._failed(store):
            # Jitter, so stores that failed together do not retry together; not cryptographic.
            with anyio.move_on_after(delay * random.uniform(0.5, 1.0)):  # noqa: S311
                await self._start_again.setdefault(store.store_id, anyio.Event()).wait()
            self._start_again.pop(store.store_id, None)
            delay = min(delay * 2, STORE_START_BACKOFF[1])
            store = store.spec.to_store(str(store.store_id))
            if await self._start_store(store, limit_s=await start_limit(store)):
                log.info("store_start_recovered", store_id=store.store_id)
                self._start_cold_tier()

    async def _sweep_memos(self) -> None:
        """Free memo entries idle past their lifetime: with no request, nothing else would, and memory would stay held."""
        interval = min(PARSED.idle_seconds, self.ctx.settings.drv_hash_memo_idle_seconds)
        while True:
            await anyio.sleep(interval)
            sweep_memos()
            PARSED.sweep()

    async def _prune_path_access(self, db: LocalStoreDB) -> None:
        """Drop the access times of deleted paths. Not after each pass: a client's own collection leaves them too."""
        while True:
            await anyio.sleep(_PATH_ACCESS_PRUNE_S)
            await db.prune_path_access()
            await db.prune_drv_hashes()

    async def _gc_tick(self) -> None:
        """Watch the disk on a short cadence, collect on pressure or schedule.

        Over the high watermark a drive starts at once, and the store's target ends it. A drive that ends
        over the target starts no other until the store changes (:meth:`Collector.store_state`). One that
        :attr:`gc_min_life` kept over it also waits a part of that time, because a plan reads the whole store and
        few paths age out in a minute. The scheduled pass collects below the watermark at :attr:`gc_interval`.
        """
        settings = self.ctx.settings
        log.info(
            "gc_loop_started",
            interval=settings.gc_interval,
            poll=settings.gc_poll_interval,
            watermark=settings.gc_high_watermark,
        )
        target = self.ctx.local_store.gc_target_usage
        if settings.gc_high_watermark is not None and target is not None and target >= settings.gc_high_watermark:
            log.warning(
                "gc_target_over_watermark",
                watermark=settings.gc_high_watermark,
                target=target,
                reason="a drive frees the gap from the watermark down to the target, and there is none: "
                "set gc_target_usage below gc_high_watermark",
            )
        last_full = time.monotonic()
        idle_at: tuple[int, ...] | None = None
        recent_until = 0.0
        said_waits = -math.inf
        # The store opens its database in `start`, after this loop begins, so
        # the first checkpoint retries each poll until it finds the database.
        checkpoint_due = True
        while True:
            # Polled: free space sends no event, and a `statvfs` or a sum over a bucket's catalog costs little. Sleeping first keeps a
            # hand-over successor's first pass off the old process's last.
            await anyio.sleep(settings.gc_poll_interval)
            if checkpoint_due:
                checkpoint_due = not await self._checkpoint_wal()
            # Before the store's state is read: a drive that is refused leaves that state as one that it tried, and a
            # full store does not change, so the next drive would wait for the interval.
            if (waits_for := self.ctx.local_store.gc_waits_for) is not None:
                metrics.GC_TRIGGER_SKIPPED.labels(reason="roots").inc()
                if time.monotonic() - said_waits >= settings.gc_interval:
                    said_waits = time.monotonic()
                    log.warning("gc_waits", waits_for=waits_for)
                continue
            if await self._over_watermark():
                collector = Collector(self.ctx)
                state = await collector.store_state()
                if (idle_at is None or state != idle_at) and not self._waits_for_age(recent_until):
                    async with self._singleton_pass():
                        reached = await self._drive_to_target()
                    # The state after the drive: its own deletes change the count, and a stalled disk (a
                    # snapshot holds the blocks) must not start a drive per poll that deletes and frees nothing.
                    idle_at = None if reached else await collector.store_state()
                    recent_until = time.monotonic() + (self.ctx.local_store.gc_min_life or 0) / _AGE_STEPS
                    continue
                metrics.GC_TRIGGER_SKIPPED.labels(reason="unchanged").inc()
            else:
                idle_at = None
            # A path ages past `gc_max_age` with no event to say so: the interval is the age rule's resolution.
            if time.monotonic() - last_full >= settings.gc_interval:
                last_full = time.monotonic()
                async with self._singleton_pass():
                    await self._gc_pass("scheduled")

    def _waits_for_age(self, until: float) -> bool:
        """Whether the last drive ended because the paths left were used a short time ago, and *until* is not here yet.

        Never on a full disk: there those paths go too.
        """
        activity = self.ctx.gc_activity
        if activity.recent is None or time.monotonic() >= until:
            return False
        usage = activity.usage
        return usage is None or not over_target((usage.used, usage.total), self.ctx.local_store.gc_full_usage)

    def _watch_bucket(self, store: BucketStore) -> None:
        """Start the listing of a bucket with a capacity; say so when a watermark is set and nothing bounds the bucket."""
        settings = self.ctx.settings
        if store.bucket_capacity is not None:
            self._spawn_singleton(self._measure_bucket, store)
        elif settings.gc_high_watermark is not None:
            log.warning(
                "gc_watermark_without_capacity",
                store_id=store.store_id,
                watermark=settings.gc_high_watermark,
                reason="a bucket store needs bucket_capacity: without it only gc_max_age bounds the bucket",
            )

    async def _measure_bucket(self, store: BucketStore) -> None:
        """Count what the bucket holds outside the catalog, now and every :attr:`gc_bucket_list_interval`."""
        while True:
            try:
                strays = await store.meter.measure(store.db)
                if isinstance(store.engine.content, BucketContent):
                    await store.engine.content.retry_unfinished()
            except (BucketFault, DatabaseError):
                log.warning("gc_bucket_listing_failed", store_id=store.store_id, exc_info=True)
            else:
                metrics.GC_BUCKET_STRAY_BYTES.set(strays)
                log.info("gc_bucket_listed", store_id=store.store_id, stray_bytes=strays)
                await self._sweep_build_logs(store)
            # Polled: a bucket tells nobody what another writer, or a crash, left in it.
            await anyio.sleep(self.ctx.settings.gc_bucket_list_interval)

    async def _sweep_build_logs(self, store: BucketStore) -> None:
        """Delete the build logs the last listing named that no path needs, each copied to the cold tier first."""
        logs, store.meter.logs = store.meter.logs, []
        if store.gc_allow_execute and store.bucket is not None:
            await self._stores_opened()
            tier = cold_tier_of(self.ctx)
            # Without a cold store that started, the sweep would delete each log with no copy.
            if tier is not None and not await self._cold_store_started(tier):
                metrics.GC_BUCKET_STRAY_BYTES.set(store.meter.strays)
                return
            sweep = BuildLogSweep(store.bucket, store.db, store.meter, None if tier is None else tier.cold)
            try:
                logs = await sweep.run(logs)
            except DatabaseError:
                log.warning("gc_build_logs_unread", store_id=store.store_id, exc_info=True)
        metrics.GC_BUCKET_LOG_BYTES.set(sum(footprint(found.size) for found in logs))
        metrics.GC_BUCKET_STRAY_BYTES.set(store.meter.strays)

    async def _stores_opened(self) -> None:
        """Wait for the stores that open in the background: the bucket among them."""
        if self.ctx.scheduler is not None and self.ctx.scheduler.stores_opened is not None:
            await self.ctx.scheduler.stores_opened.wait()

    def _start_cold_tier(self) -> None:
        """Run the uploader and the watch for lost paths of the cold store, when it is another object than before.

        A store whose start failed comes back as a new one (:meth:`_restart`). What runs for a cold store that failed has
        ended. What runs for one that serves gets the stable stores of now.
        """
        settings = self.ctx.settings
        # Not in a draining process: a loop spawned after the drain cancelled the others would run until the process ends.
        if self.draining or self.ctx.db is None or not settings.gc_enabled:
            return
        tier = cold_tier_of(self.ctx)
        if tier is None:
            return
        if self._cold_tier is not None and self._cold_tier.cold is tier.cold:
            self._cold_tier.stable = tier.stable
            return
        self._cold_tier = tier
        if settings.gc_cold_workers:
            self.cold_uploader = _optional.cold_tier.ColdUploader(
                tier, workers=settings.gc_cold_workers, poll=settings.gc_poll_interval
            )
        self._spawn_singleton(self._run_cold_tier, _optional.cold_tier.LossWatch(tier, self.cold_uploader))

    async def _run_cold_tier(self, watch: LossWatch) -> None:
        """Run *watch* and its uploader. A drain cancels them anywhere: a cut NAR has no narinfo, so no client sees it."""
        uploader = watch.uploader
        await self._stores_opened()
        if not await self._cold_store_started(watch.tier):
            if uploader is not None:
                uploader.stop()
            return
        async with anyio.create_task_group() as tg:
            tg.start_soon(watch.run)
            if uploader is not None:
                tg.start_soon(uploader.run)

    async def _cold_store_started(self, tier: ColdTier) -> bool:
        """Wait for the cold store's start to end; whether it serves. The open limit can pass while it starts, and its
        bucket refuses every call until it has started (nixidae/nixidae#2377)."""
        await self.ctx.until_started(tier.cold)
        if self.ctx.stores.get(tier.cold.store_id) is tier.cold:
            return True
        log.warning("gc_cold_tier_not_started", store_id=tier.cold.store_id)
        return False

    async def _drive_to_target(self) -> bool:
        """Collect until the store's target, waiting on the cold tier between runs; whether it reached the target.

        A run passes until the disk reaches the target or a pass frees nothing on disk
        (:meth:`Collector.run`), so the drive starts another only once the world changed: the cold tier
        covered what the next run would delete (:meth:`_wait_for_cover`). Without a tier the drive ends.
        At most :attr:`gc_drive_max_runs` runs. nixidae/nixidae#1600. A drain ends the drive after the run in
        progress, and its wait: the successor drives too.
        """
        cap = self.ctx.settings.gc_drive_max_runs
        if not await self._over_gc_target():
            return True
        for _ in range(cap):
            await self._gc_pass("watermark")
            if not await self._over_gc_target():
                return True
            if self.draining or self.cold_uploader is None or not await self._wait_for_cover(self.cold_uploader):
                return False
        log.info("gc_drive_capped", cap=cap)
        return False

    async def _wait_for_cover(self, uploader: ColdUploader) -> bool:
        """Put the uncovered paths the next pass would delete first in the upload queue, and wait for half.

        Each pass plans the whole store, so the drive waits for half the window rather than pass after each
        path. Answers whether the next pass has covered paths to take: ``False`` when the window is empty or
        the tier stopped, and when nothing of the window went up. A path the bucket keeps refusing is not waited
        for: the drive would hold back every pass, the scheduled one too. A window the uploader covered after the last pass planned answers ``True`` at once:
        no later upload changes the store's state, so no later drive would take it. nixidae/nixidae#1680.
        """
        settings = self.ctx.settings
        local = self.ctx.local_store
        usage = await store_usage(local)
        if usage is None or usage[1] <= 0:
            return False
        used, total = usage
        watermark = settings.gc_high_watermark
        target = local.gc_target_usage
        ahead = settings.gc_cold_ahead
        if ahead is None:
            ahead = watermark - target if watermark is not None and target is not None else 0.05
        try:
            # At least what the next pass must free to reach the target.
            budget = max(int(total * ahead), used - int(total * (target or 0.0)))
            window = await Collector(self.ctx).cold_window(uploader.tier, budget)
            pending = await uploader.urge(window.uncovered)
        except Exception:
            # The window reads `/proc`, the roots and the store: raised here, an error of any would end the daemon.
            log.warning("gc_cold_window_failed", exc_info=True)
            return False
        goal = len(pending) - len(pending) // 2
        log.info("gc_waits_for_cover", window=len(window.uncovered), covered=window.covered, pending=len(pending))
        while uploader.queue.seen_covered(pending) < goal and uploader.queue.awaited(pending):
            if uploader.stopped or self.draining:
                break
            await uploader.progress()
        covered = window.covered or uploader.queue.seen_covered(pending)
        return bool(covered) and not uploader.stopped and not self.draining

    async def _over_gc_target(self) -> bool:
        """Continue an active drive until the local store reaches its target."""
        local = self.ctx.local_store
        target = local.gc_target_usage
        if target is None:
            return await self._over_watermark()
        usage = await store_usage(local)
        if usage is None:
            return False
        used, total = usage
        return total > 0 and used / total > target

    async def _over_watermark(self) -> bool:
        """Whether what holds the store's paths, its file system or its bucket, is over the high watermark."""
        watermark = self.ctx.settings.gc_high_watermark
        if watermark is None:
            return False
        try:
            usage = await store_usage(self.ctx.local_store)
        except Exception:
            log.warning("gc_watch_usage_failed", exc_info=True)
            return False
        if usage is None or usage[1] <= 0:
            return False
        self.ctx.gc_activity.measured(usage)
        metrics.GC_STORE_USED_BYTES.set(usage[0])
        metrics.GC_STORE_CAPACITY_BYTES.set(usage[1])
        return usage[0] / usage[1] > watermark

    async def _checkpoint_wal(self) -> bool:
        """Shrink the store database's WAL, which Nix never does. Whether a checkpoint ran."""
        db = self.ctx.local_store.db
        if db is None:
            return False
        return await db.checkpoint_wal()

    async def _gc_pass(self, reason: str) -> PynixdCollectGarbageResponse | None:
        """One EXECUTE pass, with the metrics the loop always reports.

        Answers what the pass deleted, or ``None`` when it deleted nothing:
        refused, errored, or planned nothing. The drive uses the answer to
        stop when passes stop freeing.
        """
        started = time.monotonic()
        try:
            resp = await Collector(self.ctx).run(PynixdGCAction.EXECUTE)
            # A pass that deleted wrote its removals through the WAL.
            await self._checkpoint_wal()
        except anyio.get_cancelled_exc_class():
            raise
        except GCNotPermittedError:
            # Not a failure: the loop is on and the permit is off, as the operator left it. Info, not error, and no
            # cycle metric either way.
            log.info("gc_execute_not_permitted", reason=reason)
            return None
        except Exception:
            metrics.GC_CYCLES.labels(result="error").inc()
            log.exception("gc_pass_failed", reason=reason)
            return None
        else:
            metrics.GC_CYCLES.labels(result="ok").inc()
            metrics.GC_PATHS_DELETED.inc(len(resp.store_paths))
            metrics.GC_BYTES_FREED.inc(resp.bytes)
            # A wall clock, because this is compared against `time()` in an
            # alert. `time.monotonic` below measures a duration, which is
            # the other question.
            metrics.GC_LAST_SUCCESS.set(time.time())
            log.info("gc_loop_pass", reason=reason, deleted=len(resp.store_paths), bytes=resp.bytes)
            return resp
        finally:
            metrics.GC_CYCLE_DURATION.observe(time.monotonic() - started)

    async def _warn_silent_upstreams(self) -> None:
        """Log each upstream operation once when its store goes quiet too long.

        Nothing is cut off: a GC or a build may be silent for an hour and be
        right. The warning and ``pynixd state --section upstream`` are how a
        stalled one gets seen (#93).
        """
        warned: set[tuple[str, str]] = set()
        while True:
            await anyio.sleep(SILENT_UPSTREAM_CHECK)
            live: set[tuple[str, str]] = set()
            for row in upstream_in_flight(self.ctx):
                key = (row.conn, row.op)
                if row.silent_s < SILENT_UPSTREAM_WARN:
                    continue
                live.add(key)
                if key not in warned:
                    log.warning("upstream_silent", **row.model_dump())
            warned = live

    async def _liveness_tick(self, watch: LivenessWatch, interval: float, dirty: DirtyFlag) -> None:
        """Refresh Python liveness after root changes and at each interval, and soon after one the database locked out.

        A start's recovery or a large import holds the write lock for longer than the refresh waits for it. Nothing
        is lost: the next refresh reads the same roots, and a pass refreshes for itself before it plans.
        """
        log.info("gc_liveness_watch_started", interval=interval)
        busy = 0
        while True:
            with anyio.move_on_after(min(interval, LIVENESS_RETRY) if busy else interval):
                await dirty.wait()
            dirty.clear()
            try:
                async with self._singleton_pass():
                    await watch.refresh()
            except anyio.get_cancelled_exc_class():
                raise
            except DatabaseBusy as exc:
                busy += 1
                say = log.error if busy >= LIVENESS_BUSY_LIMIT else log.info
                say("gc_liveness_check_locked", attempts=busy, error=str(exc))
            except Exception:
                busy = 0
                log.exception("gc_liveness_check_failed")
            else:
                busy = 0

    @property
    def host(self) -> str:
        """SSH bind host for remote connections."""
        return self.settings.ssh_host

    @property
    def port(self) -> int:
        """Bound SSH port, or the configured port if the server is not yet listening."""
        if self.ssh_server and self.ssh_server.sockets:
            port: int = self.ssh_server.sockets[0].getsockname()[1]
            return port
        return self.settings.ssh_port or 0

    @property
    def username(self) -> str:
        """Current OS user for ssh-ng URI generation."""
        return os.environ.get("USER", "root")

    def uri(self) -> str:
        """ssh-ng:// URI for --store."""
        return f"ssh-ng://{self.username}@{self.host}:{self.port}"

    def health(self) -> HealthReport:
        """Is the loop running, and is every configured interface serving?

        Both halves are invisible from outside. A TCP probe on the data port
        passes against a wedged process, because the kernel completes
        ``connect()`` from the listen backlog with no help from this code, and it
        says nothing at all about the other interfaces.

        An interface that was never configured is not reported. Only one that
        was asked for and is not there counts as a fault.
        """
        s = self.settings
        checks: dict[str, str] = {}

        def listener(name: str, configured: bool, obj: object | None) -> None:
            if not configured:
                return
            checks[name] = "serving" if obj is not None else "configured but not serving"

        listener("ssh", s.ssh_port is not None, self.ssh_server)
        listener("reverse_acceptor", s.reverse_acceptor.enabled, self.reverse_acceptor)
        listener("unix", bool(s.unix_path), self.unix_server)
        listener("http", s.http_port is not None, self.http_server)
        listener("https", s.https_port is not None, self.https_server)

        limit = s.health_loop_lag_max
        lag = self.loop_lag.window_max
        lag_ok = lag < limit
        checks["event_loop"] = f"lag {lag:.3f}s" if lag_ok else f"stalled, lag {lag:.3f}s over {limit}s"

        wait_limit = s.health_worker_wait_max
        waited = self.worker_threads.waiting
        threads_ok = waited < wait_limit
        checks["worker_threads"] = "free" if threads_ok else f"stuck, none free for {waited:.0f}s over {wait_limit}s"

        ok = (
            lag_ok
            and threads_ok
            and all(
                state == "serving" for name, state in checks.items() if name not in {"event_loop", "worker_threads"}
            )
        )
        return HealthReport(ok=ok, checks=checks)

    def readiness(self) -> HealthReport:
        """``/readyz``: healthy, and the holder of the lease when one is configured. A standby is never ready."""
        report = self.health()
        if self.lease is None:
            return report
        held = self.lease.epoch is not None
        checks = {**report.checks, "lease": f"held, epoch {self.lease.epoch}" if held else "not held"}
        return HealthReport(ok=report.ok and held, checks=checks)

    async def _take_lease(self, local_store: EngineStore) -> None:
        """Wait for the lease before the store opens, when one is configured: a standby migrates and serves nothing.

        Meanwhile the HTTP port answers ``/healthz`` and, with 503, ``/readyz``, so Kubernetes keeps the pod and
        sends it no client. Those probes stay up through the store open, until the HTTP server binds the port: a
        liveness probe that finds the port closed restarts a pod that migrates. docs/design/upgrade-handover.md,
        "The lease".
        """
        postgres = local_store.postgres
        lease = None if postgres is None else store_package.open_lease(postgres)
        if lease is None:
            return
        route_spec = None if postgres is None or postgres.lease is None else postgres.lease.kubernetes
        route = (
            None
            if route_spec is None
            else _optional.holder_route.HolderRoute(route_spec, lease, _optional.holder_route.Pod.of(self.settings))
        )
        await self._serve_standby_probes(
            lambda: f"lease: {'standby, waiting' if self.lease is None else 'held, opening the store'}"
        )
        with self._waits():
            await lease.take()
        if lease.taken is None:
            raise StandbyStopped
        self.lease = local_store.lease = lease
        # Before the store opens: a migration or a `recover` can outlast `ttl`. A lost lease raises here, and the
        # error ends the daemon: `pynixd daemon` exits 75.
        self._spawn(lease.keep)
        self._route = route

    def _waits(self) -> anyio.CancelScope:
        """The scope of a wait of the start that :meth:`stop_waiting` ends."""
        self._start_wait = anyio.CancelScope()
        if self._waiting_stopped:
            self._start_wait.cancel()
        return self._start_wait

    async def _wait_for_schema(self, local_store: EngineStore) -> None:
        """Wait until another pynixd made the store database's schema current, where this one must not.

        Before the store opens, so nothing of it is held meanwhile. The probes answer as for a standby, so Kubernetes
        keeps the pod for as long as this takes, and ``/readyz`` says what it waits for.
        """
        if local_store.migrates:
            return
        db_path = local_store.layout.db_path

        async def waits_for() -> str | None:
            if not await anyio.Path(db_path).exists():
                return f"there is no {db_path}"
            schema = await unmigrated_schema(db_path)
            return schema.reason if schema.older else None

        with self._waits() as wait:
            reason = await waits_for()
            if reason is not None:
                log.warning("waiting_for_schema", needs=REQUIRED_VERSION, reason=reason)
                await self._serve_standby_probes(lambda: f"schema: waits for another pynixd: {reason}")
            while reason is not None:
                # A poll: SQLite tells no other process about a commit.
                await anyio.sleep(_SCHEMA_POLL_SECONDS)
                reason = await waits_for()
        if wait.cancelled_caught:
            raise StandbyStopped

    async def _serve_standby_probes(self, state: Callable[[], str]) -> None:
        s = self.settings
        if s.http_port is not None:
            # :meth:`close` cleans them up when the start fails.
            self._standby_probes = await _optional.http_server.serve_standby_probes(s.http_host, s.http_port, state)

    async def _stop_standby_probes(self) -> None:
        if self._standby_probes is not None:
            probes, self._standby_probes = self._standby_probes, None
            await probes.cleanup()

    def stop_waiting(self) -> None:
        """End the wait for the lease or for a schema step, now or when it starts. Nothing else: a start that waits
        for neither goes on."""
        self._waiting_stopped = True
        if self._start_wait is not None:
            self._start_wait.cancel()

    async def __aenter__(self) -> Server:
        running = self._run()
        server = await running.__aenter__()
        self._running = running
        return server

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> bool | None:
        running, self._running = self._running, None
        if running is None:
            raise RuntimeError("Server.__aexit__ without __aenter__")
        return await running.__aexit__(exc_type, exc_val, exc_tb)

    @contextlib.asynccontextmanager
    async def _run(self) -> AsyncIterator[Server]:
        """The server's lifetime: its background loops live in this task group."""
        async with self._server_plugins.running(), self._background.running(), self._singleton_loops.running():
            try:
                await self.start()
                yield self
            finally:
                # Shielded: a loop that failed has cancelled this scope, and
                # the clients still get their shutdown error.
                with anyio.CancelScope(shield=True):
                    await self.close()

    async def start(self) -> None:
        """Start the server listeners and background tasks."""
        try:
            if self._started:
                raise RuntimeError("Server already started")
            self._started = True
            await self._start_inner()
        except BaseException:
            # A start that raises leaves started state behind: stores hold
            # pool connections and database handles, and their threads keep
            # the interpreter alive after the traceback. Tear down before
            # the error leaves, or the process never exits. Issue #61.
            with contextlib.suppress(Exception):
                await self.close()
            raise

    def _hand_on_built_outputs(self, build: QueuedBuild, response: BuildDerivationResponse) -> None:
        """Give the outputs of a build that succeeded to each store that keeps them: the GitHub Actions cache. Not those
        that pynixd does not answer for."""
        if not (paths := vouched_outputs(build, response)):
            return
        for store in self.ctx.stores.values():
            store.take_built_outputs(self.ctx.local_store, paths)

    async def _start_inner(self) -> None:
        """Open stores, start tasks, and bind every listener."""
        local_store = self.ctx.local_store
        s = self.settings
        # From the settings, before anything can collect: a plugin that does not load cannot say that it has roots.
        self._root_sets = make_root_sets(
            [(name, spec.gc_roots) for name, spec in named(s.server_plugins) if spec.gc_roots is not None],
            local_store,
            # The links belong to the process that took over.
            writes_links=lambda: not self.draining,
        )
        if self.ctx.rule_plugin is not None:
            # First: a start that fails for a file has touched nothing.
            try:
                self.ctx.host_rules = await read_host_rules(
                    s.rules.files, self.ctx.rule_plugin, Owners.of_this_process(DEFAULT_STORE_DIR)
                )
            except HostRuleError as error:
                log.error("host_rules_refused", error=str(error))
                raise
            if self.ctx.host_rules:
                log.info("host_rules_read", files=[rule.source for rule in self.ctx.host_rules])

        # Bind before the store work, as nix-daemon does; accept after it. A
        # client that connects early waits in the backlog. Nix's functional
        # suite waits 6 s for the socket (`common/functions.sh:82`), and the
        # store work took 0.3-0.4 s of a 1.5 s start in its guest (#1302).
        inherited = self._inherited
        if s.unix_path:
            self._ensure_unix_socket_parent(s.unix_path)
            self.unix_server = await bind_unix_server(
                s.unix_path,
                inherited.take(ListenerName.UNIX) if inherited else [],
                inherited_owns_path=inherited is not None and inherited.unix_owns_path,
            )
        if s.handover_path:
            self._ensure_unix_socket_parent(s.handover_path)
            self.handover = await HandoverControl.bind(
                s.handover_path, inherited.take(ListenerName.HANDOVER) if inherited else []
            )

        if s.warm_start:
            await anyio.to_thread.run_sync(preload, optional_modules(s, self.ctx.stores.values()))
        else:
            wire.compile_on_use()
        if s.tracing.endpoint is not None:
            self._tracing = await anyio.to_thread.run_sync(lambda: _optional.tracing_otel.OtelTracing.start(s.tracing))
            if s.tracing.builders:
                headers = await anyio.to_thread.run_sync(_optional.tracing_otel.headers, s.tracing)
                self.ctx.builder_spans = _optional.builder_spans.BuilderSpans(s.tracing, headers)
                self._spawn(self.ctx.builder_spans.run)
        elif keeps_spans(s):
            self.ctx.kept_spans = await anyio.to_thread.run_sync(lambda: _optional.kept_spans.SpanStore(s.tracing))
            self._tracing = self.ctx.kept_spans.tracing
        self.ctx.tracing = self._tracing
        if self.ctx.scheduler:
            self.ctx.scheduler.queue.tracing = self._tracing
        if s.placement_trace.enabled and self._tracing is NO_TRACING:
            log.warning("placement_trace_needs_tracing", fix="set tracing.endpoint to a collector")
        time_the_worker_threads()
        observe_parts(PartsObserver(self._tracing, s.tracing.slow_op_seconds))
        developer.trace(s.developer.subsystems)
        if self.ctx.scheduler and Subsystem.BUILDS in s.developer.subsystems:
            self.ctx.scheduler.queue.tracing = LoggedTracing(self._tracing)

        if (sandbox := local_store.sandbox_builder) is not None:
            # Before the start: its probe advertises a recursive feature only with the server.
            sandbox.recursive = RecursiveNix(self.ctx)
            if (bucket := bucket_of_results(local_store)) is not None and bucket.publish_from is not None:
                sandbox.large_results = LargeResults(self.ctx, bucket.publish_from, bucket.inputs_from)
                rounds = None
                if bucket.catalog is not None:
                    # A thread, as for the leases: psycopg takes 0.14 s to load.
                    module = await anyio.to_thread.run_sync(lambda: _optional.pool_store_writer)
                    rounds = module.PoolStoreWriter(self.ctx, sandbox.target, bucket, bucket.catalog)
                self.ctx.housekeeping = sandbox.housekeeping = Housekeeping(
                    sandbox.large_results, sandbox.target.engine.temp_roots, rounds
                )
            for registration in s.reverse_initiators:
                sandbox.register_labels(registration.offered_features)
        if dials := [one for one in s.reverse_initiators if one.enabled]:
            url = next((one.end_notice_url for one in dials if one.end_notice_url is not None), None)
            self.ctx.end_notice = EndNotice(url)
            if self.ctx.housekeeping is not None:
                self.ctx.end_notice.listeners.append(self.ctx.housekeeping.machine_ends)
        if isinstance(local_store, EngineStore):
            if local_store.postgres is not None:
                # psycopg takes 0.14 s to load, which the event loop would wait for.
                await anyio.to_thread.run_sync(store_package.load, "open_postgres_db")
            await self._take_lease(local_store)
            await self._wait_for_schema(local_store)
        await self._background.start(self._host_store, local_store, False, None, True)

        self.ctx.trust = await local_store.trust_policy()
        set_experimental_features(self.ctx.trust.experimental_features)
        configure_transfer(self.ctx.trust.transfer)
        self.ctx.daemon_header = await local_store.daemon_header()
        log.info(
            "trust_policy",
            trusted_users=self.ctx.trust.trusted_users,
            allowed_users=self.ctx.trust.allowed_users,
            build_users_group=self.ctx.trust.build_users_group,
        )
        # Without a `nix_config`, the substituters are the ones the daemon
        # reads from its nix.conf. Nix's default here would put
        # cache.nixos.org in place of the caches the node is configured for.
        if _configured_substituters(local_store) is None:
            added = _add_substituter_stores(self.ctx._stores, self.ctx.trust.substituters, self.ctx.settings)
            self._mark_starting({store.store_id: store for store in added})
            log.info("substituters_from_nix_conf", stores=[str(store.store_id) for store in added])
        if self.ctx.scheduler:
            self.ctx.scheduler.queue.on_built.append(self._hand_on_built_outputs)
            queue = self.ctx.scheduler.substitution_queue
            queue.set_import_slots(self.ctx.trust.max_substitution_jobs)

        if isinstance(local_store, EngineStore) and self.ctx.scheduler:
            local_store.substitution_queue = self.ctx.scheduler.substitution_queue
        self.ctx.db = local_store.db
        self.ctx.signer = _signer(local_store)
        if self.ctx.db is not None:
            self.ctx.instance_state = InstanceState(self.ctx.db)
            log.info("local_store_db_connected", db_path=str(self.ctx.db.db_path))
        else:
            # Not `ctx.db`: that gates the GC tick, liveness and the cold tier, which a file with no Nix tables has
            # no answer for. The records alone go here.
            if self.ctx.settings.instance_db is not None:
                self._instance_db = await InstanceDB.open(self.ctx.settings.instance_db)
            self.ctx.instance_state = None if self._instance_db is None else InstanceState(self._instance_db)
            # A relay to a daemon, or a caller that named `LocalStore(spec)` (nixidae/nixidae#202). Each loses the
            # same, so the line says what.
            log.warning(
                "local_store_db_disabled",
                store_id=str(local_store.store_id),
                store_type=type(local_store).__name__,
                reason=(
                    "pynixd relays the local store to its daemon: no SQLite fast path, no GC tick or liveness,"
                    " and outputs pulled from builders stay unsigned. Only a store with managed = true has them"
                ),
                instance_records=None if self._instance_db is None else str(self.ctx.settings.instance_db),
            )
        # Before the reverse acceptor listens: a builder that dials registers after the seed, never under it.
        if self.ctx.scheduler is not None and self.ctx.settings.reverse_acceptor.enabled:
            await builder_platforms.seed(
                self.ctx.instance_state, self.ctx.scheduler, self.ctx.settings.reverse_acceptor.remember_platforms
            )

        # The listeners do not wait for the other stores. A substituter that
        # cannot be reached held every client for its whole open: 10.5 s on a
        # DNS timeout (nixidae/nixidae#1268). What reads the store set waits.
        opened = anyio.Event()
        if self.ctx.scheduler:
            self.ctx.scheduler.stores_opened = opened
            self.ctx.scheduler.substitution_queue.stores_opened = opened
        self._spawn(self._open_stores, opened)
        configure_memos(
            max_bytes=self.ctx.settings.drv_hash_memo_bytes, idle_seconds=self.ctx.settings.drv_hash_memo_idle_seconds
        )
        self._spawn_singleton(self._sweep_memos)

        if self.ctx.scheduler:
            await self._background.start(self.ctx.scheduler.substitution_queue.serve)
            self._spawn(self.ctx.scheduler.start)

        local = self.ctx.local_store
        if isinstance(local, BucketStore) and isinstance(local.engine.content, BucketContent) and self.ctx.scheduler:
            losses = BucketLossWatch(local.engine, local.engine.content, self.ctx.scheduler.substitution_queue)
            self._spawn_singleton(losses.run)

        if self.ctx.db:
            self._spawn_singleton(self._prune_path_access, self.ctx.db)
        if self.ctx.db and self.ctx.settings.gc_enabled:
            self._spawn_singleton(self._gc_tick)
            if isinstance(self.ctx.local_store, BucketStore):
                self._watch_bucket(self.ctx.local_store)
            self._start_cold_tier()
            liveness_interval = self.ctx.settings.gc_liveness_interval
            if liveness_interval is not None:
                served = self.ctx.local_store
                asked = served.engine.asked if isinstance(served, EngineStore) else None
                watch = LivenessWatch.of(served.layout, self.ctx.db, asked)
                if watch is None:
                    log.warning("gc_liveness_watch_unavailable")
                else:
                    dirty = DirtyFlag()
                    roots = StableRootsWatch(watch.tracker.state_dir)
                    self._spawn_singleton(roots.run, dirty)
                    self._spawn_singleton(self._liveness_tick, watch, liveness_interval, dirty)

        # Before the listeners, so a stall during their startup is recorded.
        if self.stall_watchdog is not None:
            self.stall_watchdog.beat()
            self.stall_watchdog.start(asyncio.get_running_loop(), self.ctx.tracing)
        if self.ctx.housekeeping is not None:
            # Ends before the database closes, and after the builds.
            self._singleton_loops.spawn(self.ctx.housekeeping.run)
        if self.ctx.end_notice is not None:
            self._singleton_loops.spawn(self.ctx.end_notice.run)
        self._spawn(self.loop_lag.run)
        self._spawn(self.worker_threads.run)
        self._spawn(self.worker_thread_use.run)
        self._spawn(self._warn_silent_upstreams)
        if self.ctx.session_builders is not None:
            self._spawn(self.ctx.session_builders.run)

        if isinstance(local_store, EngineStore) and not local_store.engine.gc_elsewhere:
            names = {roots.name for roots in self._root_sets.values()}
            await anyio.to_thread.run_sync(tell_others, local_store.layout.state_dir, names)
        if self._root_sets:
            self._spawn_singleton(keep_links, tuple(self._root_sets.values()))
        for plugin in await load_server_plugins(s.server_plugins, self.ctx.key_sources, self._root_sets):
            # Through a drain, so that a removed key still ends its sessions here.
            self._server_plugins.spawn(plugin.keep_running)

        if s.ssh_port is not None:
            ssh_key = _optional.ssh_server.load_host_key(s.ssh_host_key)
            acceptors = [
                await _optional.ssh_server.start_ssh_server(
                    ctx=self.ctx,
                    host=s.ssh_host,
                    port=s.ssh_port,
                    schedule_mode=s.schedule_mode,
                    user_keys=s.ssh_user_keys,
                    admin_keys=s.ssh_admin_keys,
                    admin_users=s.admin_users,
                    sock=sock,
                    host_key=ssh_key,
                    max_startups=s.ssh_max_startups,
                    login_timeout=s.ssh_login_timeout,
                )
                for sock in self._tcp_sockets(ListenerName.SSH, s.ssh_host, s.ssh_port)
            ]
            self.ssh_server, *more = acceptors
            self._more_acceptors.extend(more)
            await self._arm_build_pods(ssh_key.export_public_key().decode())

        # **The `enabled` check belongs here as well as in the function.**
        # `start_reverse_acceptor` answers `None` for a set that is off, and
        # reaching it at all imports `asyncssh`. Issue #30.
        pod_stores = [store for store in self.ctx.stores.values() if is_build_pod_store(store)]
        if s.reverse_acceptor.enabled:
            host_key = _optional.reverse_server.client_key(s.reverse_acceptor)
            self.provisioner = self.ctx.provisioner = self._provisioner(host_key.export_public_key().decode())
            joiner: Joiner | None = self.provisioner
            if pod_stores:
                from .store.pod_tokens import PodTokens  # noqa: PLC0415 -- imports asyncssh, as the acceptor does

                joiner = PodTokens(then=self.provisioner)
                for store in pod_stores:
                    store.tokens = joiner
                    store.acceptor_key = host_key.export_public_key().decode().strip()
            reverse = [
                await _optional.reverse_server.start_reverse_acceptor(
                    server=self,
                    settings=s.reverse_acceptor,
                    spawn=self._spawn,
                    joiner=joiner,
                    host_key=host_key,
                    sock=sock,
                )
                for sock in self._tcp_sockets(ListenerName.REVERSE, s.reverse_acceptor.host, s.reverse_acceptor.port)
            ]
            self.reverse_acceptor, *more_reverse = reverse
            self._more_acceptors.extend(acceptor for acceptor in more_reverse if acceptor is not None)
            if self.provisioner is not None:
                self._spawn_singleton(self.provisioner.run)
        elif s.provisioning.pools:
            raise RuntimeError("provisioning pools need the reverse acceptor: launched builders register through it")
        elif pod_stores:
            raise RuntimeError("build pod stores need the reverse acceptor: each pod registers through it")

        for initiator_settings in s.reverse_initiators:
            initiator = _optional.reverse_client.ReverseInitiator(self.ctx, initiator_settings)
            self._initiators.append(initiator)
            self._spawn(initiator.run)

        if s.reapi is not None:
            reapi_store = local_store
            if not isinstance(reapi_store, EngineStore) or self.ctx.scheduler is None:
                raise RuntimeError("reapi needs a local store with a database, and the scheduler")
            # A thread: grpclib and the generated protobuf code take long to import.
            reapi = await anyio.to_thread.run_sync(lambda: importlib.import_module("pynixd.reapi.server"))
            if reapi_store.sandbox_builder is not None:
                reapi_store.sandbox_builder.action_server = reapi.action_server(
                    s.reapi, reapi_store, self.ctx.scheduler
                )
            if s.reapi.path is not None:
                self._spawn(reapi.serve, s.reapi, s.reapi.path, reapi_store, self.ctx.scheduler)

        if self.unix_server is not None:
            serve_unix_clients(self.unix_server, self.ctx, self._spawn, s.schedule_mode)
        if self.handover is not None:
            self.handover.serve(self._spawn, self)

        if s.http_port is not None or s.https_port is not None:
            scheduler = self.ctx.scheduler
            cache = self._http_cache = _optional.http_server.PynixdHttpServer(
                local_store,
                enable_cache=s.http_enable_cache,
                enable_metrics=s.http_enable_metrics,
                metrics_no_auth=s.http_metrics_no_auth,
                username=s.http_user,
                password=s.http_pass,
                htpasswd_path=s.http_htpasswd,
                priority=s.http_priority,
                upload_dir=s.http_upload_dir,
                health_check=self.health,
                ready_check=self.readiness,
                substitution_queue=scheduler.substitution_queue if scheduler is not None else None,
                upstream_race=s.http_upstream_race,
                idle_timeout=s.http_idle_timeout,
            )
            self.worker_thread_use.watch("nar", cache.pack_slots)
            if s.http_port is not None:
                await self._stop_standby_probes()
                runner, port = await cache.start(
                    host=s.http_host,
                    port=s.http_port,
                    sockets=self._tcp_sockets(ListenerName.HTTP, s.http_host, s.http_port),
                )
                self.http_server = runner
                self.http_bound_port = port
            if s.https_port is not None:
                runner, port = await cache.start(
                    host=s.http_host,
                    port=s.https_port,
                    ssl_cert=str(s.https_cert) if s.https_cert else None,
                    ssl_key=str(s.https_key) if s.https_key else None,
                    sockets=self._tcp_sockets(ListenerName.HTTPS, s.http_host, s.https_port),
                )
                self.https_server = runner
                self.https_bound_port = port

        if inherited is not None:
            inherited.close_rest()

        if not (self.reverse_acceptor or self.ssh_server or self.unix_server or self.http_server or self.https_server):
            log.warning("no_servers_started")

        if self._route is not None:
            # Once every listener is bound: a ready endpoint must serve, and the store open can outlast a minute.
            # Its own task, so a slow API server never delays a renew.
            self._spawn(self._route.run)

    async def wait_finished(self) -> None:
        """Wait for the server to shut down.

        This returns when :meth:`close` has been called and all listeners
        and background tasks have been cleaned up.  Useful for library
        integrations that need to block until pynixd is fully stopped.
        """
        await self._done_event.wait()

    async def leave(self) -> None:
        """Tell each controller that this builder leaves, and return once each has closed its connection.

        A controller closes it when the builds it has here are done and their outputs copied. One that does not read
        the builder's health stream never does: the caller bounds the wait, as a pod's grace period does.
        """
        log.info("server_leaving", controllers=len(self._initiators))
        self.ctx.leaving.set()
        for initiator in self._initiators:
            await initiator.ended.wait()

    async def close(self) -> None:
        """Gracefully shut down the server."""
        if not self._started:
            return
        self._started = False
        log.info("server_shutting_down")
        if self._route is not None:
            # First: kube-proxy stops sending clients here while the drain runs.
            await self._route.withdraw()

        if self.stall_watchdog is not None:
            self.stall_watchdog.stop()

        await self._stop_standby_probes()
        if self.http_server:
            await self.http_server.cleanup()
            self.http_server = None
        if self.https_server:
            await self.https_server.cleanup()
            self.https_server = None

        if self.reverse_acceptor:
            self.reverse_acceptor.close()
            await self.reverse_acceptor.wait_closed()
            self.reverse_acceptor = None
        if self.ssh_server:
            self.ssh_server.close()
            await self.ssh_server.wait_closed()
            self.ssh_server = None
        for acceptor in self._more_acceptors:
            acceptor.close()
            await acceptor.wait_closed()
        self._more_acceptors.clear()
        if self.unix_server:
            await self.unix_server.aclose()
            self.unix_server = None
        if self.handover:
            await self.handover.aclose(unlink=True)
            self.handover = None

        # Answer every established client before tearing down the state
        # their operations read. The listeners are gone, so no new client
        # can connect, and each old one gets an explicit error instead of
        # a dead socket. Issue #64.
        await self.ctx.sessions.shutdown()

        # The builds first: one that unwinds may still read its store or write its record.
        if self.ctx.scheduler:
            await self.ctx.scheduler.close()
        with anyio.move_on_after(END_TIMEOUT) as waited:
            await self._server_plugins.aclose()
        if waited.cancelled_caught:
            # The process stays until it ends, but the database closes and the lease goes to the next pynixd.
            log.error("server_plugin_does_not_end", waited_seconds=END_TIMEOUT)
        # Then GC, the cold tier and liveness, which read the database and the stores.
        await self._singleton_loops.aclose()
        # After the last collection, which a path with no link needs.
        for roots in self._root_sets.values():
            await roots.let_go()

        # Nothing writes the store from here on, and its last sync step needs the database.
        if isinstance(local_store := self.ctx.local_store, EngineStore):
            await local_store.finish_sync()
        if self.ctx.db:
            await self.ctx.db.close()
            self.ctx.db = None
        if self._instance_db is not None:
            await self._instance_db.close()
            self._instance_db = None
        self.ctx.instance_state = None
        self.ctx.signer = None

        # The stores' hosts are background tasks: this closes the stores too.
        await self._background.aclose()
        self.ctx._stores.clear()
        # After the scheduler: the builds it cancelled end their spans first. `close` bounds its own wait.
        await anyio.to_thread.run_sync(self._tracing.close)
        if self.lease is not None:
            # After the last write: the stores are closed. A standby then takes the lease with no grace.
            with anyio.CancelScope(shield=True), anyio.move_on_after(5):
                try:
                    await self.lease.release()
                except DatabaseError:
                    log.warning("lease_release_failed", exc_info=True)
        self._done_event.set()
