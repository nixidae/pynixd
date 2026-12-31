"""
Nix daemon protocol session handler.

Accepts a client connection, performs the handshake, decodes operations,
and gives each to its handler or to :meth:`DaemonProxy.execute`.
"""

from __future__ import annotations

import contextlib
import time
import uuid
from functools import cached_property
from typing import TYPE_CHECKING, Any, cast

import anyio
import structlog

from nix_daemon_protocol.add_to_store_scanning import AddToStoreScanningRequest
from nix_daemon_protocol.ensure_path import EnsurePathRequest
from nix_daemon_protocol.ids import LOCAL_STORE_ID, RequestId, StoreId
from nix_daemon_protocol.logs import TraceLine
from nix_daemon_protocol.query_active_builds import QueryActiveBuildsRequest
from nix_daemon_protocol.query_all_valid_paths import QueryAllValidPathsRequest
from nix_daemon_protocol.register_drv_output import RegisterDrvOutputRequest
from nix_daemon_protocol.store_path import StorePath
from nix_daemon_protocol.submit_output import SubmitOutputRequest
from nix_daemon_protocol.wire_ops import WIRE_REGISTRY, WireResponse
from pynixd_store.temp_roots import TempRoots

from . import handshake, metrics, wire
from ._lazy import ssh_connection_lost
from .command_options import PynixdOption
from .config import ScheduleMode
from .connection import ClientConn
from .daemon_extensions import DELTA_ZSTD_FEATURE, BuildWithTermsRequest
from .exceptions import (
    ClosingError,
    OpNotImplementedError,
    ResponseBroken,
    error_text,
    error_traces,
)
from .goals import GoalEngine
from .goals.substitute_paths import ensure_path, pynixd_substitutes, substitute_paths
from .handlers._base import HANDLER_REGISTRY, read_request
from .handlers.add_multiple_to_store import AddMultipleToStoreHandler
from .handlers.add_to_store import AddToStoreHandler
from .handlers.add_to_store_nar import AddToStoreNarHandler
from .handlers.build_derivation import BuildDerivationHandler
from .handlers.nar_from_path import NarFromPathHandler
from .handover import SessionState, offer_session
from .protocol import DELEGATION_FEATURE, delta_sink_features, delta_source_features, get_extension_features
from .serde import (
    BuildMode,
    BuildPathsRequest,
    BuildPathsWithResultsRequest,
    IsValidPathRequest,
    IsValidPathResponse,
    LogError,
    QueryMissingRequest,
    QueryPathInfoRequest,
    QueryValidPathsRequest,
    QueryValidPathsResponse,
    SetOptionsRequest,
)
from .serde.auth import Role
from .serde.context import ReadContext, RequestContext as RequestContext, WriteContext
from .serde.protocol import OptTrusted, Verbosity
from .service import StoreService, served
from .session import Session, entered
from .store.abilities import Ability, IndexedStore, Unsupported, WritableStore, require
from .store.base import for_client
from .store.engine_store import delta_sink, delta_source
from .tracing import NO_OP_TRACE, OpTrace, SessionIdentity
from .wire import UnixNixReader

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Collection, Mapping, Sequence
    from pathlib import Path

    from nix_daemon_protocol.wire_ops import WireRequest
    from pynixd_store.open_delta import OpenDelta

    from .build_grant import BuildGrant
    from .build_queue import BuildQueue
    from .context import PynixdContext
    from .scheduler import Scheduler
    from .sessions import Session as TrackedSession
    from .store import LocalStore, Store
    from .store.served import ServedLocalStore
    from .wire import NixReader, NixWriter

from .store import DaemonStore as DaemonStore
from .store.probe import PROVEN_MATRIX

ABILITY_OF: Mapping[type[WireRequest], type[Ability]] = {
    QueryAllValidPathsRequest: IndexedStore,
    RegisterDrvOutputRequest: WritableStore,
}
"""The ability an op with no handler of its own needs of the local store. A handler asks for its own."""

log = structlog.get_logger(__name__)

BUILDER_ONLY_OPS = frozenset({SubmitOutputRequest.op, AddToStoreScanningRequest.op})
"""The operations of ``builder-rpc-v0``, which only a builder's own daemon serves."""
MOVE_BACKOFF_LIMIT = 60.0
"""The longest wait, in seconds, before a draining process offers a refused session again."""
_THIS_MACHINE = frozenset({"unix", "recursive"})
"""The transports whose client runs on this machine."""
_TRACED_OPS = frozenset(
    {
        BuildPathsRequest.op,
        BuildPathsWithResultsRequest.op,
        BuildDerivationHandler.op,
        BuildWithTermsRequest.op,
        AddToStoreHandler.op,
        AddToStoreNarHandler.op,
        AddMultipleToStoreHandler.op,
        NarFromPathHandler.op,
    }
)
"""The operations that always get a span: builds and transfers. Any other gets one when slow or failed."""


NIX_VERSION: str = "pynixd-0.1.0"
"""What pynixd answers when it has no upstream daemon to name.

**The field is a version a client compares, and not a name.** ``store-info.sh``
of the Nix functional suite reads it with ``nix store info`` and greps for the
version of the daemon, and ``isDaemonNewer`` in ``common/functions.sh:138-142``
feeds it to ``builtins.compareVersions``. ``pynixd-0.1.0`` compared against
``2.7.0pre20220126`` answers nothing useful, and no client can tell that it
failed to. So :meth:`_version_for_the_client` below answers the upstream version
where there is one, and this only where there is not.

pynixd says what it is in ``client_handshake_complete`` and in the log it
writes for every build. It does not need this field to do it.
"""


CLOSING_LINGER_SECONDS = 5.0
"""How long a session that closes on an error waits for the client to stop sending. A Nix client closes as soon as it
has read the error, so the wait is the time it takes to read it."""


class DaemonProxy:
    """Per-client session: handshake, op dispatch, response encoding.

    Each client connection gets its own DaemonProxy. Connection instances
    are acquired from the local_store pool per-operation and returned
    immediately, keeping pool usage minimal.
    """

    @cached_property
    def read_context(self) -> ReadContext:
        """What a request of this client decodes with. One for the session: the handshake fixed its fields."""
        return ReadContext(reader=self.r, version=self.version, features=self.standard_features)

    @cached_property
    def write_context(self) -> WriteContext:
        """What a response to this client encodes with, built once after the handshake as :attr:`read_context` is."""
        return WriteContext.from_proxy(self)

    @cached_property
    def request_context(self) -> RequestContext:
        """What a handler of this client's operations reads, built once after the handshake."""
        return RequestContext(proxy=self, role=self.role, version=self.version, username=self.username)

    @cached_property
    def identity(self) -> SessionIdentity:
        """Who this session is, for its operation spans. Built at the first operation, after the handshake."""
        return SessionIdentity(
            session=uuid.uuid4().hex[:16],
            user=self.username,
            role=self.role.name.lower(),
            transport=self.transport,
            pid=self.pid,
        )

    @property
    def repairs_adds(self) -> bool:
        """Whether each add op of the session repairs its path, whatever the client asks."""
        return False

    def __init__(
        self,
        client_r: NixReader,
        client_w: NixWriter,
        ctx: PynixdContext,
        role: Role = Role.USER,
        username: str = "unknown",
        schedule_mode: ScheduleMode = ScheduleMode.auto,
        transport: str = "unknown",
        hangup: Callable[[], Awaitable[None]] | None = None,
        pid: int | None = None,
        grant: BuildGrant | None = None,
        user: str | None = None,
        ssh_key: str | None = None,
    ) -> None:
        """*user* and *ssh_key*: :attr:`ClientConn.user` and :attr:`ClientConn.ssh_key`."""
        self.r = client_r
        self.pid = pid
        """The client's process, where the transport knows it (Unix only)."""
        self.grant = grant
        """A build pod's: the session reads, and adds only the derivation's outputs (``build_grant.py``)."""
        self.request_id: RequestId | None = None
        """The goal request this session runs now: the key of :attr:`BuildRow.requests`
        in ``pynixd state``. nixidae/nixidae#767."""
        self._hangup = hangup
        """Returns when the client hangs up. ``None`` watches nothing."""
        self.connected_at = time.monotonic()
        self.current_op: tuple[str, float] | None = None
        self.op_trace: OpTrace = NO_OP_TRACE
        """The operation this session runs now, and when it began. ``pynixd
        state`` reads it to say what each client waits on. Issue #92."""
        self.w = client_w
        self.client = ClientConn(w=self.w)
        self.session = Session(client=self.client, serves=lambda: self.service)
        """What each operation of this client runs under: :meth:`op_loop` enters it around the dispatch."""
        self._client_traceparent = ""
        """What the client sent under ``open-telemetry``. :meth:`client.traceparent` is the operation span's, when it has one."""
        if grant is not None:
            self.client.serves_build = grant.drv_path
        self.ctx = ctx
        self.version: int = wire.PROTOCOL_VERSION
        self.standard_features: frozenset[str] = frozenset()
        self.role: Role = role
        self.username: str = username
        self.schedule_mode: ScheduleMode = schedule_mode
        self.transport = transport
        """Which listener accepted this session. A metric label, so it is one
        of a fixed few words and never an address."""
        self.client.on_this_machine = transport in _THIS_MACHINE
        self.client.transport, self.client.user, self.client.ssh_key = transport, user, ssh_key
        self._op_timing: dict[int, tuple[int, float]] = {}
        self._encode_timing: dict[int, tuple[int, float]] = {}
        self._temp_roots: TempRoots | None = None
        self._rooted: frozenset[str] = frozenset()
        """What :meth:`root_held_paths` wrote to the roots file."""
        self.open_delta: OpenDelta | None = None
        """The stage QueryDeltaMissing opened for the session's AddDeltaFiles; :meth:`_session_cleanup` closes it."""
        self._sync_reader_ready = False
        self.resumed: SessionState | None = None
        """A session a draining predecessor moved here: :meth:`run` takes its state instead of a handshake."""
        self.moved = False
        """The session went to a successor: the transport closes with no ``shutdown``, and the roots stay."""
        self._parked_at: int | None = None
        """:attr:`NixReader.bytes_read` when :meth:`op_loop` began to wait for an op with nothing read ahead."""
        self._moving: anyio.Event | None = None
        self._offer_after = 0.0
        """:func:`time.monotonic` before which :meth:`move_refusal` offers this session to no successor."""
        self._offer_delay = 0.0
        self._tracked: TrackedSession | None = None
        self._metrics_enabled = ctx.settings.metrics_enabled
        # The Prometheus children for (op, result), looked up once per series.
        self._op_metrics: dict[tuple[str, str], metrics.OpSeries] = {}

    @property
    def local_store(self) -> LocalStore | ServedLocalStore:
        """The local Nix store for direct store operations."""
        return self.ctx.local_store

    @property
    def metrics_enabled(self) -> bool:
        """Whether this session updates Prometheus metrics.

        Read from the settings once per session: the switch restarts the
        service, so it cannot change under a session.
        """
        return self._metrics_enabled

    def _version_for_the_client(self) -> str:
        """The version of the daemon that answers behind pynixd.

        ``store-info.sh:69`` of the Nix functional suite asserts that ``nix store
        info`` reports the version of the daemon it is talking to. pynixd
        answered ``pynixd-0.1.0`` and failed that assertion -- the one test the
        suite failed against pynixd and not against ``nix-daemon``.

        The field decides what a client believes the daemon can do, so the
        upstream version is the true answer: pynixd forwards to that daemon
        and cannot do more than it can. A name in this field is not merely
        cosmetic, because ``compareVersions`` takes it and answers rubbish
        quietly.
        """
        return self.local_store.daemon_client.nix_version or NIX_VERSION

    @property
    def scheduler(self) -> Scheduler | None:
        """Build scheduler instance, or None if no remote stores."""
        return self.ctx.scheduler

    @property
    def build_queue(self) -> BuildQueue | None:
        """Build queue from the scheduler, or None if unconfigured."""
        return self.scheduler.queue if self.scheduler else None

    @property
    def service(self) -> StoreService:
        """What this front serves: the instance's service (:attr:`service.served`)."""
        return served(self.ctx)

    @property
    def goal_engine(self) -> GoalEngine:
        """Goal engine for client-facing build operations."""
        return GoalEngine(self.ctx, self.role)

    @property
    def scheduler_trigger(self) -> Callable[[], None] | None:
        """Callback to wake the scheduler, or None if unconfigured."""
        return self.scheduler.trigger if self.scheduler else None

    @property
    def stores(self) -> Mapping[StoreId, Store]:
        """All configured stores by store ID."""
        return self.ctx.stores

    @property
    def use_scheduler_for_builds(self) -> bool:
        """Whether builds should go through the scheduler queue.

        In 'auto' mode, uses scheduler when builder stores are configured, or when the local store cannot build
        itself: a bucket store's build then waits in the queue for a builder that registers later, as a
        reverse builder does after a takeover (tests.ha-builder-takeover ``cold-start``). Op 36 on such a store
        refuses the build for good.
        In 'scheduler' mode, always uses scheduler (builds queue even with
        no builders). In 'proxy' mode, never uses scheduler.
        """
        if self.schedule_mode == ScheduleMode.proxy:
            return False
        if self.schedule_mode == ScheduleMode.scheduler:
            return True
        # A configured builder whose start runs or failed counts: without it the build fell to the local daemon, which
        # answered "no builder for this system" for a builder that was on its way (nixidae/nixidae#2377).
        return self.scheduler is not None and (
            bool(self.scheduler.stores)
            or bool(self.scheduler.placer.start_failures())
            or not self.local_store.builds_itself
        )

    async def run(self) -> None:
        """Run the full session lifecycle."""
        metrics.DAEMON_SESSIONS_TOTAL.labels(transport=self.transport).inc()
        metrics.DAEMON_SESSIONS.labels(transport=self.transport).inc()
        # Register before the handshake: from here on this session exists,
        # and shutdown must answer it. Issue #64.
        session = self._tracked = self.ctx.sessions.track(self)
        try:
            with session.scope:
                async with anyio.create_task_group() as tg:
                    if self._hangup is not None:
                        tg.start_soon(self._cancel_on_hangup, tg.cancel_scope)
                    try:
                        if self.resumed is None:
                            await self.handshake()
                        else:
                            await self._resume(self.resumed)
                        self._open_sync_reader()
                        await self.op_loop()
                    finally:
                        tg.cancel_scope.cancel()
        except* (EOFError, BrokenPipeError, ConnectionError, OSError, *ssh_connection_lost()):
            log.debug("client_disconnected")
        except* Exception:
            log.exception("session_error")
        finally:
            metrics.DAEMON_SESSIONS.labels(transport=self.transport).dec()
            try:
                await self._session_cleanup()
            finally:
                self.ctx.sessions.untrack(session)

    async def _session_cleanup(self) -> None:
        self.local_store.release_holds(self.session)
        if self._moving is not None:
            # A hangup cancels the session mid-move; the roots are the successor's once it commits.
            with anyio.CancelScope(shield=True):
                await self._moving.wait()
        if self.open_delta is not None:
            await self.open_delta.close()
            self.open_delta = None
        if self._temp_roots is not None:
            if self.moved:
                await self._temp_roots.detach()
            else:
                await self._temp_roots.close()
        self._close_sync_reader()
        if not self._op_timing:
            return
        total_time = sum(t for _, t in self._op_timing.values())
        total_ops = sum(n for n, _ in self._op_timing.values())
        total_encode = sum(t for _, t in self._encode_timing.values())
        breakdown = {}
        for op_num, (count, acc_time) in sorted(self._op_timing.items()):
            req_cls = WIRE_REGISTRY.get(op_num)
            name = req_cls.name if req_cls else f"op_{op_num}"
            breakdown[name] = f"x{count} {acc_time:.3f}s"
        encode = {}
        for op_num, (count, acc_time) in sorted(self._encode_timing.items()):
            req_cls = WIRE_REGISTRY.get(op_num)
            name = req_cls.name if req_cls else f"op_{op_num}"
            encode[name] = f"x{count} {acc_time:.3f}s"
        log.info(
            "client_op_timing",
            total_ops=total_ops,
            total_time=f"{total_time:.3f}s",
            total_encode=f"{total_encode:.3f}s",
            breakdown=breakdown,
            encode_breakdown=encode,
        )

    async def _cancel_on_hangup(self, scope: anyio.CancelScope) -> None:
        """End the session when the client hangs up, as ``MonitorFdHup`` does.

        ``daemon.cc:1016`` interrupts whatever operation runs. A request that
        waits for a build then gives its reference back, and the queue ends a
        build that nobody else wants. Issue #91.
        """
        if self._hangup is None:
            return
        await self._hangup()
        op = self.current_op
        if op is None:
            log.debug("client_hung_up")
        else:
            log.info("client_hung_up", op=op[0], op_seconds=round(time.monotonic() - op[1], 3))
        scope.cancel()

    def _note_encode_time(self, op_num: int, started: float) -> None:
        """Record the time to encode and write the response above :meth:`dispatch`.

        :attr:`_op_timing` measures :meth:`dispatch` alone, and a response is encoded and
        written after it returns. For a response stream of 16 000 small ops,
        that half is worth measuring separately: it is the cost of the shape
        pynixd writes, and the client pays it again to decode.
        """
        elapsed = time.monotonic() - started
        count, acc = self._encode_timing.get(op_num, (0, 0.0))
        self._encode_timing[op_num] = (count + 1, acc + elapsed)

    # ── Moving to a successor ────────────────────────────────────────

    def move_refusal(self) -> str | None:
        """Why this session cannot go to a successor now. ``None`` has stopped its reads, for :meth:`move`.

        It moves only while :meth:`op_loop` waits for an op with no byte of the client in this process: what the
        client sends next is in the socket and goes with it. docs/design/upgrade-handover.md.
        """
        reader = self.r
        if self.transport != "unix" or not isinstance(reader, UnixNixReader):
            return f"a {self.transport} session"
        if self.grant is not None:
            return "a build pod's session"
        if self.open_delta is not None:
            return "a delta is open"
        if self._moving is not None or self.moved:
            return "it moves already"
        if time.monotonic() < self._offer_after:
            return "a successor refused it a moment ago"
        if self.current_op is not None or self._parked_at is None or reader.bytes_read != self._parked_at:
            return "an operation runs"
        if self._temp_roots is not None:
            try:
                self._temp_roots.handing()
            except RuntimeError as ex:
                return str(ex)
        if not reader.hold():
            return "a request arrives"
        return None

    async def move(self, path: Path) -> bool:
        """Give the session :meth:`move_refusal` held to the successor on *path*; False serves it on here."""
        reader = self.r
        if not isinstance(reader, UnixNixReader):
            raise TypeError("only a Unix session moves")
        moving = self._moving = anyio.Event()
        try:
            await self.root_held_paths()
            roots = self._temp_roots.handing() if self._temp_roots is not None else None
            refused = await offer_session(path, self._state(), reader.sock.fileno(), roots, self._let_go)
        finally:
            self._moving = None
            moving.set()
        if refused is None:
            log.info("client_session_moved", pid=self.pid)
            return True
        reader.unhold()
        # A successor that predates the move refuses every offer, and logs each one: ask less often.
        self._offer_delay = min(max(1.0, self._offer_delay * 2), MOVE_BACKOFF_LIMIT)
        self._offer_after = time.monotonic() + self._offer_delay
        log.info("client_session_stays", pid=self.pid, reason=refused, next_offer_s=self._offer_delay)
        return False

    async def _let_go(self) -> None:
        self.moved = True
        if self._tracked is not None:
            self._tracked.scope.cancel()

    def _state(self) -> SessionState:
        options = self.client.options
        return SessionState(
            version=self.version,
            standard_features=sorted(self.standard_features),
            delegated=self.client.delegated,
            options=None if options is None else options.model_dump(mode="json"),
            pynixd_options={str(name): value for name, value in self.client.pynixd_options.items()},
            schedule_mode=self.schedule_mode.value,
            temp_roots=None
            if self._temp_roots is None or self._temp_roots.handing() is None
            else str(self._temp_roots.path),
        )

    def adopt_roots(self, roots: TempRoots) -> None:
        """The roots file the predecessor's session wrote: this session adds to it, and releases it at its end."""
        self._temp_roots = roots

    async def _resume(self, state: SessionState) -> None:
        """What :meth:`handshake` agreed in the predecessor, taken as it was: the client sends no second handshake."""
        self.version = state.version
        self.standard_features = frozenset(state.standard_features)
        self.client.standard_features = self.standard_features
        self.client.delegated = state.delegated
        # The predecessor may be newer, and know an option that this one does not.
        known = {name: value for name, value in state.pynixd_options.items() if name in set(PynixdOption)}
        if unknown := state.pynixd_options.keys() - known:
            log.warning("client_session_options_dropped", options=sorted(unknown))
        self.client.pynixd_options = {PynixdOption(name): value for name, value in known.items()}
        if state.options is not None:
            self.client.options = SetOptionsRequest.model_validate(state.options)
        await wire.warm_codecs(self.version, self.standard_features)
        await wire.warm_codecs(wire.PROTOCOL_VERSION, self.standard_features)
        log.info("client_session_resumed", negotiated_version=wire.proto_str(self.version))

    # ── Handshake ────────────────────────────────────────────────────

    def honourable_features(self) -> frozenset[str]:
        """The standard features that pynixd may name to a client.

        **A proxy honours a feature by speaking its shape on both sides.**
        :data:`SUPPORTED_STANDARD_FEATURES` says which shapes this code can write
        at all, and that is only half of the question. The other half is
        whether the backend reads them. This answers what **any** store that
        a build can go to offers: one backend with the feature is enough for
        pynixd to name it. Issue #84.

        The union is sound because every hop negotiates apart. The client and
        pynixd agree one set, and pynixd and each backend agree their own on
        every pooled connection. A build request carries no realisation
        shape at all -- a :class:`BasicDerivation` only -- so any store can run any
        build; the result crosses each hop in the shape that hop agreed to,
        via :meth:`for_the_wire` on the way out and the per-connection codec on
        the way in. The two requests that do carry one shape alone, op 42
        and op 43, never reach the scheduler: :meth:`register_drv_output` and
        :meth:`query_realisation` of ``store/daemon.py`` fill the missing shape, or
        refuse loudly, before the verbatim forward. Nothing is ever sent a
        shape it never agreed to.

        **A substituter is left out.** :attr:`no_schedule` marks a store that the
        scheduler never sends a build to, and a binary cache is not a peer of
        the worker protocol at all, so its empty feature set would answer
        "nothing" for every configuration that holds one. The loop below that
        collects the feature matrix leaves them out for the same reason.

        A store that has never connected contributes nothing, and that is
        the honest answer and not a veto: it reports an empty set until its
        first handshake, and an offline builder no longer takes a feature
        away from builds that would never touch it.
        """
        honourable: set[str] = set()
        for store in self.stores.values():
            if store.no_schedule:
                continue
            honourable |= set(store.features)
        # Not a union: every add and every path info of a client goes through the local store, and a store that
        # does not keep the field drops it with no error. A store with no daemon names no feature, and keeps it.
        honourable.discard(wire.FEATURE_PROVENANCE)
        if self.local_store.keeps_provenance:
            honourable.add(wire.FEATURE_PROVENANCE)
        return frozenset(honourable & set(wire.SUPPORTED_STANDARD_FEATURES))

    pynixd_features: frozenset[str] = wire.PYNIXD_FEATURES
    """pynixd's own features: this proxy writes their shapes itself, whatever its backends read."""

    def server_features(self, honourable: frozenset[str]) -> set[str]:
        """The features this session names in the handshake; *honourable* is :meth:`honourable_features`."""
        our_features = get_extension_features() | set(honourable) | set(self.pynixd_features)
        # Features the proxy honours itself join here rather than in
        # `honourable_features`: that answers what any buildable store
        # reads, and op 49 never reaches one -- it writes session roots
        # the way op 11 does. An old backend must not unname it, because
        # the gate has no fallback: a client that misses the name
        # silently holds no batch roots at all. Issue #66.
        our_features.add(wire.FEATURE_ADD_TEMP_ROOTS)
        # The local store answers op 50 for every backend: the engine in one query, a daemon that lacks the
        # feature one path at a time.
        our_features.add(wire.FEATURE_QUERY_PATH_INFOS)
        # The trace context is hop-local: pynixd reads it from each client and sends it on to a backend that names it.
        our_features.add(wire.FEATURE_OPEN_TELEMETRY)
        # Op 44's stream is hop-local too: pynixd reads it, and writes each backend's in the shape that backend named.
        our_features.add(wire.FEATURE_VERSIONED_ADD_TO_STORE_MULTIPLE)
        # `SetOptionsHandler` reads the client's set by name; nothing forwards it as sent.
        our_features.add(wire.FEATURE_SET_OPTIONS_BY_NAME)
        # Op 48 has no fallback: a store whose builds pynixd cannot see would answer an empty list while they run.
        if self.scheduler is not None and self.scheduler.answers_active_builds:
            our_features.add(wire.FEATURE_QUERY_ACTIVE_BUILDS)
        # A peer moves a delta only with a pynixd that names the ops; any other store gets the NAR, as from Nix.
        # The ops are for administrators, and a peer that sees them named tries them: a refusal ends its session.
        if self.role >= Role.ADMIN:
            our_features.add(BuildWithTermsRequest.name)
        if self.role >= Role.ADMIN and delta_sink(self.local_store) is not None:
            our_features |= delta_sink_features()
        if self.role >= Role.ADMIN and delta_source(self.local_store) is not None:
            our_features |= delta_source_features()
        if our_features & (delta_sink_features() | delta_source_features()):
            our_features.add(DELTA_ZSTD_FEATURE)

        # Only build-capable stores contribute scheduling capabilities.
        # Substituters are deliberately `no_schedule`; advertising
        # their host features would incorrectly tell clients that this
        # server can build for those platforms.
        schedulable = [store for store in self.stores.values() if not store.no_schedule]
        proofs = [store.proven_feature_matrix for store in schedulable]
        for store, proof in zip(schedulable, proofs, strict=True):
            fm = store._feature_matrix if proof is None else proof
            if fm:
                for system, features in fm.items():
                    our_features.add(f"feature_matrix:{system}")
                    for feat in features:
                        our_features.add(f"feature_matrix:{system}:{feat}")
        if schedulable and all(proof is not None for proof in proofs):
            our_features.add(PROVEN_MATRIX)
        return our_features

    def _request_budget(self, role: Role) -> int | None:
        """What a request's strings may take of memory.

        NIX-DEVIATION (#27): ``readString`` (``serialise.cc:607``) and ``readStrings`` have no limit, and Nix can
        afford it: each client has a worker process, and the kernel ends that one. pynixd serves every client from
        one process, so a client that sends strings without end would end every session and build. To reverse it,
        show an honest request past :attr:`PynixdSettings.untrusted_request_bytes`; the names of 165,631 store
        paths, a whole builder's store, take 32 MiB of it.
        """
        return None if role >= Role.ADMIN else self.ctx.settings.untrusted_request_bytes or None

    async def handshake(self) -> None:
        """Server-side daemon protocol handshake."""
        # Whoever the peer is: a feature set is a few short names.
        self.r.budget = self._request_budget(Role.USER)
        honourable = self.honourable_features()
        named = self.server_features(honourable)
        # Present pynixd's supported protocol version to the client.
        # This enables feature negotiation (1.38+) even if the local store is older.
        self.version, client_features = await handshake.server_handshake(self.r, self.w, wire.PROTOCOL_VERSION, named)
        if self.version < wire.MINIMUM_PROTOCOL:
            raise ValueError("the Nix client version is too old")
        log.info("client_protocol_negotiated", negotiated_version=wire.proto_str(self.version))

        if self.version >= wire.FEATURE_EXCHANGE_PROTOCOL:
            # The intersection, and not what the client named. A client that
            # names `realisation-with-path-not-hash` gets the new codec only
            # when pynixd names it back, which is `intersectFeatures` at
            # `worker-protocol-connection.cc:148`. Issue #14. It is taken of what this proxy names, so a
            # feature that changes the client's bytes, such as `open-telemetry`, is read whenever it is named.
            self.standard_features = wire.negotiate_features(
                client_features,
                named & (wire.STANDARD_FEATURES | self.pynixd_features | {wire.FEATURE_SET_OPTIONS_BY_NAME}),
            )
            # `ClientConn.send` writes a log message straight to the client,
            # so it needs the set of that client and not of a backend.
            self.client.standard_features = self.standard_features
            self.client.delegated = DELEGATION_FEATURE in client_features
            log.debug(
                "client_features",
                client_features=client_features,
                honourable_features=sorted(honourable),
                standard_features=sorted(self.standard_features),
            )
            if wire.FEATURE_OPEN_TELEMETRY in self.standard_features:
                # `processConnection` (`daemon.cc:1175` of Determinate v3.24.0), before the CPU affinity.
                self._client_traceparent = await self.r.read_string()

        if await self.r.read_uint64():  # sendCpu
            await self.r.read_uint64()  # cpuAffinity (ignored)
        await self.r.read_uint64()  # reserveSpace (ignored)

        self.w.write_string(self._version_for_the_client())
        self.w.write_uint64(OptTrusted.TRUSTED if self.role == Role.ADMIN else OptTrusted.NOT_TRUSTED)
        self.w.write_uint64(wire.STDERR_LAST)
        await self.w.drain()

        await wire.warm_codecs(self.version, self.standard_features)
        # `ClientConn.send` writes log messages at pynixd's own version.
        await wire.warm_codecs(wire.PROTOCOL_VERSION, self.standard_features)
        log.info("client_handshake_complete")

    # ── Op loop ──────────────────────────────────────────────────────

    async def op_loop(self) -> None:
        """Read ops, dispatch, write responses.

        **An operation that no registry knows ends the connection.** Nothing
        read the arguments of that operation, so the next :meth:`read_uint64` would
        read the first argument as the next operation number. Every operation
        after it is then nonsense, and the client learns nothing about it.

        ``performOp`` of Nix throws ``invalid operation`` at ``daemon.cc:1107``,
        before ``logger->startWork()``. ``canSendStderr`` is therefore false, so
        ``errorAllowed`` at ``daemon.cc:1218`` is false and the handler re-throws.
        The outer catch at ``daemon.cc:1232`` writes the error, flushes and
        returns, which closes the connection. Issue nixidae/nixidae#232.
        """
        while True:
            try:
                self.r.budget = self._request_budget(self.role)
                self._parked_at = None if self.r.read_ahead() else self.r.bytes_read
                try:
                    op_num = await self.r.read_uint64()
                finally:
                    self._parked_at = None
                if wire.FEATURE_OPEN_TELEMETRY in self.standard_features:
                    # Before the op is known (`daemon.cc:1225` of Determinate v3.24.0): an unknown op reads it too.
                    self._client_traceparent = await self.r.read_string()
            except (EOFError, *ssh_connection_lost()):
                break

            req_cls = WIRE_REGISTRY.get(op_num)
            handler_cls = HANDLER_REGISTRY.get(op_num)
            if req_cls is None and handler_cls is None:
                log.warning("unknown_op", op_num=op_num)
                await self.send_error(f"Unsupported operation: {op_num}")
                break

            op_name = req_cls.name if req_cls else handler_cls.__name__ if handler_cls else f"op_{op_num}"

            t0 = time.monotonic()
            self.current_op = (op_name, t0)
            op_trace = self.ctx.tracing.op(
                op_name, self.identity, self._client_traceparent, always=op_num in _TRACED_OPS
            )
            self.op_trace = op_trace
            self.client.op_trace = op_trace
            # The builds the operation enqueues and the backend it calls nest under its span.
            self.client.traceparent = op_trace.traceparent() or self._client_traceparent
            result = "ok"
            error: str | None = None
            responding = False
            try:
                with entered(self.session), op_trace.parts():
                    response = await self.dispatch(op_num)

                if response is not None:
                    await self.client.flush()
                    t_encoded = time.monotonic()
                    responding = True
                    with op_trace.parts():
                        await response.to_writer(self.write_context)
                        await self.w.drain()
                    self._note_encode_time(op_num, t_encoded)
                # else: already handled (streaming, error, etc.)

            except ClosingError as ex:
                result = "error"
                error = str(ex)
                log.info("handle_op_closing", name=op_name, reason=str(ex))
                await self.client.flush()
                await self.send_error(str(ex))
                await self._linger_before_close()
                break
            except ResponseBroken as ex:
                result = "error"
                error = error_text(ex)
                log.warning("handle_op_response_broken", name=op_name, reason=error)
                break
            except Unsupported as ex:
                # After `startWork`, as Nix's `require<T>` throws: the op fails and the session stays.
                result = "error"
                error = str(ex)
                log.info("handle_op_unsupported", name=op_name, reason=error)
                await self.client.flush()
                await self.send_error(error)
            except Exception as ex:
                result = "error"
                error = error_text(ex)
                log.exception("handle_op_error", name=op_name)
                await self.client.flush()
                await self.send_error(error_text(ex), traces=error_traces(ex))
                if responding:
                    # The client has read part of the response, so the stream is out of step: Nix ends the
                    # session (`daemon.cc:1218`, `:1232`). nixidae/nixidae#1212.
                    break
            finally:
                op_trace.ended(error)
                self.op_trace = NO_OP_TRACE
                self.client.op_trace = NO_OP_TRACE
                self.current_op = None
                elapsed = time.monotonic() - t0
                count, acc = self._op_timing.get(op_num, (0, 0.0))
                self._op_timing[op_num] = (count + 1, acc + elapsed)
                if self._metrics_enabled:
                    key = (op_name, result)
                    series = self._op_metrics.get(key)
                    if series is None:
                        series = metrics.op_series(op_name, result)
                        self._op_metrics[key] = series
                    series.observe(elapsed)

    # ── Dispatch ─────────────────────────────────────────────────────

    async def execute(  # type: ignore[no-overload-impl]
        self,
        request: WireRequest,
    ) -> Any:
        """Execute an operation, falling back to other stores for extensions."""
        if (
            isinstance(request, BuildPathsRequest | BuildPathsWithResultsRequest)
            and request.build_mode == BuildMode.REPAIR
            and self.role < Role.ADMIN
        ):
            # `daemon.cc:554,572`, before `startWork`, so Nix closes the connection.
            raise ClosingError("repairing is not allowed because you are not in 'trusted-users'")
        if isinstance(request, BuildPathsWithResultsRequest | BuildPathsRequest | QueryMissingRequest):
            await self.hold({derived.drv_path for derived in request.derived_paths})
            build = self.service.builds.request(self.role)
            self.request_id = build.request_id
            try:
                if isinstance(request, BuildPathsWithResultsRequest):
                    return await build.build_paths_with_results(request, client=self.client, hold=self.add_temp_roots)
                if isinstance(request, BuildPathsRequest):
                    return await build.build_paths(request, client=self.client, hold=self.add_temp_roots)
                return await build.query_missing(request, client=self.client)
            finally:
                self.request_id = None

        if isinstance(request, QueryActiveBuildsRequest) and self.scheduler is not None:
            return await self.scheduler.query_active_builds(request)

        if isinstance(request, EnsurePathRequest) and await self._pynixd_substitutes():
            return await ensure_path(self.goal_engine, request, self.client, self.add_temp_roots)

        if isinstance(request, QueryValidPathsRequest):
            self._force_substitute_on_destination(request)
            if request.substitute and await self._pynixd_substitutes():
                request = await substitute_paths(self.goal_engine, request, self.client, self.add_temp_roots)

        ability = ABILITY_OF.get(type(request))
        if ability is not None:
            require(self.local_store, ability)

        local_resp: WireResponse | None = None
        try:
            with for_client(self.session):
                local_resp = await self.local_store.execute(request)
            mapped_resp = await self._mapped_output_response(request, local_resp)
            if mapped_resp is not None:
                return mapped_resp
            if local_resp is not None and not (request.is_extension and local_resp.is_not_found):
                return local_resp
        except OpNotImplementedError:
            if not request.is_extension:
                raise

        # Extension not supported by local store or returned not found — try other stores
        for store in self.stores.values():
            if store.store_id == LOCAL_STORE_ID:
                continue  # already tried above
            if request.name not in store.features:
                # Decided from the handshake cache, in the established idiom,
                # not from a send-and-refuse: a store that never advertised
                # the op is skipped before a packet names it. Issue #82.
                log.debug(
                    "extension_op_not_advertised",
                    op=request.name,
                    store_id=store.store_id,
                )
                continue
            try:
                # We don't forward client logs to remote stores for simple queries
                # unless they are builds.
                resp = await store.execute(request)
                if not resp.is_not_found:
                    return resp
            except OpNotImplementedError:
                continue

        # If we got here, none of the backends had a "found" result.
        # Return the local_store result (even if empty) as the final word,
        # unless it wasn't even implemented.
        if local_resp is not None:
            return local_resp

        raise OpNotImplementedError(
            f"Extension operation {type(request).__name__} (op={request.op}) not supported by any configured store",
        )

    async def _mapped_output_response(
        self, request: WireRequest, local_resp: WireResponse | None
    ) -> WireResponse | None:
        # Every read asks the backend the map names, and none answers from the
        # map alone: a backend that lost the path made IsValidPath say "valid"
        # while QueryPathInfo said "not valid", and a client trusting the first
        # failed on the second. A mapping the backend denies is dropped.
        if isinstance(request, QueryPathInfoRequest):
            if local_resp is not None and getattr(local_resp, "valid", False):
                return None
            store = self.store_for_output_path(str(request.path))
            if store is None:
                return None
            resp = await store.execute(request)
            if not getattr(resp, "valid", False):
                self.ctx.forget_output(str(request.path), store)
            return cast("WireResponse", resp)

        if isinstance(request, IsValidPathRequest):
            if local_resp is not None and getattr(local_resp, "valid", False):
                return None
            if not await self.ctx.backend_holds({request.path}):
                return None
            # A constant of the declared type: nothing to coerce or refuse.
            return IsValidPathResponse.fast(valid=True)

        if isinstance(request, QueryValidPathsRequest):
            local_paths = set(getattr(local_resp, "paths", set())) if local_resp is not None else set()
            held = await self.ctx.backend_holds(set(request.paths) - local_paths)
            if not held and local_resp is not None:
                return None
            return QueryValidPathsResponse(paths=local_paths | held)

        return None

    async def _pynixd_substitutes(self) -> bool:
        """Whether pynixd's goals, and not the daemon, substitute for this client (``goals/substitute_paths.py``)."""
        scheduler = self.ctx.scheduler
        queue = scheduler.substitution_queue if scheduler is not None else None
        return await pynixd_substitutes(self.local_store, self.client, queue)

    def store_for_output_path(self, path: str) -> Store | None:
        """Look up the store that produced a given output path."""
        return self.ctx.store_for_output_path(path)

    def _force_substitute_on_destination(self, request: QueryValidPathsRequest) -> None:
        """Rewrite substitute to 1 when the deployment forces it. Issue #54.

        The request is the decoded per-connection object, so rewriting it
        reaches every store the operation then touches, in the serialized
        form each one reads. Internal callers never pass through here: the
        scheduler and the transfer helper call :meth:`store.execute` directly, and
        set the flag themselves. A builder always substitutes the inputs of
        a build (nixidae/nixidae#1074). ``None`` is an old client whose
        protocol predates the flag, and forcing covers it too: the upstream
        reads the field exactly when its version carries it.
        """
        if request.substitute:
            return
        if not self.ctx.settings.force_substitute_on_destination:
            return
        request.substitute = 1
        log.debug(
            "force_substitute_on_destination",
            paths=len(request.paths),
        )

    async def dispatch(self, op_num: int) -> WireResponse | None:
        """Give an operation to its handler, or read its request and :meth:`execute` it."""
        if op_num in BUILDER_ONLY_OPS:
            # `daemon.cc:353`: only a builder's own daemon serves these.
            raise ClosingError(f"invalid operation {op_num}")
        if self.grant is not None:
            self.grant.check_op(op_num)
        # NEW: try new handler registry first
        if handler_cls := HANDLER_REGISTRY.get(op_num):
            response = await handler_cls().handle(self.request_context)
            return cast(
                "WireResponse | None",
                response,
            )

        # NEW: try serde wire registry for handler-less ops
        if wire_cls := WIRE_REGISTRY.get(op_num):
            req = await read_request(wire_cls, self.read_context)
            executed: WireResponse | None = await self.execute(req)
            return executed

        log.warning("unhandled_op", op_num=op_num)
        await self.send_error(f"Unhandled operation: {op_num}")
        return None

    # ── Store database reads ─────────────────────────────────────────

    def _open_sync_reader(self) -> None:
        """Give this session its own read-only store-DB connection.

        One connection for each client, so a slow query of one session cannot
        wait behind the query of another, and the read then runs on the event
        loop without a thread hop. :class:`SyncReader` has the measurement. A store
        with no readable database gives ``None``, and every read uses the pooled
        connection.
        """
        if self._sync_reader_ready:
            return
        self._sync_reader_ready = True
        db = self.local_store.db
        if db is None:
            return
        self.client.sync_reader = db.sync_reader()

    def _close_sync_reader(self) -> None:
        reader = self.client.sync_reader
        if reader is not None:
            reader.close()
            self.client.sync_reader = None

    # ── Temporary roots ──────────────────────────────────────────────

    @property
    def holds_roots(self) -> bool:
        """Whether this session added a temporary root: a controller holding built outputs here does."""
        return self._temp_roots is not None

    def _session_roots(self) -> TempRoots:
        if self._temp_roots is None:
            # The state directory of the store that pynixd serves, which is
            # `<root>/nix/var/nix` for a chroot store and `NIX_STATE_DIR` for
            # a relocated one. `StoreLayout` answers both. Issue nixidae/nixidae#215.
            self._temp_roots = self.local_store.root_writer.session(read_only=self.local_store.layout.read_only)
        return self._temp_roots

    @property
    def temp_roots_names(self) -> list[str]:
        """This session's files under ``temproots``: of the roots it added, and of the paths it named (:meth:`hold`)."""
        own = None if self._temp_roots is None else self._temp_roots.path.name
        return [name for name in (own, self.local_store.holds_file(self.session)) if name is not None]

    async def hold(self, paths: Collection[str]) -> None:
        """Keep *paths*, which the client named, from every collection until it disconnects (:mod:`pynixd_store.asked`)."""
        await self.local_store.hold(paths, self.session)

    async def root_held_paths(self) -> None:
        """Write what this session was told of (:mod:`pynixd_store.asked`) to its roots file.

        The hold ends with this process's session, and a hand-over gives the successor that one file.
        """
        held = self.local_store.held_by(self.session)
        new = held - self._rooted
        if new:
            await self.add_temp_roots([StorePath(path) for path in new])
            self._rooted = held

    async def add_temp_roots(self, paths: Collection[StorePath]) -> None:
        """:meth:`add_temp_root` for many paths, in one job of the store's root writer (:meth:`TempRoots.add_many`)."""
        if await self._session_roots().add_many(paths):
            return
        for path in paths:
            await self.add_temp_root(path)

    async def add_temp_root(self, path: str | StorePath) -> None:
        """Hold *path* against the collector until this client goes away.

        pynixd writes the root itself, in the ``temproots`` directory of the
        store. It used to forward the operation to the upstream daemon, and
        the root then belonged to a pooled connection rather than to the
        client that asked for it. Issue #20, and ``temp_roots.py`` for how the
        file works.
        """
        if await self._session_roots().add(path):
            return
        # NIX-DEVIATION (#27): Nix fails `AddTempRoot` when it cannot write
        # its roots file (`gc.cc:84-143`). An unprivileged pynixd always
        # would, and `nix build` asks for a root on every derivation, so
        # pynixd gives the root to the daemon instead. That root lives as
        # long as the pooled connection, not the session. Reverse it if
        # pynixd ever runs only where it can write the state directory.
        # nixidae/nixidae#1007.
        await self.local_store.add_temp_root(StorePath(str(path)))

    # ── Helpers ───────────────────────────────────────────────────────

    async def _linger_before_close(self) -> None:
        """Read what the client still sends, so it reads the error before the session closes.

        NIX-DEVIATION (#27): a request Nix refuses before ``startWork`` (``daemon.cc:1113``) ends the worker with the
        rest of the request unread, such as AddToStoreNar's NAR. A client that is still writing the NAR blocks once
        the socket buffer is full, and when the worker exits its write fails and it never reads the error; it reads
        it only if the error arrives before its next frame (``FramedSink``, ``remote-store.cc:849``). pynixd drops what
        the client sends until it closes, at most :data:`CLOSING_LINGER_SECONDS`, so the client reads why whatever the
        timing. ``test_add_to_store_import.py::test_a_refused_upload_larger_than_a_socket_buffer_says_why`` measures
        it. Reverse it if a client must see the close at once.
        """
        with anyio.move_on_after(CLOSING_LINGER_SECONDS), contextlib.suppress(ConnectionError, EOFError):
            dropped = await self.r.discard_until_eof()
            log.debug("closing_dropped_input", bytes=dropped)

    async def send_error(self, msg: str, traces: Sequence[str] = ()) -> None:
        """Send a STDERR_ERROR to the client, with Nix's trace lines outermost first."""
        await self.client.send(
            LogError(
                type="Error",
                level=Verbosity.ERROR,
                name="Error",
                msg=msg,
                have_pos=0,
                traces=[TraceLine(pos=0, hint=hint) for hint in traces],
            )
        )
        await self.client.flush()
