"""DaemonStore — talks to a Nix daemon over the wire protocol."""

from __future__ import annotations

import contextlib
import functools
import math
import time
from typing import TYPE_CHECKING, Any, Final

import anyio
import structlog

from nix_daemon_protocol import (
    IsValidPathRequest,
    QueryDerivationOutputMapRequest,
    QueryPathFromHashPartRequest,
    QueryPathInfoRequest,
    QueryReferrersRequest,
    QueryValidPathsRequest,
)
from nix_daemon_protocol.build_result import DUMMY_DRV_HASH
from nix_daemon_protocol.store_dir import store_dir, store_prefix
from nix_daemon_protocol.unkeyed_realisation import UnkeyedRealisation
from nix_daemon_protocol.wire_ops import WireRequest
from pynixd_store.drv_parser import parse_store_drv
from pynixd_store.hintfmt import magenta

from .. import metrics, wire
from .._lazy import ssh_errors
from ..connection import Connection
from ..constants import HANDSHAKE_TIMEOUT, STORE_START_LIMIT
from ..daemon_extensions import DELTA_ZSTD_FEATURE
from ..exceptions import BackendError, PynixdError, StoreUnreachable, error_text
from ..nar import NarRegular, parse_nar
from ..serde import (
    AddDeltaFilesRequest,
    AddToStoreRequest,
    DeltaCodec,
    DrvOutput,
    QueryDeltaManifestRequest,
    QueryDeltaMissingRequest,
    QueryRealisationResponse,
    ReadDeltaFilesRequest,
    Realisation,
    StorePath,
)
from ..session import current, detached
from ..system_features import KNOWN_FEATURES, PROBE_SYSTEMS
from ..terms import TERM_FEATURES
from ..unix_socket import open_unix_connection
from .abilities import GcStore, LogStore, OptimiseStore, SignatureStore, VerifyStore
from .daemon_writes import DaemonWrites
from .pool import ConnectionPool
from .probe import (
    ACCEPTED,
    PROBE_CONCURRENCY,
    PROVEN_MATRIX,
    advertised_matrix,
    probe_features,
    probe_request,
    probe_systems,
    refusal,
)
from .scheduled import ProbeAttempt, ProbeState, ScheduledStore
from .silence import SilenceWatch
from .wire_methods import WireBuilds, WireIndex, WireWrites

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Iterable, Iterator, Set as AbstractSet
    from contextlib import AbstractAsyncContextManager
    from pathlib import Path

    from nix_daemon_protocol.context import LogSink
    from nix_daemon_protocol.signature import Signature
    from pynixd_store.drv_parser import Derivation
    from pynixd_store.store_path import StorePath

    from ..config import StoreSpecBase
    from ..serde import SetOptionsRequest
    from .abilities import Root

log = structlog.get_logger(__name__)

_BOUNDED_READS = (
    IsValidPathRequest,
    QueryPathInfoRequest,
    QueryValidPathsRequest,
    QueryReferrersRequest,
    QueryPathFromHashPartRequest,
    QueryDerivationOutputMapRequest,
)
"""Reads of the store database that take no lock, so :attr:`read_timeout` bounds
them. A GC, a build and anything behind the GC lock stay unbounded: the
daemon can be silent for a long time and still be right (#93).

The bound covers the whole read, except for a ``QueryValidPaths`` with
:attr:`substitute` set. That one downloads before it answers (``substitutePaths``
at ``daemon.cc:347``), for as long as the closure takes, and the daemon
reports progress all the way. So the bound covers its silence instead.
nixidae/nixidae#1074."""


def _downloads(request: object) -> bool:
    return isinstance(request, QueryValidPathsRequest) and bool(request.substitute)


async def _until_silent[T](conn: Connection, call: Callable[[], Awaitable[T]], limit: float) -> T:
    """Answer *call*, or raise TimeoutError once *conn* has read nothing for *limit* seconds."""
    started = time.monotonic()
    try:
        async with anyio.create_task_group() as tg:

            async def watch() -> None:
                # Silence is the absence of reads, so nothing can be awaited for it.
                while (left := max(started, conn.r.last_read_at) + limit - time.monotonic()) > 0:
                    await anyio.sleep(left)
                tg.cancel_scope.cancel()

            tg.start_soon(watch)
            try:
                return await call()
            finally:
                tg.cancel_scope.cancel()
    except BaseExceptionGroup as group:
        # The watcher never raises: the one error is the call's, and a caller
        # matches it by its class.
        if len(group.exceptions) == 1:
            raise group.exceptions[0] from None
        raise
    raise TimeoutError


SSHD_DEFAULT_MAX_SESSIONS: Final[int] = 10
"""``MaxSessions`` in ``sshd_config(5)``, which a client cannot read.

It counts "open shell, login or subsystem sessions permitted per network
connection", and the same page says setting it to 0 "will prevent all shell,
login and subsystem sessions **while still permitting forwarding**". So a
forwarded channel does not count against it and a session channel does. That
is why :class:`SSHSubprocessStore` and :class:`SSHSocketStore` take different bounds."""

# **The asyncssh half is read at the moment of the `except`, and not here.**
# A `try: import asyncssh` at module level loads the library for every store,
# and a Unix-socket daemon opens no SSH connection. `ssh_errors` answers with
# an empty tuple until something imports asyncssh, which is exact: no error of
# that library can be in flight before the library is there. Issue #30.
_TRANSPORT_ERRORS: tuple[type[BaseException], ...] = (
    ConnectionError,
    EOFError,
    OSError,
    TimeoutError,
)


def _refusal_with_builder_output(resp: Any) -> str:
    """Why a store refused a probe, with what its builder said; the daemon's response buffers the builder's output."""
    return refusal(resp.result.error_msg, resp.result.status, getattr(resp.logs, "messages", []))


def answer_in_both_shapes(response: QueryRealisationResponse, request: Any) -> QueryRealisationResponse:
    """Fill whichever shape of a QueryRealisation answer the store left empty."""
    if response.realisations and response.realisation is None:
        first = response.realisations[0]
        return response.model_copy(
            update={
                "present": 1,
                "realisation": UnkeyedRealisation(
                    out_path=StorePath(str(first.out_path)).with_store_prefix(), signatures=set(first.signatures)
                ),
            },
        )
    if response.realisation is not None and not response.realisations:
        drv_output = getattr(request, "drv_output", None)
        keyed = getattr(request, "keyed_drv_output", None)
        if not drv_output and keyed is not None:
            drv_output = DrvOutput(drv_hash=DUMMY_DRV_HASH, output_name=keyed.output_name)
        if drv_output:
            return response.model_copy(
                update={
                    "realisations": [
                        Realisation(
                            id=DrvOutput(str(drv_output)),
                            out_path=StorePath(str(response.realisation.out_path).removeprefix(store_prefix())),
                            signatures=sorted(response.realisation.signatures),
                        )
                    ],
                },
            )
    return response


def for_the_session(call: Callable[..., Awaitable[Any]]) -> Callable[..., Awaitable[Any]]:
    """*call*, a :meth:`Connection.call`, with the running session's client: its options, its trace context, its log."""
    client = current().client
    if client is None:
        return call
    return functools.partial(call, sink=client, traceparent=client.traceparent, options=client.options)


class DaemonStore(
    ScheduledStore,
    WireWrites,
    WireIndex,
    WireBuilds,
    GcStore,
    LogStore,
    SignatureStore,
    VerifyStore,
    OptimiseStore,
):
    """Store that communicates with a Nix daemon via the wire protocol.

    Adds connection pooling, protocol probing and reconnect logic to what
    :class:`ScheduledStore` knows of a store.
    """

    runs_daemon = True
    adopts_proof = False
    """Whether a handshake that names :data:`PROVEN_MATRIX` replaces this store's matrix on each connection."""
    watches_silence = True
    """Whether a pooled connection on which this store falls silent is cut (:class:`~pynixd.store.silence.SilenceWatch`)."""
    handshake_limit: float = HANDSHAKE_TIMEOUT
    """Seconds for a new connection from the end of the login to the end of Nix's handshake (:meth:`handshake_deadline`)."""

    def adopted(self, proof: dict[str, set[str]]) -> dict[str, set[str]]:
        """The matrix this store takes from the matrix its answerer proved."""
        return proof

    def __init__(self, spec: StoreSpecBase) -> None:
        """Initialize daemon store with pool, probing state, circuit breaker, and reconnect loop."""
        super().__init__(spec)
        self.idle_ttl = spec.idle_ttl
        self.max_lifetime = spec.max_lifetime
        self.read_timeout = spec.read_timeout
        self.conn_counter = 0
        self._names_its_matrix = False
        """Whether :attr:`feature_matrix` came from the store's handshake, not from the settings or probe builds."""
        self.holds_open = 0
        """Connections from :meth:`open_hold` not closed yet."""

        build_slots, transfer_slots = self._pool_sizes(spec)
        self.build_pool, self.transfer_pool = (
            ConnectionPool(
                store_id=self.store_id,
                factory=self._create_conn_with_counter,
                background=self._background,
                idle_ttl=self.idle_ttl,
                max_lifetime=self.max_lifetime,
                max_connections=slots,
                on_connection_created=self._on_connection_created,
                on_pool_empty=self._on_a_pool_empty,
                lane=lane,
                reuse=lane != "build",
            )
            for lane, slots in (("build", build_slots), ("transfer", transfer_slots))
        )
        self._watch: anyio.CancelScope | None = None
        self.reconnect_enabled = spec.reconnect
        self.reconnect_min_delay = spec.reconnect_min_delay
        self.reconnect_max_delay = spec.reconnect_max_delay
        self._reconnect_scope: anyio.CancelScope | None = None
        self._reconnect_trigger = anyio.Event()
        self._reconnect_now = anyio.Event()
        self._reconnect_delay = self.reconnect_min_delay
        self.reach_failed_at = 0.0
        """When the last reconnect that failed started, as :func:`time.monotonic`; 0 before any failed."""

    def reach_soon(self) -> None:
        """Reconnect now, past the reconnect delay: a build's wait for this store ends, and only a reconnect
        that starts after its end may fail the store for it. nixidae/nixidae#1901."""
        self._reconnect_trigger.set()
        self._reconnect_now.set()

    @contextlib.contextmanager
    def handshake_deadline(self, *, starts: bool = True) -> Iterator[anyio.CancelScope]:
        """The limit of one new connection: :exc:`StoreUnreachable` when the body outlasts :attr:`handshake_limit`.

        With *starts* false the clock waits for the caller: an SSH store starts it when its login has ended
        (:meth:`start_handshake_clock`), so the wait for the dial and its backoff stay outside. A cancel, not
        :func:`anyio.fail_after`: its :exc:`TimeoutError` is an :exc:`OSError`, and an SSH store closes the whole
        transport, with every build on it, for an :exc:`OSError` on a channel.
        """
        scope = anyio.CancelScope()
        if starts:
            self.start_handshake_clock(scope)
        with scope:
            yield scope
        if scope.cancelled_caught:
            raise StoreUnreachable(
                f"pynixd: store {self.store_id} did not finish the Nix handshake within {self.handshake_limit:g} s"
            )

    async def dial_limit(self) -> float:
        """Seconds the dial and login of a new connection may take before :attr:`handshake_limit` starts; 0 here."""
        return 0.0

    def start_handshake_clock(self, scope: anyio.CancelScope) -> None:
        """Give *scope*, from :meth:`handshake_deadline`, its deadline from now."""
        scope.deadline = anyio.current_time() + self.handshake_limit

    async def unix_conn(
        self, socket_path: Path, *, store_path: Path | None = None, delegates: bool = True
    ) -> Connection:
        """A connection to a daemon's Unix socket, handshake done, within :attr:`handshake_limit`; closed on failure."""
        conn_id = f"{self.store_id}-{self.conn_counter}"
        log.debug("connecting_daemon_socket", socket_path=str(socket_path), conn_id=conn_id)
        with self.handshake_deadline():
            link = await open_unix_connection(socket_path)
            conn = Connection(
                wire.UnixNixReader(link, identifier=conn_id),
                wire.UnixNixWriter(link, identifier=conn_id),
                conn_id,
                store_path=store_path,
                store_id=self.store_id,
                delegates=delegates,
            )
            try:
                await conn.connect()
            except BaseException:
                with anyio.CancelScope(shield=True), anyio.move_on_after(10):
                    await conn.close()
                raise
        return conn

    @property
    def daemon_client(self) -> DaemonStore:
        return self

    @property
    def local_builder(self) -> DaemonStore:
        return self

    # ── Connection pool ─────────────────────────────────────────────

    @property
    def pools(self) -> tuple[ConnectionPool, ConnectionPool]:
        return self.build_pool, self.transfer_pool

    @property
    def in_flight(self) -> int:
        """Number of currently active connections."""
        return sum(pool.active_connections for pool in self.pools)

    def build_conn(self, options: SetOptionsRequest | None = None) -> AbstractAsyncContextManager[Connection]:
        """Acquire a connection for build operations."""
        return self.build_pool.acquire("build", options)

    def transfer_conn(self, options: SetOptionsRequest | None = None) -> AbstractAsyncContextManager[Connection]:
        """Acquire a connection for transfer operations."""
        return self.transfer_pool.acquire("transfer", options)

    async def retire_idle_connections(self) -> int:
        """Close each pooled connection that nobody uses, and release its roots."""
        return sum([await pool.retire_idle() for pool in self.pools])

    async def _on_a_pool_empty(self) -> None:
        """:meth:`_on_pool_empty`, once both pools are empty and no hold is open: they share one transport."""
        if not self.holds_open and all(
            not (pool.active_connections or pool.idle_conns or pool.all_conns) for pool in self.pools
        ):
            await self._on_pool_empty()

    async def open_hold(self) -> Connection:
        """A connection outside the pools; the transport stays while it is open (an SSH store drops it otherwise)."""
        conn = await self._create_conn_with_counter()
        self.holds_open += 1
        conn.on_close = self._hold_closed
        return conn

    def _hold_closed(self, _conn: Connection | None = None) -> None:
        """A hold closed: the transport goes too when nothing else uses it."""
        self.holds_open -= 1
        if self._background.open:
            self._background.spawn(self._on_a_pool_empty)

    async def add_text_to_store(
        self, name: str, text: bytes, references: AbstractSet[str], *, root: Root | None = None
    ) -> str:
        """Put a text file in the store of the daemon, and answer the path it took.

        ``AddToStore`` with ``text:sha256`` is what ``Store::addTextToStore`` of Nix
        sends. The ingestion method is flat, so the framed body is the file
        itself and not a NAR, at ``daemon.cc:436``.

        The daemon computes the path. pynixd could compute it as well, and
        then two implementations of one formula would have to agree; the
        answer of the daemon is the path that the daemon will read.
        """
        request = AddToStoreRequest(
            path_name=name,
            cam="text:sha256",
            references={StorePath(path=str(ref)) for ref in references},
            repair=False,
        )
        await self.probe()
        async with self.transfer_conn() as conn:
            response = await conn.call_with_payload(request, text)
            info = response.info
            if root is not None:
                # The daemon's own root goes with this connection.
                await root(str(info.path))
        self.add_path_info(info)
        return str(info.path)

    async def answer_handshake(self) -> None:
        """Open one new session outside the pools, take what the daemon names in its handshake, and close it.

        This raises when the daemon does not answer. Outside the pools: calls that hang may hold every place there.
        """
        conn = await self.open_hold()
        try:
            self._on_connection_created(conn)
        finally:
            with anyio.CancelScope(shield=True), anyio.move_on_after(10):
                await conn.close()

    async def _create_conn_with_counter(self) -> Connection:
        """A new connection. The one place that counts whether one succeeded, so each failure counts once."""
        self.conn_counter += 1
        try:
            conn = await self.create_conn()
        except Exception as e:
            # Each one, a daemon that speaks another protocol too: no request can reach the store.
            self.record_failure()
            if isinstance(e, StoreUnreachable) or not isinstance(e, _TRANSPORT_ERRORS + ssh_errors()):
                raise
            raise StoreUnreachable(f"{type(e).__name__}: {e}") from e
        self.record_success()
        if self.watches_silence and self._watch is None and self._background.open:
            self._watch = self._background.spawn(self._watch_silence)
        return conn

    async def _watch_silence(self) -> None:
        try:
            await SilenceWatch(self).run()
        finally:
            self._watch = None

    # ── Reconnect loop ──────────────────────────────────────────────

    def _schedule_reconnect(self) -> None:
        if self._reconnect_scope is not None:
            self._reconnect_trigger.set()

    def _start_reconnect_loop(self) -> None:
        if not self.reconnect_enabled:
            return
        if self._reconnect_scope is None:
            self._reconnect_scope = self._background.spawn(self._reconnect_loop)

    def _stop_reconnect_loop(self) -> None:
        if self._reconnect_scope is not None:
            self._reconnect_scope.cancel()
            self._reconnect_scope = None

    async def _do_reconnect(self) -> None:
        for pool in self.pools:
            await pool.renew()
        before, attempt = self.probe_attempt, ProbeAttempt()
        self.probe_attempt = attempt
        before.supersede()
        await self._run_probe(attempt, STORE_START_LIMIT)

    async def _reconnect_loop(self) -> None:
        while True:
            await self._reconnect_trigger.wait()
            self._reconnect_trigger = anyio.Event()

            while True:
                with anyio.move_on_after(self._reconnect_delay):
                    await self._reconnect_now.wait()
                self._reconnect_now = anyio.Event()
                # This try answers every failure up to now, those of the tries before it too.
                self._reconnect_trigger = anyio.Event()

                started = time.monotonic()
                try:
                    await self._do_reconnect()
                except _TRANSPORT_ERRORS + ssh_errors():
                    self.reach_failed_at = started
                    self._reconnect_delay = min(self._reconnect_delay * 2, self.reconnect_max_delay)
                    log.warning("store_reconnect_failed", store_id=self.store_id, next_retry=self._reconnect_delay)
                    continue
                except anyio.get_cancelled_exc_class():
                    raise
                except Exception:
                    log.exception("store_reconnect_unexpected_error", store_id=self.store_id)
                    self.reach_failed_at = started
                    self._reconnect_delay = min(self._reconnect_delay * 2, self.reconnect_max_delay)
                    continue
                else:
                    self._reconnect_delay = self.reconnect_min_delay
                    if not self.is_healthy:
                        # The handshake cures no silence, so a build whose wait has ended stops waiting.
                        self.reach_failed_at = started
                    log.info("store_reconnected", store_id=self.store_id)
                    if self._on_reconnect:
                        await self._on_reconnect()
                    break

    # ── Lifecycle ───────────────────────────────────────────────────

    async def start(self, sync_paths: bool = True) -> None:
        await super().start(sync_paths)
        self._start_reconnect_loop()

    async def close(self) -> None:
        self._stop_reconnect_loop()
        await super().close()
        for pool in self.pools:
            await pool.close()

    # ── Execution ───────────────────────────────────────────────────

    async def call(
        self,
        request: WireRequest,
        suppress_last: bool = False,
        raise_on_error: bool = False,
        skip_probe: bool = False,
        keep_logs: bool = False,
        sink: LogSink | None = None,
    ) -> Any:
        """Send a wire request over a pooled connection. *sink* gets the log lines in place of the session's client."""
        if not skip_probe:
            await self.probe()

        is_build = not request.forward
        pool = self.build_conn if is_build else self.transfer_conn
        client = current().client
        options = client.options if client is not None else None
        bound = self.read_timeout if isinstance(request, _BOUNDED_READS) else math.inf
        asked: tuple[Connection, float] | None = None

        try:
            with anyio.fail_after(bound) as whole_read:
                async with pool(options) as conn:
                    asked = conn, time.monotonic()
                    call = functools.partial(
                        for_the_session(conn.call),
                        request,
                        suppress_last=suppress_last,
                        raise_on_error=raise_on_error,
                        keep_logs=keep_logs,
                    )
                    if sink is not None:
                        call = functools.partial(call, sink=sink)
                    if _downloads(request):
                        whole_read.deadline = math.inf
                        answer = await _until_silent(conn, call, bound)
                    else:
                        answer = await call()
                    if bound < math.inf:
                        self.record_answer()
                    return answer
        except TimeoutError:
            # The connection left through an exception, so the pool drops it.
            # With no connection, the time went into the wait for a place in the pool, which says nothing here.
            # The answer to the client's options, which go before the read, is no answer to the read.
            if asked is not None and asked[0].r.last_read_at <= max(asked[1], asked[0].asked_at):
                self.record_silence(bound)
            metrics.UPSTREAM_READ_TIMEOUTS.labels(store_id=self.store_id).inc()
            of_silence = " of silence" if _downloads(request) else ""
            raise BackendError(
                f"pynixd: store {self.store_id} did not answer {type(request).__name__} within {bound:g} s{of_silence}"
            ) from None
        except StoreUnreachable:
            # The new connection counted it.
            raise
        except _TRANSPORT_ERRORS + ssh_errors():
            self.record_failure()
            raise

    async def execute(
        self,
        request: WireRequest,
        suppress_last: bool = False,
        skip_probe: bool = False,
        mark: bool = True,
    ) -> Any:
        """Execute an operation, dispatching to a registered executor or falling back to call().

        *mark* is accepted and ignored here: only a store with an engine records
        reference observations, so planning queries pass ``mark=False``
        uniformly instead of branching on the store class. Issue #65.
        """
        if not skip_probe:
            await self.probe()

        if method_name := self._executors.get(request.op):
            fn = getattr(self, method_name)
            if result := await fn(request, suppress_last=suppress_last):
                return result

        return await self.call(request, suppress_last=suppress_last)

    # ── Probing ─────────────────────────────────────────────────────

    async def _on_pool_empty(self) -> None:
        """Release whatever this store holds under the pool. Nothing, by default.

        A store whose connections ride on a transport of its own overrides
        this. :class:`SSHStore` does: its :mod:`asyncssh` connection outlives every
        channel, and holding it open keeps a builder that starts on demand
        awake for as long as pynixd runs.
        """
        return None

    def _on_connection_created(self, conn: Connection) -> None:
        self.version = conn.version
        self.nix_version = conn.nix_version
        self._features = conn.features

        fm = advertised_matrix(conn.features)
        if self.adopts_proof and PROVEN_MATRIX in conn.features:
            self._feature_matrix = self.adopted(fm)
            self.probe_attempt.end(ProbeState.PROBED)
            log.info(
                "store_adopted_proof",
                store_id=self.store_id,
                feature_matrix={k: sorted(v) for k, v in self._feature_matrix.items()},
            )
        elif self._feature_matrix is None:
            if fm:
                self._feature_matrix = fm
                self._names_its_matrix = True
                self.probe_attempt.end(ProbeState.PROBED)
                log.info(
                    "store_probed_via_handshake",
                    store_id=self.store_id,
                    systems=sorted(fm.keys()),
                    feature_matrix={k: sorted(v) for k, v in fm.items()},
                )
        else:
            if self._names_its_matrix and fm:
                # A probe takes what the store names now: a build for a system it lost fails there. Any other
                # connection only adds: a pynixd that has just started names less until its own stores are up.
                known = {} if self.probe_attempt.state == ProbeState.PROBING else self._feature_matrix
                self._feature_matrix = {s: known.get(s, set()) | fm.get(s, set()) for s in known.keys() | fm.keys()}
                self.probe_attempt.end(ProbeState.PROBED)
            # The settings name the systems and features of this store. Whether it holds a term, only the store can say.
            self._feature_matrix = {
                system: (features - TERM_FEATURES) | (fm.get(system, set()) & TERM_FEATURES)
                for system, features in self._feature_matrix.items()
            }

    async def probe(self) -> None:
        """Ensure the store has been probed: probe it, or wait for the attempt that runs.

        :exc:`StoreUnreachable` when that attempt failed. The next caller tries again.
        """
        while (attempt := self.probe_attempt).state != ProbeState.PROBED:
            if attempt.state == ProbeState.PROBING:
                await attempt.ended.wait()
                if attempt.failure:
                    raise StoreUnreachable(f"pynixd: store {self.store_id} could not be probed: {attempt.failure}")
                continue
            if attempt.state == ProbeState.FAILED:
                attempt = self.probe_attempt = ProbeAttempt()
            await self._run_probe(attempt)

    async def _run_probe(self, attempt: ProbeAttempt, builds_limit: float = math.inf) -> None:
        """Probe the store as *attempt*, which ends whatever happens here. *builds_limit* bounds the probe builds."""
        attempt.state = ProbeState.PROBING
        attempt.scope = anyio.CancelScope()
        # The transport stays between the handshake and the probe builds: a builder that starts on demand may stop
        # when its last connection closes.
        self.holds_open += 1
        try:
            with attempt.scope:
                # Its own limits bound it: the login's and the handshake's.
                await self.answer_handshake()
                if attempt.state != ProbeState.PROBED and self._probe:
                    with anyio.move_on_after(builds_limit) as limit:
                        await self._probe_with_builds()
                    if limit.cancelled_caught:
                        raise StoreUnreachable(
                            f"pynixd: store {self.store_id} did not finish the probe builds within {builds_limit:g} s"
                        )
                attempt.end(ProbeState.PROBED)
        except Exception as error:
            attempt.end(ProbeState.FAILED, error_text(error))
            raise
        finally:
            # Nothing after this ends it when the asker was cancelled.
            attempt.end(ProbeState.FAILED)
            self._hold_closed()

    async def _probe_with_builds(self) -> None:
        """Learn the feature matrix from one small build per system and feature."""
        existing_systems = set(self._feature_matrix.keys()) if self._feature_matrix else set()
        existing_features: set[str] = set()
        if self._feature_matrix:
            for feats in self._feature_matrix.values():
                existing_features.update(feats)

        candidate_systems = existing_systems or set(PROBE_SYSTEMS)
        if not existing_systems:
            self.asked_systems = PROBE_SYSTEMS
        candidate_features = existing_features or set(KNOWN_FEATURES)
        # Before the builds: a probe that waits for build slots is silent
        # until `systems_probed` otherwise (#58).
        log.info(
            "store_probing",
            store_id=self.store_id,
            systems=sorted(candidate_systems),
            features=sorted(candidate_features),
        )

        # One limiter for both halves, because they run one after the other.
        # Built here and not in `__init__`: `anyio.CapacityLimiter` reads the
        # running backend with sniffio at construction, and `__init__` is sync.
        limiter = anyio.CapacityLimiter(PROBE_CONCURRENCY)

        systems = await self._probe_systems(candidate_systems, limiter)
        self._feature_matrix = await self._probe_features(systems, candidate_features, limiter)

        log.info(
            "store_probed",
            store_id=self.store_id,
            systems=sorted(self._feature_matrix.keys()) if self._feature_matrix else [],
            feature_matrix={k: sorted(v) for k, v in (self._feature_matrix or {}).items()},
        )

    async def _probe_systems(self, candidates: set[str], limiter: anyio.CapacityLimiter) -> set[str]:
        return await probe_systems(str(self.store_id), self._send_probe, candidates, limiter)

    async def _probe_features(
        self,
        systems: set[str],
        system_features: set[str],
        limiter: anyio.CapacityLimiter,
    ) -> dict[str, set[str]]:
        self._feature_matrix = await probe_features(
            str(self.store_id), self._send_probe, systems, (system_features or set()) | KNOWN_FEATURES, limiter
        )
        return self._feature_matrix

    async def _send_probe(
        self,
        name: str,
        system: str,
        required_features: str,
        args: list[str],
        extra_env: dict[str, str] | None = None,
    ) -> tuple[str, bool, str]:
        """The probe's name, whether the store took it, and why it did not.

        The third part is empty when the store took it. It carries the
        daemon's own message otherwise, so that a caller can say why a store
        probed to nothing without a reader turning on debug logging.
        """
        request = probe_request(name, system, required_features, args, extra_env)
        try:
            # The store's own question, asked inside whichever operation found the store unprobed.
            with detached():
                resp = await self.call(request, skip_probe=True, keep_logs=True)
            accepted = resp.result.status in ACCEPTED
            if accepted:
                log.debug("probe_accepted", store_id=self.store_id, probe=name)
                reason = ""
            else:
                reason = _refusal_with_builder_output(resp)
                log.debug(
                    "probe_denied",
                    store_id=self.store_id,
                    probe=name,
                    status=resp.result.status,
                    error_msg=resp.result.error_msg,
                )
        except (BackendError, OSError, ConnectionError) as e:
            log.debug("probe_exception", store_id=self.store_id, probe=name, error=str(e))
            return name, False, str(e)
        else:
            return name, accepted, reason

    # ── Standard operations ──────────────────────────────────────────

    async def op_is_valid_path(self, request: Any, suppress_last: bool = False) -> Any:
        """IsValidPath (op 1) — delegate to daemon."""
        return await self.call(request, suppress_last=suppress_last)

    async def op_query_referrers(self, request: Any, suppress_last: bool = False) -> Any:
        """QueryReferrers (op 6) — delegate to daemon."""
        return await self.call(request, suppress_last=suppress_last)

    async def op_add_to_store(self, request: Any, suppress_last: bool = False) -> Any:
        """AddToStore (op 7) — delegate to daemon."""
        return await self.call(request, suppress_last=suppress_last)

    async def op_build_paths(self, request: Any, suppress_last: bool = False) -> Any:
        """BuildPaths (op 9) — delegate to daemon."""
        return await self.call(request, suppress_last=suppress_last)

    async def op_ensure_path(self, request: Any, suppress_last: bool = False) -> Any:
        """EnsurePath (op 10) — delegate to daemon."""
        return await self.call(request, suppress_last=suppress_last)

    async def op_add_temp_root(self, request: Any, suppress_last: bool = False) -> Any:
        """AddTempRoot (op 11) — delegate to daemon."""
        return await self.call(request, suppress_last=suppress_last)

    async def op_add_indirect_root(self, request: Any, suppress_last: bool = False) -> Any:
        """AddIndirectRoot (op 12) — delegate to daemon."""
        return await self.call(request, suppress_last=suppress_last)

    async def op_find_roots(self, request: Any, suppress_last: bool = False) -> Any:
        """FindRoots (op 14) — delegate to daemon.

        The idle connections go first, for the reason that
        :meth:`retire_idle_connections` gives: each one keeps a worker of the daemon
        alive, and that worker holds a temporary root for every path that it
        took. ``nix-store -q --roots`` reads those roots and prints ``{temp:NNN}``
        beside the root that the client really made. ``gc.sh:16`` of the
        functional tests of Nix compares that output with one line.
        """
        await self.retire_idle_connections()
        return await self.call(request, suppress_last=suppress_last)

    async def op_set_options(self, request: Any, suppress_last: bool = False) -> Any:
        """SetOptions (op 19) — delegate to daemon."""
        return await self.call(request, suppress_last=suppress_last)

    async def op_collect_garbage(self, request: Any, suppress_last: bool = False) -> Any:
        """CollectGarbage (op 20) — delegate to daemon, and forget what it deleted.

        A collected path stays in :attr:`path_info_cache` for 300 s, and
        ``QueryPathInfo`` answers ``valid=True`` from it. Deletion is the only
        daemon-mediated write that nothing invalidated: ``nix store delete``
        is this operation with :attr:`DELETE_SPECIFIC`, and ``nix-collect-garbage``
        is it with :attr:`DELETE_DEAD`. The response names every deleted path, so
        each one is forgotten individually rather than clearing the cache
        that the live paths still use.
        """
        response = await self.call(request, suppress_last=suppress_last)
        for path in response.paths_deleted:
            self.forget_path_info(path)
        return response

    async def op_query_all_valid_paths(self, request: Any, suppress_last: bool = False) -> Any:
        """QueryAllValidPaths (op 23) — delegate to daemon."""
        return await self.call(request, suppress_last=suppress_last)

    async def op_query_path_info(self, request: Any, suppress_last: bool = False) -> Any:
        """QueryPathInfo (op 26) — delegate to daemon."""
        return await self.call(request, suppress_last=suppress_last)

    async def op_query_path_from_hash_part(self, request: Any, suppress_last: bool = False) -> Any:
        """QueryPathFromHashPart (op 29) — delegate to daemon."""
        return await self.call(request, suppress_last=suppress_last)

    async def op_query_valid_paths(self, request: Any, suppress_last: bool = False) -> Any:
        """QueryValidPaths (op 31) — delegate to daemon."""
        return await self.call(request, suppress_last=suppress_last)

    async def op_query_substitutable_paths(self, request: Any, suppress_last: bool = False) -> Any:
        """QuerySubstitutablePaths (op 32) — delegate to daemon."""
        return await self.call(request, suppress_last=suppress_last)

    async def op_query_valid_derivers(self, request: Any, suppress_last: bool = False) -> Any:
        """QueryValidDerivers (op 33) — delegate to daemon."""
        return await self.call(request, suppress_last=suppress_last)

    async def op_optimise_store(self, request: Any, suppress_last: bool = False) -> Any:
        """OptimiseStore (op 34) — delegate to daemon."""
        return await self.call(request, suppress_last=suppress_last)

    async def op_verify_store(self, request: Any, suppress_last: bool = False) -> Any:
        """VerifyStore (op 35) — delegate to daemon."""
        return await self.call(request, suppress_last=suppress_last)

    async def op_build_derivation(self, request: Any, suppress_last: bool = False) -> Any:
        """BuildDerivation (op 36) — delegate to daemon."""
        return await self.call(request, suppress_last=suppress_last)

    async def op_add_signatures(self, request: Any, suppress_last: bool = False) -> Any:
        """AddSignatures (op 37) — delegate to daemon, and forget what it changed.

        The cached :class:`ValidPathInfo` of this path holds the signatures from
        before this call, and ``QueryPathInfo`` answers from that cache for
        300 s. :meth:`forget_path_info` says why that is a divergence.
        """
        response = await self.call(request, suppress_last=suppress_last)
        self.forget_path_info(request.path)
        return response

    async def add_signatures(self, path: StorePath, sigs: Iterable[Signature]) -> None:
        """:class:`SignatureStore`: AddSignatures (op 37) over the wire."""
        await DaemonWrites(self).add_signatures(str(path), sigs)

    async def op_nar_from_path(self, request: Any, suppress_last: bool = False) -> Any:
        """NarFromPath (op 38) — delegate to daemon."""
        return await self.call(request, suppress_last=suppress_last)

    async def op_add_to_store_nar(self, request: Any, suppress_last: bool = False) -> Any:
        """AddToStoreNar (op 39) — delegate to daemon."""
        return await self.call(request, suppress_last=suppress_last)

    async def op_query_missing(self, request: Any, suppress_last: bool = False) -> Any:
        """QueryMissing (op 40) — delegate to daemon."""
        return await self.call(request, suppress_last=suppress_last)

    async def op_query_derivation_output_map(self, request: Any, suppress_last: bool = False) -> Any:
        """QueryDerivationOutputMap (op 41) — delegate to daemon."""
        return await self.call(request, suppress_last=suppress_last)

    async def op_register_drv_output(self, request: Any, suppress_last: bool = False) -> Any:
        """RegisterDrvOutput (op 42) — carry the shape this store reads, then delegate."""
        return await self.call(
            await self.request_in_the_shape_this_store_reads(request),
            suppress_last=suppress_last,
        )

    async def op_query_realisation(self, request: Any, suppress_last: bool = False) -> Any:
        """QueryRealisation (op 43) — carry the shape this store reads, then answer in both.

        The answer goes to a client that may have agreed on the other shape,
        and the codec writes only the one that client reads. A 2.34 store's
        list read as "no realisation" to a client with the feature.
        nixidae/nixidae#1006.
        """
        if self.query_this_store_cannot_key(request):
            return QueryRealisationResponse()
        response = await self.call(
            await self.request_in_the_shape_this_store_reads(request),
            suppress_last=suppress_last,
        )
        if not isinstance(response, QueryRealisationResponse):
            return response
        return answer_in_both_shapes(response, request)

    async def op_add_multiple_to_store(self, request: Any, suppress_last: bool = False) -> Any:
        """AddMultipleToStore (op 44) — delegate to daemon."""
        return await self.call(request, suppress_last=suppress_last)

    async def op_add_build_log(self, request: Any, suppress_last: bool = False) -> Any:
        """AddBuildLog (op 45) — delegate to daemon."""
        return await self.call(request, suppress_last=suppress_last)

    async def op_build_paths_with_results(self, request: Any, suppress_last: bool = False) -> Any:
        """BuildPathsWithResults (op 46) — delegate to daemon."""
        return await self.call(request, suppress_last=suppress_last)

    async def op_add_perm_root(self, request: Any, suppress_last: bool = False) -> Any:
        """AddPermRoot (op 47) — delegate to daemon."""
        return await self.call(request, suppress_last=suppress_last)

    # ── Extension operations ─────────────────────────────────────────

    async def op_pynixd_collect_garbage(self, request: Any, suppress_last: bool = False) -> Any:
        """PynixdCollectGarbage (op 101) — delegate to daemon."""
        return await self.call(request, suppress_last=suppress_last)

    @property
    def answers_active_builds(self) -> bool:
        return wire.FEATURE_QUERY_ACTIVE_BUILDS in self.features

    @property
    def keeps_provenance(self) -> bool:
        # Determinate Nix names it only with the `provenance` experimental feature (`daemon.cc:1165` of v3.24.0).
        return wire.FEATURE_PROVENANCE in self.features

    @property
    def takes_deltas(self) -> bool:
        # A pynixd names the ops only to an administrator, and only when its store optimises
        # (`DaemonProxy.server_features`); nix-daemon never does.
        return {QueryDeltaMissingRequest.name, AddDeltaFilesRequest.name} <= self.features

    @property
    def gives_deltas(self) -> bool:
        return {QueryDeltaManifestRequest.name, ReadDeltaFilesRequest.name} <= self.features

    @property
    def delta_codec(self) -> DeltaCodec:
        """The codec of a delta with this daemon: zstd when it names the feature, else none, which every pynixd reads."""
        return DeltaCodec.ZSTD if DELTA_ZSTD_FEATURE in self.features else DeltaCodec.NONE

    async def op_query_active_builds(self, request: Any, suppress_last: bool = False) -> Any:
        """QueryActiveBuilds (op 48), to a daemon that names ``queryActiveBuilds`` alone.

        Upstream Nix throws "invalid operation" before ``startWork`` on an op it does not know, and closes the session.
        """
        if not self.answers_active_builds:
            raise PynixdError(f"Querying active builds not supported by store '{magenta(self.store_id)}'")
        return await self.call(request, suppress_last=suppress_last)

    async def op_query_path_infos(self, request: Any, suppress_last: bool = False) -> Any:
        """QueryPathInfos (op 50): one call to a daemon that names ``queryPathInfos``, else one call per path."""

        from nix_daemon_protocol.valid_path_info import ValidPathInfo

        from ..serde import QueryPathInfoRequest, QueryPathInfosResponse

        if not request.paths:
            return QueryPathInfosResponse(infos=[])

        if wire.FEATURE_QUERY_PATH_INFOS in self.features:
            return await self.call(request, suppress_last=suppress_last)

        infos: list[ValidPathInfo] = []
        for path in request.paths:
            resp = await self.op_query_path_info(QueryPathInfoRequest(path=path), suppress_last=suppress_last)
            if resp.valid and resp.info is not None:
                infos.append(ValidPathInfo(path=path, info=resp.info))
        return QueryPathInfosResponse(infos=infos)

    async def op_query_closure(self, request: Any, suppress_last: bool = False) -> Any:
        """QueryClosure (op 104) — closure of store paths, falls back to empty if unsupported."""

        if "QueryClosure" in self.features:
            return await self.call(request, suppress_last=suppress_last)
        from ..serde import QueryClosureResponse

        return QueryClosureResponse(paths=set())

    async def op_query_closure_with_info(self, request: Any, suppress_last: bool = False) -> Any:
        """QueryClosureWithInfo (op 105) — closure with full path info, falls back to iterative query."""

        from ..serde import QueryClosureWithInfoResponse, QueryPathInfosRequest

        if not request.paths:
            return QueryClosureWithInfoResponse(infos=[])

        if "QueryClosureWithInfo" in self.features:
            return await self.call(request, suppress_last=suppress_last)

        pending: set[StorePath] = set(request.paths)
        all_infos: dict[StorePath, Any] = {}
        while pending:
            to_fetch = {p for p in pending if p not in all_infos}
            if not to_fetch:
                break
            infos_resp = await self.op_query_path_infos(
                QueryPathInfosRequest(paths=to_fetch),
                suppress_last=suppress_last,
            )
            new_infos = {info.path: info for info in infos_resp.infos}
            for p in to_fetch:
                if p not in new_infos:
                    raise ValueError(f"Path {p} not found in store closure")
            all_infos.update(new_infos)
            next_pending: set[StorePath] = set()
            for info in new_infos.values():
                for ref in info.info.references:
                    if ref not in all_infos:
                        next_pending.add(ref)
            pending = next_pending

        sorted_infos: list[Any] = []
        visited: set[StorePath] = set()
        visiting: set[StorePath] = set()

        def visit(p: StorePath) -> None:
            if p in visited or p in visiting:
                return
            visiting.add(p)
            info = all_infos[p]
            for ref in info.info.references:
                if ref != p:
                    visit(ref)
            visiting.remove(p)
            visited.add(p)
            sorted_infos.append(info)

        for p in sorted(all_infos.keys(), key=str):
            visit(p)
        return QueryClosureWithInfoResponse(infos=sorted_infos)

    async def op_query_derivation_output_map_batch(self, request: Any, suppress_last: bool = False) -> Any:
        """QueryDerivationOutputMapBatch (op 106) — batch output map query, falls back per-drv."""

        from pynixd.daemon_extensions.query_derivation_output_map_batch import DerivationOutputMapBatchResponse

        from ..serde import StorePath

        if not request.drv_paths:
            return DerivationOutputMapBatchResponse(outputs={})

        if "QueryDerivationOutputMapBatch" in self.features:
            return await self.call(request, suppress_last=suppress_last)

        outputs: dict[StorePath, dict[str, StorePath]] = {}
        for drv_path in request.drv_paths:
            try:
                parsed = await self.read_derivation(drv_path)
                if parsed is not None:
                    sp = StorePath(path=str(drv_path))
                    outs: dict[str, StorePath | None] = dict(parsed.output_paths().items())  # type: ignore[dict-item]
                    clean: dict[str, StorePath] = {k: v for k, v in outs.items() if v is not None}
                    outputs[sp] = clean
            except FileNotFoundError:
                pass
        return DerivationOutputMapBatchResponse(outputs=outputs)

    async def op_sign_path_info(
        self,
        request: Any,
        suppress_last: bool = False,
        conn: Connection | None = None,
    ) -> Any:
        """SignPathInfo (op 107) — sign with local keys and relay to daemon.

        *conn* is a connection the caller already holds, idle and carrying
        the client's options. Signing over it saves a pool acquire for a
        connection that does the same work. ``AddToStore`` passes its transfer
        connection, idle once the NAR and the response crossed it.
        """
        # The held connection or a pooled one: one call either way.
        call = for_the_session(conn.call) if conn is not None else self.call
        if "SignPathInfo" in self.features:
            response = await call(request, suppress_last=suppress_last)
            self.forget_path_info(request.info.path)
            return response

        # Decompose: sign locally with pynixd keys, then call AddSignatures on daemon
        from nix_daemon_protocol.add_signatures import AddSignaturesRequest
        from nix_daemon_protocol.signature import Signature
        from pynixd.daemon_extensions.sign_path_info import SignPathInfoResponse
        from pynixd_store.signing import fingerprint

        info = request.info
        refs = {str(r) for r in info.info.references}
        # `fingerprint` renders the NAR hash the way `path-info.cc:48` of Nix
        # does, so this passes the value of the wire and converts nothing.
        # This call used to pass it with no name of an algorithm and
        # `sign_path_info` used to put `sha256:` in front of the base-16
        # digest, so one path signed two ways gave two signatures and a
        # verifier of Nix read both as false.
        fp = fingerprint(
            store_path=str(info.path),
            nar_hash=info.info.nar_hash,
            nar_size=info.info.nar_size,
            references=refs,
        )
        for key in self._signing_keys.values():
            sig_str = key.sign_fingerprint(fp)
            name, _, sig_val = sig_str.partition(":")
            info.info.sigs.add(Signature(name=name, signature=sig_val))

        # `self.call` and not `self.add_signatures`, so this path does not get
        # the invalidation of that method and states it here instead.
        await call(
            AddSignaturesRequest(path=info.path, sigs=info.info.sigs),
            suppress_last=suppress_last,
        )
        self.forget_path_info(info.path)
        return SignPathInfoResponse(info=info)

    async def op_probe_systems(self, request: Any, suppress_last: bool = False) -> Any:
        """ProbeSystems (op 108) — delegate to daemon."""
        return await self.call(request, suppress_last=suppress_last)

    async def op_probe_features(self, request: Any, suppress_last: bool = False) -> Any:
        """ProbeFeatures (op 109) — delegate to daemon."""
        return await self.call(request, suppress_last=suppress_last)

    # ── Derivation reading ──────────────────────────────────────────

    async def read_derivation(self, drv_store_path: StorePath | str) -> Derivation | None:
        """Fetch and parse a .drv file from the daemon via NAR stream."""

        from ..serde import NarFromPathRequest, StorePath

        sp = StorePath(path=str(drv_store_path))

        with detached():
            found = await self.query_path_info(sp)
        if found is None:
            log.warning("drv_not_found", drv_path=str(drv_store_path), reason="not_valid")
            return None
        nar_size = found.info.nar_size

        async with self.transfer_conn() as conn:
            await conn.send_request(NarFromPathRequest(path=sp))
            await conn.w.drain()
            await conn.r.drain_stderr()
            with conn.download():
                if nar_size > 0:
                    nar_data = await conn.r.readexactly(nar_size)
                else:
                    collector = wire.BytesWriter("drv-nar")
                    await wire.stream_parse_nar(conn.r, collector, capture=False)
                    nar_data = collector.get_bytes()

        if not nar_data:
            log.warning("drv_not_found", drv_path=str(drv_store_path), reason="nar_empty")
            return None

        node = parse_nar(nar_data)
        if not isinstance(node, NarRegular):
            log.warning("drv_not_found", drv_path=str(drv_store_path), reason="not_regular_file")
            return None

        return await parse_store_drv(str(sp), node.contents, store_dir())


for _op, _method_name in {
    6: "op_query_referrers",
    7: "op_add_to_store",
    9: "op_build_paths",
    10: "op_ensure_path",
    11: "op_add_temp_root",
    12: "op_add_indirect_root",
    14: "op_find_roots",
    19: "op_set_options",
    20: "op_collect_garbage",
    23: "op_query_all_valid_paths",
    32: "op_query_substitutable_paths",
    33: "op_query_valid_derivers",
    34: "op_optimise_store",
    35: "op_verify_store",
    36: "op_build_derivation",
    37: "op_add_signatures",
    39: "op_add_to_store_nar",
    40: "op_query_missing",
    41: "op_query_derivation_output_map",
    42: "op_register_drv_output",
    43: "op_query_realisation",
    44: "op_add_multiple_to_store",
    45: "op_add_build_log",
    46: "op_build_paths_with_results",
    47: "op_add_perm_root",
    48: "op_query_active_builds",
    50: "op_query_path_infos",
    101: "op_pynixd_collect_garbage",
    104: "op_query_closure",
    105: "op_query_closure_with_info",
    106: "op_query_derivation_output_map_batch",
    107: "op_sign_path_info",
    108: "op_probe_systems",
    109: "op_probe_features",
}.items():
    DaemonStore._register_executor(_op, _method_name)
