"""
Nix daemon protocol client.

Connection is a concrete class that takes a pre-established reader/writer pair
and speaks the daemon protocol over it. Transport setup (subprocess, SSH,
Unix socket) is handled by Store types.

Lifecycle::

    r, w = <transport-specific setup>
    conn = Connection(r, w, "my-store")
    await conn.connect()          # handshake
    result = await conn.call(...)  # or typed methods
    await conn.close()
"""

from __future__ import annotations

import asyncio
import contextlib
import math
import time
from typing import TYPE_CHECKING, Any, Final

import anyio
import structlog

from nix_daemon_protocol.logging import is_reply_error

from . import handshake, metrics, wire
from .exceptions import InfrastructureError
from .protocol import DELEGATION_FEATURE, get_extension_features
from .serde.context import ReadContext, WriteContext
from .tracing import NO_OP_TRACE, open_traceparent

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator
    from pathlib import Path
    from types import TracebackType

    from nix_daemon_protocol.context import LogSink
    from nix_daemon_protocol.wire_message import WireModel
    from nix_daemon_protocol.wire_ops import WireRequest
    from pynixd_store.local_store_db import SyncReader

    from .command_options import PynixdOption
    from .serde import SetOptionsRequest
    from .tracing import OpTrace
    from .wire import (
        NixReader,
        NixWriter,
    )

log = structlog.get_logger(__name__)

_LINGER_SECONDS = 0.05
"""How long a streamed message may wait in the writer for more to join it."""
CLOSE_LIMIT: Final = 10.0
"""How long the close of a connection may wait for a peer that reads nothing. The transport closes in any case."""
KEPT_FROM_THE_DAEMON = frozenset({"store", "builders"})
"""A client's overrides that pynixd answers itself, and that no build sees: no daemon it uses, nor its own builder.

NIX-DEFECT (#23): ``ClientSettings::apply`` (``daemon.cc:287``) sets a trusted
client's ``store`` in the worker, and the worker's build hook opens it. A client
of ``--store unix://<the daemon>`` makes the hook a client of that daemon, and the
hook's worker waits for the database lock of the first worker. ``store`` names
the client's view, and the daemon has its own: Lillecarl/nix#412. pynixd sends
neither: its stores are its own, and it places the client's builds on the
client's builders itself (``pynixd/session_builders.py``).
"""

# ── Shared types ────────────────────────────────────────────────────


class ClientConn:
    """Client connection with serialized stderr writing.

    Multiple tasks can call send() concurrently; the internal lock
    ensures only one write+drain cycle runs at a time.
    No background drain task needed.

    Call flush() before writing the response to ensure all stderr is sent.
    """

    def __init__(self, w: NixWriter) -> None:
        """Wrap a writer for thread-safe stderr output to a client."""
        self.w = w
        self._write_lock = anyio.Lock()
        self._linger_handle: asyncio.TimerHandle | None = None
        self._dirty = False
        """Whether a stderr message or raw bytes went out since the last flush."""
        self.standard_features: frozenset[str] = frozenset()
        """The features that this client and pynixd negotiated.

        :meth:`DaemonProxy.handshake` fills it in, and it is empty until then. A
        message that goes out before the handshake ends therefore takes the
        shape that every version reads, which is the right answer: the two
        sides have agreed on nothing yet.

        **This is the set of the client, and not of a backend.** The two
        differ, and a message written with the wrong one carries a shape the
        reader does not expect. Issue #14.
        """
        self.traceparent = ""
        """The trace context the client sent with its current operation under ``open-telemetry``, else empty.
        :class:`DaemonProxy` reads it; :meth:`Connection.call` sends it on with each request made for this client."""
        self.op_trace: OpTrace = NO_OP_TRACE
        """The span of the current operation, for the stages of the work done for it. :class:`DaemonProxy` sets it."""
        self.on_this_machine = False
        """Whether the client runs on this machine: a Unix socket session, or recursive Nix from a local build.
        :class:`DaemonProxy` sets it from its transport."""
        self.transport = "unknown"
        """As :attr:`DaemonProxy.transport`, which sets this and the next two. They are what a rule may read of the client
        (:class:`~pynixd.routes.ClientFacts`), so each is something that pynixd checked."""
        self.user: str | None = None
        """The user of this machine that the kernel named. Not the user name of SSH, which the client chooses."""
        self.ssh_key: str | None = None
        """The fingerprint of the key that the client logged in with."""
        self.serves_build: str | None = None
        """The derivation a build pod's session builds (its grant's). A build this client asks for is nested in
        that one: the scheduler places it ahead, and frees the outer build's slot while it waits."""
        self.pynixd_options: dict[PynixdOption, str] = {}
        """pynixd's own settings for the session, from the SSH command (:mod:`command_options`). Never sent upstream."""
        self.options: SetOptionsRequest | None = None
        """The options that this client set for its session.

        ``nix-daemon`` holds one connection for one client, so an option of that
        client reaches every operation of that client. pynixd holds a pool,
        and it gave the option to whichever connection was free. The client
        then set ``--post-build-hook`` and the hook ran for three of the five
        derivations that the request built. Issue nixidae/nixidae#231.

        :meth:`Connection.call` reads this and applies the set to the connection it
        holds, when that connection carries another set.
        """
        self.delegated = False
        """Whether the client is a pynixd that delegates its builds here.

        :meth:`DaemonProxy.handshake` sets it from :data:`DELEGATION_FEATURE`.
        """
        self.sync_reader: SyncReader | None = None
        """The read-only connection this session reads the store DB over.

        :class:`DaemonProxy` fills it in from :meth:`LocalStoreDB.sync_reader`, and closes
        it when the session ends. It is ``None`` when the store has no readable
        database, and every read then uses the pooled :mod:`aiosqlite` connection.
        It lives here because it belongs to one client, and the operations
        that read the store DB already receive this object as ``client``.
        """

    async def send(self, msg: WireModel) -> None:
        """Send a stderr message to the client. Safe to call from multiple tasks.

        **Messages coalesce in the buffer of the writer, and only a full chunk
        waits for the transport.** A substituting operation streams one
        ``resProgress`` per chunk it copies. A drain per message made each one
        an SSH packet of its own: asyncssh queued them, and the window adjust
        that released them encrypted every one in a single callback. Measured
        on sg1: the loop stalled for 2.8 s to 10.4 s with the CPU at its
        limit. Issue #507. What stays below a chunk goes out after
        :data:`_LINGER_SECONDS`, so one build log line still arrives at once.
        """
        buf = wire.BytesWriter("client")
        await msg.to_writer(WriteContext(writer=buf, version=wire.PROTOCOL_VERSION, features=self.standard_features))
        data = buf.get_bytes()
        if data:
            self.post(data)
            # Held: another task drains, to a client that may read nothing. This one then waits too, or a long
            # operation would pile its messages up in the transport.
            if not self.w.pending or self._write_lock.locked():
                async with self._write_lock:
                    await self.w.drain()

    def post(self, data: bytes) -> None:
        """Put whole messages in the writer, and wait for nothing: not for the client, nor for another task's drain.

        For work that others wait for. A client that is stopped (Ctrl-Z) reads nothing for as long as it likes, and a
        task that sends it a build's log holds :attr:`_write_lock` meanwhile. The write needs no lock: it is
        synchronous, and each writer writes whole messages. What the client does not read stays in memory.
        """
        self._dirty = True
        self.w.write(data)
        if self.w.pending:
            self._linger()

    def _linger(self) -> None:
        if self._linger_handle is None:
            self._linger_handle = asyncio.get_running_loop().call_later(_LINGER_SECONDS, self._flush_lingering)

    def _flush_lingering(self) -> None:
        self._linger_handle = None
        # A closed transport raises here, and again on the next drain, where
        # the session that owns it hears of it.
        with contextlib.suppress(Exception):
            self.w.flush()

    async def send_raw(self, data: bytes) -> None:
        """Send raw bytes to the client. Safe to call from multiple tasks."""
        if data:
            self._dirty = True
            async with self._write_lock:
                self.w.write(data)
                await self.w.drain()

    async def flush(self) -> None:
        """Wait until all pending writes are complete and OS buffer is drained.

        A :meth:`flush` with nothing to flush skips the lock. :meth:`DaemonProxy.op_loop`
        calls this before every response, and :meth:`send` and :meth:`send_raw` already
        drained under the lock by the time they return, so for the common
        operation -- one that writes no stderr at all -- this took an :mod:`anyio`
        lock and drained for nothing. Measured with pyinstrument on one raw
        pump session, :meth:`flush` was 0.65 s of 2.9 s of :meth:`DaemonProxy.dispatch`. A message that
        did go out sets :attr:`_dirty`, and the next flush then takes the lock as
        before. A message that lingers sits in the writer the response goes
        through, so it reaches the client before the response in any case.
        """
        if not self._dirty:
            return
        async with self._write_lock:
            self._dirty = False
            await self.w.drain()


# ── Connection ──────────────────────────────────────────────────────


class Connection:
    """Nix daemon protocol client over a pre-established transport.

    Takes a reader/writer pair and handles handshake, operation
    dispatch, stderr forwarding, and response decoding.
    """

    def __init__(
        self,
        r: NixReader,
        w: NixWriter,
        conn_id: str,
        store_path: Path | None = None,
        store_id: str | None = None,
        *,
        delegates: bool = True,
    ) -> None:
        """Wrap a reader/writer pair as a daemon protocol connection.

        Args:
            r: Reader for incoming daemon traffic.
            w: Writer for outgoing daemon traffic.
            conn_id: Unique identifier for this connection (e.g. store name).
            store_path: Optional store root path for local Nix stores.
            store_id: The store this connection reaches, for ``pynixd_upstream_ops_total``.
            delegates: Name :data:`DELEGATION_FEATURE` in the handshake: a build sent here is one this pynixd
                delegates, and the daemon's loop guard reads that.
        """
        self.delegates = delegates
        self.id: str = conn_id
        self.store_id: str | None = store_id
        self.store_path: Path | None = store_path
        self.version: int = wire.PROTOCOL_VERSION
        self.nix_version: str = ""
        self.features: set[str] = set()
        self.standard_features: frozenset[str] = frozenset()
        self.r = r
        self.w = w
        self.connected: bool = False
        self.dirty: bool = False
        self.error_reply: BaseException | None = None
        """The daemon's error reply that ended the last exchange of :meth:`call`, read whole."""
        self.ended_by_error: bool = False
        """The holder left with :attr:`error_reply`: the wire is clean, but the pool closes the connection.

        Nix's daemon closes a connection after an error it raised before ``startWork``
        (``daemon.cc:1125``) and keeps it after any other, and the wire does not say which came.
        """
        self.op_log: list[str] = []
        self.opened_at: float = time.monotonic()
        """When this connection was made, for the lifetime rule of the pool.

        A worker of the daemon holds a temporary root for each path that it
        builds or substitutes, and it releases those roots when it exits. A
        pooled connection keeps the worker alive, so the roots of one client
        can reach the next one. :attr:`ConnectionPool.max_lifetime` retires a
        connection that has lived long enough, which retires those roots with
        it. Issue #20.
        """
        self.holds_roots: bool = False
        """Whether pynixd rooted paths on this connection's worker for one holder.

        :obj:`scheduler.add_temp_roots` sets it. Such a root is for the holder
        alone, so the pool closes the connection when the holder gives it
        back. Reused, the worker keeps the roots for the next client, and a
        ``nix store delete`` of a path nothing roots fails with "still alive".
        ``multiple-outputs.sh`` of the Nix functional tests found it.
        """
        self.applied_options: SetOptionsRequest | None = None
        """The option set that this connection carries now.

        A daemon keeps the options of a ``SetOptions`` request until the next
        one, so a pooled connection carries the options of whichever client
        used it last. :meth:`apply_options` reads this field, and it sends nothing
        when the set does not change. Issue nixidae/nixidae#231.
        """
        self.current_op: tuple[str, float] | None = None
        """The operation this connection waits on, and when it was sent.
        :attr:`ConnectionPool.in_flight` and ``pynixd state`` read it. Issue #93."""
        self.asked_at: float = -math.inf
        """When the newest :meth:`call` sent its request, after the options that go before it."""
        self.beat_at: float | None = None
        """When the newest beat of the present :meth:`call` came; ``None`` before the first (``docs/design/liveness.md``,
        part A)."""
        self.uploading: bool = False
        """A body goes out from a source, which may be slow itself: the read of the answer waits for the source too."""
        self.downloading: bool = False
        """The daemon answered and sends a body: it waits for no lock now."""
        self.caller_watches: bool = False
        """The holder ends a silent exchange itself, as a build of the queue does."""
        self._closed = False
        self.on_close: Callable[[Connection], None] | None = None
        """Report-once hook the pool sets to collect this connection's totals.

        Fires after the transport closes, so the final flush is counted.
        ``None`` outside a pool.
        """

    async def __aenter__(self) -> Connection:
        """Enter async context; no setup required."""
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        _exc_tb: TracebackType | None,
    ) -> None:
        """Exit connection context. Marks as dirty if an exception other than
        the last exchange's error reply occurred, or if buffers are not empty.
        """
        if exc is not None and exc is self.error_reply:
            self.ended_by_error = True
        elif exc_type is not None:
            self.dirty = True

        if not self.dirty and (await self.r.is_dirty() or await self.w.is_dirty()):
            self.dirty = True

    async def connect(self) -> None:
        """Perform daemon protocol handshake."""
        await self.handshake(self.r, self.w)
        self.connected = True

    @property
    def last_read_at(self) -> float:
        """When the last byte from the daemon was read, on :func:`time.monotonic`'s clock."""
        return self.r.last_read_at

    def note_beat(self) -> None:
        """The daemon says that it still works on the build it was asked for."""
        self.beat_at = time.monotonic()

    @property
    def waits_for_peer(self) -> bool:
        """Whether nothing goes on here before the peer reads or sends (``docs/design/liveness.md``, part K)."""
        return self.w.cut_reason is None and (self.w.unsent() > 0 or (self.r.waiting and not self.uploading))

    @property
    def progress(self) -> tuple[int, int, int]:
        """The bytes that came from the peer, those that the transport passed on to it, and what waits in a shared
        link: while that changes, nobody knows whether the peer has our bytes yet."""
        return self.r.bytes_read, self.w.bytes_written - self.w.unsent(), self.w.link_backlog()

    @contextlib.contextmanager
    def upload(self) -> Iterator[None]:
        """:attr:`uploading` for the block."""
        self.uploading = True
        try:
            yield
        finally:
            self.uploading = False

    @contextlib.contextmanager
    def download(self) -> Iterator[None]:
        """:attr:`downloading` for the block."""
        self.downloading = True
        try:
            yield
        finally:
            self.downloading = False

    def cut(self, reason: str) -> None:
        """Give the peer up: what waits on this connection ends with an :exc:`OSError` of *reason*. Asks the peer
        nothing, so it cannot wait."""
        self.dirty = True
        self.r.cut(reason)
        self.w.cut(reason)

    async def close(self) -> None:
        """Close the connection and release the underlying transport, in at most :data:`CLOSE_LIMIT`.

        Once. A second close would wait again for a peer that reads nothing.
        """
        if self._closed:
            return
        self._closed = True
        self.connected = False
        try:
            with contextlib.suppress(Exception), anyio.move_on_after(CLOSE_LIMIT):
                await self.w.close()
        finally:
            # The hook disarms itself: removal paths overlap (a retired
            # connection can meet the sweep too), and each must report once.
            # A cancelled close still reports.
            if self.on_close is not None:
                report, self.on_close = self.on_close, None
                report(self)

    async def close_after_peer(self, timeout: float) -> None:
        """Close, after the daemon worker at the other end has exited.

        A worker of ``nix-daemon`` closes its socket only when it exits, and its
        exit releases the lock on its temporary roots file (``gc.cc:62``). So
        this half-closes the socket and reads to the end, for at most
        *timeout* seconds. After that, a walk of the temporary roots finds the
        file unlocked. Only a Unix socket can half-close; any other transport
        closes at once.
        """
        writer = self.w
        if isinstance(writer, wire.UnixNixWriter):
            with (
                anyio.move_on_after(timeout),
                contextlib.suppress(OSError, anyio.BrokenResourceError, anyio.ClosedResourceError),
            ):
                await writer.drain()
                await writer.stream.send_eof()
                with contextlib.suppress(asyncio.IncompleteReadError, EOFError, ConnectionResetError):
                    while True:
                        await self.r.readexactly(1)
        await self.close()

    async def apply_options(self, options: SetOptionsRequest | None) -> None:
        """Give this connection the option set of a client, when it needs it.

        A client of ``nix-daemon`` sends ``SetOptions`` once, and the daemon keeps
        the set for that connection. pynixd holds a pool, so the connection
        that carried the request of a client is not the connection that runs
        the next operation of that client. This sends the set again, on the
        connection that is about to do the work.

        It sends nothing when the connection carries the set already, so the
        common case costs one comparison. Issue nixidae/nixidae#231.
        """
        if options is not None and not KEPT_FROM_THE_DAEMON.isdisjoint(options.overrides):
            kept = {k: v for k, v in options.overrides.items() if k not in KEPT_FROM_THE_DAEMON}
            options = options.model_copy(update={"overrides": kept})
        if options is None or options == self.applied_options:
            return
        await self.send_request(options)
        await self.w.drain()
        # The daemon answers `SetOptions` with the log stream alone, so this
        # reads that stream and discards it. A failure here is a failure of
        # the connection, and the caller sees it on its own request.
        await type(options).response_type.from_reader(ReadContext.from_conn(self))
        self.applied_options = options

    async def send_request(self, request: WireRequest, traceparent: str = "") -> None:
        """Write *request*: its op number and its fields, with nothing after them.

        Every op pynixd sends to a store goes through here, so :attr:`op_log` and
        ``pynixd_upstream_ops_total`` see all of them. The caller drains, and
        sends what the op streams after its fields. Without a *traceparent*, the request belongs to the span that is open.
        """
        self.op_log.append(type(request).__name__)
        if self.store_id is not None:
            metrics.UPSTREAM_OPS.labels(store_id=self.store_id, op=request.name).inc()
        await request.to_writer(WriteContext.from_conn(self, traceparent or open_traceparent()))

    async def call(
        self,
        request: WireRequest,
        *,
        sink: LogSink | None = None,
        traceparent: str = "",
        suppress_last: bool = False,
        raise_on_error: bool = False,
        options: SetOptionsRequest | None = None,
        keep_logs: bool = False,
    ) -> Any:
        """Send an operation on the established connection.

        The connection reads no session: :meth:`DaemonStore.call` passes the session's client, and a build passes its
        log clock.

        Args:
            request: Request object with ClassVars for op and response_type
            sink: Where each log message goes as it arrives
            traceparent: The trace context to send with the request
            suppress_last: If True, consume STDERR_LAST
                but don't write it to client
            raise_on_error: If True, raise BackendError on stderr errors
            options: The option set to apply first.
            keep_logs: Keep the stream in the response, for a caller that
                reads ``resp.logs.messages``. An error is kept always. A
                substituting operation sends one message per chunk it copies,
                so a kept stream grows with the copy. Issues #507, #1383.
        """
        if not self.connected:
            raise InfrastructureError(f"Connection {self.id!r} not connected")

        await self.apply_options(options)

        self.asked_at = time.monotonic()
        self.beat_at = None
        self.current_op = (type(request).__name__, self.asked_at)
        self.error_reply = None
        try:
            await self.send_request(request, traceparent)
            await self.w.drain()
            resp_cls = type(request).response_type
            return await self.read_reply(
                resp_cls,
                ReadContext.from_conn(
                    self,
                    sink=sink,
                    buffer_logs=keep_logs,
                    raise_on_error=raise_on_error,
                ),
            )
        finally:
            self.current_op = None

    async def call_with_payload(
        self,
        request: WireRequest,
        payload: bytes,
    ) -> Any:
        """Send an operation whose header is followed by framed bytes.

        ``AddToStore`` is the operation that needs this: it writes the header,
        and then the file itself in the framed form that ``FramedSource`` of Nix
        reads. :class:`AddToStoreHandler` forwards those frames from a client, and
        this sends frames that pynixd made. Its one caller sends no options and relays no log.
        """
        if not self.connected:
            raise InfrastructureError(f"Connection {self.id!r} not connected")

        self.current_op = (type(request).__name__, time.monotonic())
        self.error_reply = None
        try:
            await self.send_request(request)
            framed = self.w.framed()
            framed.write(payload)
            await framed.finalize()
            resp_cls = type(request).response_type
            return await self.read_reply(resp_cls, ReadContext.from_conn(self))
        finally:
            self.current_op = None

    async def read_reply[M: WireModel](self, resp_cls: type[M], ctx: ReadContext) -> M:
        """Read a reply, and keep an error reply for :meth:`__aexit__`: the daemon ended the operation, and the
        connection closes with no complaint of a dirty one. A caller that streams a body after the request reads
        its answers here."""
        try:
            return await resp_cls.from_reader(ctx)
        except Exception as e:
            if is_reply_error(e):
                self.error_reply = e
            raise

    # ── Handshake ───────────────────────────────────────────────────

    async def handshake(
        self,
        r: NixReader,
        w: NixWriter,
    ) -> None:
        """Perform daemon protocol handshake (client side)."""
        self.version, features = await handshake.client_handshake(
            self.r,
            self.w,
            wire.PROTOCOL_VERSION,
            get_extension_features()
            | set(wire.SUPPORTED_STANDARD_FEATURES)
            | set(wire.PYNIXD_FEATURES)
            | ({DELEGATION_FEATURE} if self.delegates else set()),
        )
        if self.version < wire.MINIMUM_PROTOCOL:
            msg = (
                f"Store {self.id} negotiated protocol {wire.proto_str(self.version)}, "
                f"but we require >= {wire.proto_str(wire.MINIMUM_PROTOCOL)}"
            )
            log.error("protocol_version_too_low", store_id=self.id, error=msg)
            raise InfrastructureError(msg)
        log.debug("daemon_protocol_negotiated", negotiated=wire.proto_str(self.version))

        if self.version >= wire.FEATURE_EXCHANGE_PROTOCOL:
            self.features = set(features)
            # `self.features` holds what the daemon named, because the
            # extension names are a capability list that `store/daemon.py`
            # reads, and the `feature_matrix:` entries under it are data.
            # `standard_features` is the intersection that Nix computes, and
            # only that answers what a codec may send.
            self.standard_features = wire.negotiate_features(
                self.features, wire.SUPPORTED_STANDARD_FEATURES | wire.PYNIXD_FEATURES
            )
            log.debug(
                "daemon_features",
                server_features=self.features,
                standard_features=sorted(self.standard_features),
            )
        if wire.FEATURE_OPEN_TELEMETRY in self.standard_features:
            # The connection's own trace context (`remote-store.cc:115`): pynixd traces nothing.
            self.w.write_string("")
        self.w.write_uint64(0)  # sendCpu
        self.w.write_uint64(0)  # reserveSpace
        await w.drain()

        self.nix_version = await self.r.read_string()
        log.debug("daemon_nix_version", nix_version=self.nix_version)
        await self.r.read_uint64()
        await wire.warm_codecs(self.version, self.standard_features)

        # Drain initial STDERR_LAST
        await self.r.drain_stderr()

    def __repr__(self) -> str:
        """String representation showing the connection identifier."""
        return f"Connection(id={self.id!r})"
