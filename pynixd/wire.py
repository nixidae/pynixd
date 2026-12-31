"""
Nix daemon wire protocol primitives (async).

All integers are little-endian uint64. Strings are length-prefixed with
zero-padding to 8-byte alignment.

Read functions are async (for a Unix socket or an asyncssh.SSHReader).
Write functions are sync (writer.write() buffers; callers await drain()).
"""

from __future__ import annotations

import asyncio
import os
import socket
import struct
import time
from typing import TYPE_CHECKING, Any, Final, Protocol, overload

import anyio
import anyio.to_thread
from anyio.lowlevel import checkpoint

from nix_daemon_protocol.exceptions import check_length, check_padding
from nix_daemon_protocol.logs import LogMessage, drain as drain_log_stream, read_stream as read_log_stream
from nix_daemon_protocol.wire_message import precompile

from ._lazy import ssh_connection_lost
from .constants import (
    FEATURE_ADD_TEMP_ROOTS as FEATURE_ADD_TEMP_ROOTS,
    FEATURE_EXCHANGE_PROTOCOL as FEATURE_EXCHANGE_PROTOCOL,
    FEATURE_OPEN_TELEMETRY as FEATURE_OPEN_TELEMETRY,
    FEATURE_PROVENANCE as FEATURE_PROVENANCE,
    FEATURE_QUERY_ACTIVE_BUILDS as FEATURE_QUERY_ACTIVE_BUILDS,
    FEATURE_QUERY_PATH_INFOS as FEATURE_QUERY_PATH_INFOS,
    FEATURE_SET_OPTIONS_BY_NAME as FEATURE_SET_OPTIONS_BY_NAME,
    FEATURE_VERSIONED_ADD_TO_STORE_MULTIPLE as FEATURE_VERSIONED_ADD_TO_STORE_MULTIPLE,
    MINIMUM_PROTOCOL as MINIMUM_PROTOCOL,
    PROTOCOL_VERSION as PROTOCOL_VERSION,
    PYNIXD_FEATURES as PYNIXD_FEATURES,
    STANDARD_FEATURES as STANDARD_FEATURES,
    STDERR_LAST as STDERR_LAST,
    SUPPORTED_STANDARD_FEATURES as SUPPORTED_STANDARD_FEATURES,
    WORKER_MAGIC_1 as WORKER_MAGIC_1,
    WORKER_MAGIC_2 as WORKER_MAGIC_2,
    negotiate_features as negotiate_features,
    proto as proto,
    proto_str as proto_str,
)
from .exceptions import ClosingError
from .serde.context import ReadContext

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Awaitable, Callable, Iterable

    import asyncssh
    from anyio.abc import SocketStream

    from .unix_socket import UnixLink


_WARM: set[tuple[int, frozenset[str]]] = set()
"""The (version, features) pairs whose codecs :func:`warm_codecs` compiled."""

_COLD = False
"""Set by :func:`compile_on_use`: :func:`warm_codecs` compiles nothing, and each codec compiles at its first message."""


def compile_on_use() -> None:
    """For this process, a codec compiles at its first message and not with its pair (``warm_start`` off)."""
    global _COLD  # noqa: PLW0603 -- one switch for the process, set before its first connection
    _COLD = True


def compile_codecs(version: int, features: frozenset[str]) -> None:
    """Compile every wire codec of one (version, features) pair. It blocks: call it in a worker thread."""
    precompile(version, features)
    _WARM.add((version, features))


async def warm_codecs(version: int, features: frozenset[str]) -> None:
    """Compile every wire codec of a negotiated pair in a worker thread, the first time any connection names it.

    A codec otherwise compiles on the event loop at its first message. Two
    connections that name a new pair at once each compile it in a thread;
    the caches make the second one cheap, and neither waits on the loop.
    """
    if not _COLD and (version, features) not in _WARM:
        await anyio.to_thread.run_sync(compile_codecs, version, features)


def _env_int(name: str, default: int) -> int:
    """The integer that *name* holds, or *default* when it holds nothing.

    ``environs`` did this, and it cost 64 ms of every daemon start for four
    calls across three modules: it pulls ``marshmallow`` and ``python-dotenv``,
    and nothing here ever called ``env.read_env()``. Issue #30.
    """
    raw = os.environ.get(name, "")
    return int(raw) if raw else default


_CHUNK_SIZE = _env_int("PYNIXD_CHUNK_SIZE", 1024 * 1024)

_SSH_WINDOW_SIZE = _env_int("PYNIXD_SSH_WINDOW", 16 * 1024 * 1024)

FRAME_PIECE: Final = 1024 * 1024
"""The most :class:`FramedReader` reads of one frame at a time. Nix frames 32 KiB; a peer may declare any size."""

_SSH_READ_AHEAD = 16 * 1024  # read-ahead size to amortize asyncssh lock overhead

_UNIX_READ_AHEAD = 16 * 1024  # read-ahead size to amortize syscall overhead

_UINT64_STRUCT = struct.Struct("<Q")


STRING_COST: Final = 128
"""What :attr:`NixReader.budget` counts for a string beside its bytes: the object, and its place in a list or set."""


def _nar_pad(n: int) -> int:
    """Return number of padding bytes needed for 8-byte alignment."""
    return (8 - n % 8) % 8


class NarDepth:
    """Where a NAR ends, read one token at a time without parsing the archive.

    The token after ``name``, ``target`` or ``contents`` is data: an entry named
    ``)`` or a symlink to ``(`` is no structure (``archive.cc:237``, ``:272`` in
    Nix 2.34).
    """

    def __init__(self) -> None:
        self.depth = 0
        self._data_next = False
        self.complete = False

    def step(self, body: bytes) -> bool:
        """Account for one token's *body*; true once the archive's last ``)`` is read."""
        if self._data_next:
            self._data_next = False
        elif body == b"(":
            self.depth += 1
        elif body == b")":
            self.depth -= 1
            self.complete = self.depth == 0
        elif body in (b"name", b"target", b"contents"):
            self._data_next = True
        return self.complete


# ── NixReader / NixWriter ──────────────────────────────────────


class NixReader:
    """Wraps AsyncReader with wire protocol methods and dirty checking."""

    def __init__(self, identifier: str = "unknown") -> None:
        self.identifier = identifier
        self.bytes_read = 0
        """Transport bytes taken off the wire through this reader.

        Counted where the transport is read, so readahead counts once
        at fill and never again when served from the buffer. One
        int-add per transport read: thousands of times rarer than the
        protocol reads it serves, and off every per-chunk path.
        """
        self.budget: int | None = None
        """The bytes that the strings of this request may still take; ``None`` is no limit.

        A string is held until its request is whole, and a request has as many as its sender says. The session
        sets this before each operation. A NAR is no string: it streams through :meth:`readexactly`.
        """
        self.last_read_at = time.monotonic()
        """When the transport last delivered bytes. ``pynixd state`` reads it
        to say how long a daemon has been silent. Issue #93."""
        self.waiting = False
        """Whether a read waits for the transport now."""
        self.cut_reason: str | None = None

    def cut(self, reason: str) -> None:
        """End the read that waits, and each later one, with *reason*."""
        self.cut_reason = reason

    async def readexactly(self, n: int) -> bytes:
        raise NotImplementedError

    def read_ahead(self) -> bool:
        """Whether this process may hold bytes of the peer that its transport no longer has.

        Only :class:`UnixNixReader` knows, and says no; a session with another reader never moves.
        """
        return True

    async def discard_until_eof(self) -> int:
        """Drop what the peer still sends, read-ahead included, until it closes; how many bytes that was."""
        raise NotImplementedError

    async def read_uint64(self) -> int:
        value: int = _UINT64_STRUCT.unpack(await self.readexactly(8))[0]
        return value

    async def read_bool(self) -> bool:
        return bool(await self.read_uint64())

    async def read_optional_uint64(self) -> int | None:
        tag = await self.read_uint64()
        if tag == 0:
            return None
        return await self.read_uint64()

    async def read_bytes(self, limit: int | None = None) -> bytes:
        length = await self.read_uint64()
        check_length(length, limit)
        if self.budget is not None:
            self.budget -= length + STRING_COST
            if self.budget < 0:
                raise ClosingError("the request is larger than this server takes from a client it does not trust")
        data = await self.readexactly(length)
        pad = _nar_pad(length)
        if pad:
            check_padding(await self.readexactly(pad))
        return data

    @overload
    async def read_string(self) -> str: ...
    @overload
    async def read_string[T](self, tp: Callable[[str], T], limit: int | None = None) -> T: ...
    async def read_string(self, tp: Callable[[str], object] = str, limit: int | None = None) -> object:
        # Bytes to Nix: each one round-trips through `str`. nixidae/nixidae#1010.
        return tp((await self.read_bytes(limit)).decode("utf-8", "surrogateescape"))

    @overload
    async def read_string_list(self) -> list[str]: ...
    @overload
    async def read_string_list[T](self, tp: Callable[[str], T]) -> list[T]: ...
    # The overloads carry the types; a list is invariant, so the body cannot.
    async def read_string_list(self, tp: Callable[[str], Any] = str) -> list[Any]:
        count: int = await self.read_uint64()
        return [await self.read_string(tp) for _ in range(count)]

    @overload
    async def read_string_set(self) -> set[str]: ...
    @overload
    async def read_string_set[T](self, tp: Callable[[str], T]) -> set[T]: ...
    async def read_string_set(self, tp: Callable[[str], Any] = str) -> set[Any]:
        count: int = await self.read_uint64()
        return {await self.read_string(tp) for _ in range(count)}

    async def drain_stderr(self, raise_on_error: bool = True) -> None:
        """Read and discard all stderr messages until STDERR_LAST."""
        await drain_log_stream(ReadContext(reader=self, version=PROTOCOL_VERSION), raise_on_error=raise_on_error)

    def read_stderr(self) -> AsyncIterator[LogMessage]:
        """Return an AsyncIterator that yields stderr messages until STDERR_LAST."""
        return read_log_stream(ReadContext(reader=self, version=PROTOCOL_VERSION))

    async def is_dirty(self) -> bool:
        return self._transport_is_dirty()

    def _transport_is_dirty(self) -> bool:
        return False

    def has_unread(self) -> bool:
        """Whether bytes wait below this reader that no read has asked for; ``False`` where it cannot tell."""
        return False

    def peer_closed(self) -> bool:
        """Has the other side closed the stream, with nothing left to read?

        The transport reads while a connection sits idle, so a close lands
        here before anyone asks for the next byte.
        """
        return False


class SSHNixReader(NixReader):
    # Read ahead, because a call costs the same whatever it asks for. The NAR
    # forward spends 2.47s of its 2.99s inside asyncssh, two calls per frame:
    # an 8-byte length prefix costs the same round trip as the 64 KiB payload
    # behind it. Serving the small reads out of one larger read removes the
    # prefix calls entirely.
    #
    # This is safe only because nothing reads `self.reader` except this class,
    # so a byte held here is never invisible to a later operation on the same
    # connection. `_transport_is_dirty` counts this buffer for the same reason.
    # Check both before giving anything else access to the stream.
    _READAHEAD = 256 * 1024

    def __init__(self, reader: asyncssh.SSHReader[bytes], identifier: str = "unknown") -> None:
        super().__init__(identifier=identifier)
        self.reader = reader
        self._buf: bytes = b""
        self._pos = 0

    def cut(self, reason: str) -> None:
        super().cut(reason)
        # The channel wakes its reader only when the remote confirms the close.
        self.reader._session.connection_lost(ConnectionResetError(reason))

    async def discard_until_eof(self) -> int:
        dropped = len(self._buf) - self._pos
        self._buf, self._pos = b"", 0
        try:
            while chunk := await self.reader.read(self._READAHEAD):
                self.bytes_read += len(chunk)
                dropped += len(chunk)
        except ssh_connection_lost():
            pass
        return dropped

    async def readexactly(self, n: int) -> bytes:
        if (len(self._buf) - self._pos) >= n:
            out = self._buf[self._pos : self._pos + n]
            self._pos += n
            return out

        head = self._buf[self._pos :]
        self._buf = b""
        self._pos = 0
        need = n - len(head)

        parts = [head]
        # A read at least as large as the read-ahead goes straight through.
        # Buffering it would copy the payload to no purpose. In pieces, so a
        # slow link shows its progress.
        straight = need >= self._READAHEAD
        self.waiting = True
        try:
            while straight and need > 0:
                data: bytes = await self.reader.readexactly(min(need, self._READAHEAD))
                self.bytes_read += len(data)
                self.last_read_at = time.monotonic()
                parts.append(data)
                need -= len(data)

            while need > 0:
                chunk = await self.reader.read(self._READAHEAD)
                if not chunk:
                    raise EOFError("SSH connection closed")
                self.bytes_read += len(chunk)
                self.last_read_at = time.monotonic()
                if len(chunk) >= need:
                    parts.append(chunk[:need])
                    self._buf = chunk
                    self._pos = need
                    need = 0
                else:
                    parts.append(chunk)
                    need -= len(chunk)
            return b"".join(parts)
        except ssh_connection_lost():
            raise EOFError("SSH connection lost") from None
        except EOFError:
            if self.cut_reason is not None:
                raise ConnectionResetError(self.cut_reason) from None
            raise
        finally:
            self.waiting = False

    def peer_closed(self) -> bool:
        return self._pos >= len(self._buf) and self.reader.at_eof()

    def _transport_is_dirty(self) -> bool:
        if (len(self._buf) - self._pos) > 0:
            return True
        if hasattr(self.reader, "get_read_buffer_size"):
            buffered: int = self.reader.get_read_buffer_size()
            return buffered > 0
        # Fallback to private access if API changed or is missing
        # _recv_buf is a dict of list of bytes
        buf = self.reader._session._recv_buf.get(
            self.reader._datatype,
            [],
        )
        return any(isinstance(chunk, (bytes, bytearray)) and chunk for chunk in buf)


def _peek(sock: socket.socket) -> bytes | None:
    """A byte the kernel holds for *sock*, ``b""`` at its end, or ``None`` when nothing waits."""
    try:
        return sock.recv(1, socket.MSG_PEEK | socket.MSG_DONTWAIT)
    except BlockingIOError:
        return None
    except OSError:
        return b""


def _queued(stream: SocketStream) -> bool:
    """Whether the transport under *stream* holds bytes no :meth:`receive` took yet.

    anyio's asyncio backend keeps them in its protocol, and says so nowhere else.
    """
    return bool(stream._protocol.read_queue)  # type: ignore[attr-defined]  # anyio's asyncio SocketStream


class UnixNixReader(NixReader):
    # Read ahead, because the protocol makes three reads for every string: the
    # 8-byte length, the payload, and its padding. A build sends thousands of
    # store paths, so a loop turn per field costs more than parsing them. One
    # larger read serves many small ones from memory.
    #
    # **Safe only because nothing else reads the stream.** A byte held here
    # is invisible to anything that reads the stream directly, so a second
    # reader would lose it. `_transport_is_dirty` counts this buffer for the
    # same reason. Check both before giving another caller the stream.
    _READAHEAD = _UNIX_READ_AHEAD

    def __init__(
        self,
        link: UnixLink,
        identifier: str = "unknown",
    ) -> None:
        super().__init__(identifier=identifier)
        self.stream = link.stream
        self._sock = link.sock
        self._buf: bytes = b""
        self._pos = 0

    async def _receive(self, max_bytes: int) -> bytes:
        """At most *max_bytes*, and ``b""`` at the end of the stream."""
        self.waiting = True
        try:
            chunk = await self.stream.receive(max_bytes)
        except anyio.EndOfStream:
            if self.cut_reason is not None:
                raise ConnectionResetError(self.cut_reason) from None
            return b""
        except (anyio.BrokenResourceError, anyio.ClosedResourceError) as ex:
            raise ConnectionResetError(self.cut_reason or str(ex) or type(ex).__name__) from ex
        finally:
            self.waiting = False
        self.bytes_read += len(chunk)
        self.last_read_at = time.monotonic()
        return chunk

    async def discard_until_eof(self) -> int:
        dropped = len(self._buf) - self._pos
        self._buf, self._pos = b"", 0
        while chunk := await self._receive(self._READAHEAD):
            dropped += len(chunk)
        return dropped

    async def readexactly(self, n: int) -> bytes:
        if (len(self._buf) - self._pos) >= n:
            out = self._buf[self._pos : self._pos + n]
            self._pos += n
            return out

        head = self._buf[self._pos :]
        self._buf = b""
        self._pos = 0
        need = n - len(head)
        parts = [head]

        # A read at least as large as the read-ahead goes straight through.
        # Buffering it would copy the payload to no purpose.
        if need >= self._READAHEAD:
            while need > 0:
                chunk = await self._receive(need)
                if not chunk:
                    raise asyncio.IncompleteReadError(b"".join(parts), n)
                parts.append(chunk)
                need -= len(chunk)
            return b"".join(parts)

        while need > 0:
            chunk = await self._receive(self._READAHEAD)
            if not chunk:
                raise asyncio.IncompleteReadError(b"".join(parts), n)
            if len(chunk) >= need:
                parts.append(chunk[:need])
                self._buf = chunk
                self._pos = need
                need = 0
            else:
                parts.append(chunk)
                need -= len(chunk)
        return b"".join(parts)

    def _transport_is_dirty(self) -> bool:
        return (len(self._buf) - self._pos) > 0 or _queued(self.stream) or bool(_peek(self._sock))

    def has_unread(self) -> bool:
        # Not the read-ahead: a read that waits for more holds its partial message there.
        return _queued(self.stream) or bool(_peek(self._sock))

    def read_ahead(self) -> bool:
        return self._pos < len(self._buf)

    @property
    def sock(self) -> socket.socket:
        return self._sock

    def hold(self) -> bool:
        """Stop the transport's reads, when no byte of the peer is in this process; False leaves it reading.

        Synchronous, so nothing arrives between the check and the pause: what the peer sends next stays in the
        socket, and goes with its descriptor.
        """
        if self.read_ahead() or _queued(self.stream):
            return False
        self.stream._transport.pause_reading()  # type: ignore[attr-defined]  # anyio's asyncio SocketStream
        return True

    def unhold(self) -> None:
        self.stream._transport.resume_reading()  # type: ignore[attr-defined]  # anyio's asyncio SocketStream

    def peer_closed(self) -> bool:
        # The transport reads only inside `receive`, so an idle close waits in
        # the kernel, where a peek finds it.
        return self._pos >= len(self._buf) and not _queued(self.stream) and _peek(self._sock) == b""


class StrCoercible(Protocol):
    """Anything that can be converted to ``str`` via ``str()``."""

    def __str__(self) -> str: ...


class NixWriter:
    """Wraps AsyncWriter with wire protocol methods."""

    # Coalesce before the transport sees anything.
    #
    # **asyncio charges per write, not per byte, and the charge is the whole
    # buffer.** `transport.write` calls `_maybe_pause_protocol`, which calls
    # `get_write_buffer_size`, which is `sum(map(len, self._buffer))` over
    # everything not yet on the socket. `write_bytes` is two or three writes
    # per value -- the length, the payload, the padding -- so an op carrying
    # thousands of store paths paid that sum tens of thousands of times over
    # a buffer that only grew. The cost is quadratic in the number of values,
    # and none of it suspends, so the event loop runs nothing throughout.
    #
    # One large write per flush makes the buffer a handful of chunks whatever
    # the op carries, so the sum is over a handful of lengths.
    #
    # **Safe because every complete message is followed by `drain`.** The op
    # loop of `DaemonProxy` drains after each response and `Connection.call`
    # drains after each request, so nothing is left here unsent. A subclass
    # that overrides `write` -- `BytesWriter`, `FramedWriter` -- never reaches
    # this buffer and needs nothing.
    _FLUSH_BYTES = 64 * 1024

    def __init__(self, identifier: str = "unknown") -> None:
        self.identifier = identifier
        self._pending = bytearray()
        self.bytes_written = 0
        """Transport bytes handed to the wire through this writer.

        Counted in :meth:`_write_to_transport`, so one coalesced flush costs
        one int-add, and framed bytes count too: a :class:`FramedWriter` writes
        into its underlying writer's buffer.
        """
        self.cut_reason: str | None = None

    def unsent(self) -> int:
        """Bytes the transport took and has not passed on: the peer, or the link to it, takes no more now."""
        return 0

    def link_backlog(self) -> int:
        """Bytes of every user that wait in the link under the transport, where more than one connection shares it."""
        return 0

    def cut(self, reason: str) -> None:
        """Drop the transport without a word to the peer; the write that waits ends with *reason*."""
        self.cut_reason = reason

    def write(self, data: bytes) -> None:
        self._pending += data
        if len(self._pending) >= self._FLUSH_BYTES:
            self.flush()

    @property
    def pending(self) -> int:
        """Bytes written and not yet handed to the transport."""
        return len(self._pending)

    def flush(self) -> None:
        """Hand everything buffered to the transport, as one write."""
        if self._pending:
            self._write_to_transport(bytes(self._pending))
            self._pending.clear()

    async def drain(self) -> None:
        self.flush()
        await self._drain_transport()

    async def is_dirty(self) -> bool:
        # The pending buffer counts. A byte held here is invisible to the
        # transport, and `is_dirty` exists to answer whether anything of this
        # connection is still in flight before something else is given the
        # stream. Same argument as `SSHNixReader._transport_is_dirty`.
        return bool(self._pending) or self._transport_is_dirty()

    def _write_to_transport(self, data: bytes) -> None:
        raise NotImplementedError

    async def _drain_transport(self) -> None:
        raise NotImplementedError

    def _transport_is_dirty(self) -> bool:
        return False

    def is_closing(self) -> bool:
        """Whether the transport under this writer closes or has closed, so a write goes nowhere."""
        return False

    async def close(self) -> None:
        """Close the underlying transport. Override in subclasses."""

    def write_uint64(self, val: int) -> None:
        self.write(_UINT64_STRUCT.pack(val))

    def write_bool(self, v: bool) -> None:
        self.write_uint64(1 if v else 0)

    def write_uint64s(self, vals: list[int]) -> None:
        if not vals:
            return
        self.write(struct.pack(f"<{len(vals)}Q", *vals))

    def write_optional_uint64(self, val: int | None) -> None:
        if val is None:
            self.write_uint64(0)
        else:
            self.write_uint64(1)
            self.write_uint64(val)

    def write_bytes(self, data: bytes) -> None:
        self.write_uint64(len(data))
        self.write(data)
        pad: int = _nar_pad(len(data))
        if pad:
            self.write(b"\0" * pad)

    def write_string(self, s: StrCoercible) -> None:
        self.write_bytes(str(s).encode("utf-8", "surrogateescape"))

    def write_string_list(self, items: Iterable[StrCoercible]) -> None:
        items_list = list(items)
        self.write_uint64(len(items_list))
        for item in items_list:
            self.write_string(item)

    def write_string_set(self, items: Iterable[StrCoercible]) -> None:
        self.write_string_list(items)

    def framed(self) -> FramedWriter:
        """Create a FramedWriter that writes framed data to this writer."""
        return FramedWriter(self)


class BytesWriter(NixWriter):
    """A NixWriter that writes to a bytearray."""

    def __init__(self, identifier: str = "memory") -> None:
        super().__init__(identifier=identifier)
        self._buf = bytearray()

    def write(self, data: bytes) -> None:
        self._buf.extend(data)

    async def drain(self) -> None:
        pass

    def get_bytes(self) -> bytes:
        return bytes(self._buf)

    def get_bytes_since(self, offset: int) -> bytes:
        """The bytes written since *offset*, copying only those.

        ``get_bytes()[offset:]`` copies the whole buffer on every call,
        which wedged the event loop for 31 s on a gigabyte build log:
        one synchronous copy per log message, never yielding. This
        copies the delta alone.
        """
        return bytes(self._buf[offset:])

    def tell(self) -> int:
        return len(self._buf)


class BytesReader(NixReader):
    """A NixReader that reads from an in-memory bytes buffer.

    Mirrors BytesWriter for roundtrip testing: write with BytesWriter,
    then read back with BytesReader.
    """

    def __init__(self, data: bytes, identifier: str = "memory") -> None:
        super().__init__(identifier=identifier)
        self._data = data
        self._pos = 0

    async def readexactly(self, n: int) -> bytes:
        if self._pos + n > len(self._data):
            have = len(self._data) - self._pos
            raise EOFError(
                f"BytesReader: need {n} bytes, have {have} remaining (total {len(self._data)}, at offset {self._pos})",
            )
        result = self._data[self._pos : self._pos + n]
        self._pos += n
        return result

    async def discard_until_eof(self) -> int:
        dropped = len(self._data) - self._pos
        self._pos = len(self._data)
        return dropped


class SSHNixWriter(NixWriter):
    def __init__(self, writer: asyncssh.SSHWriter[bytes], identifier: str = "unknown") -> None:
        super().__init__(identifier=identifier)
        self.writer = writer

    def _write_to_transport(self, data: bytes) -> None:
        self.bytes_written += len(data)
        self.writer.write(data)

    async def _drain_transport(self) -> None:
        # asyncssh re-raises the connection's error here, which is no OSError: the reader's EOFError has its twin.
        try:
            await self.writer.drain()
        except ssh_connection_lost():
            raise BrokenPipeError(self.cut_reason or "SSH connection lost") from None

    def unsent(self) -> int:
        size: int = self.writer.channel.get_write_buffer_size()
        return size

    def link_backlog(self) -> int:
        # The channel hands its bytes on as soon as the remote has room for them, and here they wait for the network.
        channel = self.writer.channel
        # A closed channel has no connection, and `get_connection` asserts one.
        link = None if channel.is_closing() else channel.get_connection()._transport
        # asyncssh's transport of a `ProxyCommand` cannot tell.
        if link is None or not hasattr(link, "get_write_buffer_size"):
            return 0
        size: int = link.get_write_buffer_size()
        return size

    def cut(self, reason: str) -> None:
        super().cut(reason)
        self.writer.channel.abort()

    def _transport_is_dirty(self) -> bool:
        return self.unsent() > 0

    def is_closing(self) -> bool:
        return self.writer.channel.is_closing()

    async def close(self) -> None:
        # The close is synchronous and runs even when the drain fails or is
        # cancelled. A transport left open keeps the daemon's work running.
        try:
            await self.drain()
        finally:
            if self.unsent():
                # `close` waits until the remote takes the rest, and one that reads nothing never does.
                self.writer.channel.abort()
            else:
                self.writer.close()


class UnixNixWriter(NixWriter):
    # `_write_to_transport` is sync, because the write linger of `ClientConn`
    # flushes from a loop callback, and the bytes must leave then. So it hands
    # them to the transport under the stream, which sends at once and keeps the
    # rest. `stream.send` cannot: it is a coroutine, and a loop turn per drain.
    # A cancelled drain loses nothing, since the transport still holds it all.
    def __init__(
        self,
        link: UnixLink,
        identifier: str = "unknown",
    ) -> None:
        super().__init__(identifier=identifier)
        self.stream = link.stream
        self._transport: asyncio.WriteTransport = link.stream._transport  # type: ignore[attr-defined]  # anyio's asyncio SocketStream
        # Two drains may wait at once, as on asyncio's `StreamWriter`; anyio's
        # send refuses a second sender.
        self._draining = anyio.Lock(fast_acquire=True)

    def _write_to_transport(self, data: bytes) -> None:
        # A transport the peer closed: uvloop drops the bytes while it closes and raises `RuntimeError` once it has
        # closed, and asyncio drops them with a log line. The peer is gone either way; the drain says `BrokenPipeError`.
        if self._transport.is_closing():
            raise BrokenPipeError(self.cut_reason or "the peer closed the connection")
        self.bytes_written += len(data)
        self._transport.write(data)

    async def _drain_transport(self) -> None:
        if not self._transport.get_write_buffer_size():
            return
        # An empty send waits for the transport to empty: anyio sets its
        # write buffer limit to zero, so the protocol pauses on any backlog.
        try:
            async with self._draining:
                await self.stream.send(b"")
        except (anyio.BrokenResourceError, anyio.ClosedResourceError) as ex:
            raise BrokenPipeError(str(ex) or type(ex).__name__) from ex
        if self.cut_reason is not None:
            raise BrokenPipeError(self.cut_reason)

    def unsent(self) -> int:
        return self._transport.get_write_buffer_size()

    def cut(self, reason: str) -> None:
        super().cut(reason)
        self._transport.abort()

    def _transport_is_dirty(self) -> bool:
        return self.unsent() > 0

    def is_closing(self) -> bool:
        return self._transport.is_closing()

    async def close(self) -> None:
        # As `SSHNixWriter.close`: the transport closes whatever the drain does.
        try:
            await self.drain()
        finally:
            try:
                await self.stream.aclose()
            finally:
                # A cancelled `aclose` leaves the transport to wait until a peer that reads nothing takes the rest.
                self._transport.abort()


async def stream_parse_nar(
    src: NixReader,
    dst: NixWriter,
    capture: bool = False,
) -> bytes | None:
    """Copy a NAR archive from src to dst by parsing the NAR structure.

    The NAR format is a sequence of length-prefixed, 8-byte-padded tokens.
    :class:`NarDepth` says where the NAR ends.

    If capture=True, returns the raw NAR bytes.
    """
    chunks: list[bytes] | None = [] if capture else None
    since_yield = 0

    async def _fwd_token() -> bytes:
        nonlocal since_yield
        """Read and forward one token, returning its raw data."""
        length: int = await src.read_uint64()
        dst.write_uint64(length)
        if chunks is not None:
            chunks.append(struct.pack("<Q", length))

        data: bytes = b""
        if length > _CHUNK_SIZE:
            # A file's contents, read whole, took its size in memory (#1702). A token this long is never one
            # `NarDepth` looks at, so it gets `b""`.
            remaining = length
            while remaining:
                piece = await src.readexactly(min(remaining, _CHUNK_SIZE))
                remaining -= len(piece)
                dst.write(piece)
                if chunks is not None:
                    chunks.append(piece)
                await dst.drain()
                await checkpoint()
        elif length > 0:
            data = await src.readexactly(length)
            dst.write(data)
            if chunks is not None:
                chunks.append(data)

        pad: int = _nar_pad(length)
        if pad:
            pad_data: bytes = await src.readexactly(pad)
            dst.write(pad_data)
            if chunks is not None:
                chunks.append(pad_data)

        # Backpressure and a guaranteed suspension, per chunk of bytes rather
        # than per token. Neither the read nor `write` reaches the event loop
        # on its own, so a NAR otherwise runs to its end with nothing else
        # scheduled. Per token would be far more often than that needs: a NAR
        # holding 8871 files carries tens of thousands of tokens of a few
        # bytes each, and a loop turn per 32 KiB frame rather than per 1 MiB
        # chunk already measured 2.5x the CPU in `forward_framed`.
        since_yield += 8 + length + pad
        if since_yield >= _CHUNK_SIZE:
            since_yield = 0
            await dst.drain()
            await checkpoint()

        return data

    depth = NarDepth()
    while not depth.step(await _fwd_token()):
        pass

    await dst.drain()

    if chunks is not None:
        return b"".join(chunks)
    return None


async def forward_framed(
    src: NixReader,
    dst: NixWriter,
    chunk_size: int = _CHUNK_SIZE,
    on_bytes: Callable[[int], None] | None = None,
) -> None:
    """Forward framed data (chunks terminated by size=0) from src to dst.

    Streams the data without buffering the entire payload in memory.
    Each chunk is: uint64 length + raw data, terminated by length=0.

    AddToStore (op 7) and AddToStoreNar (op 39) reach this. ``nix copy`` does
    not: that is AddMultipleToStore at protocol 1.32 and above,
    ``remote-store.cc:508``.

    **The frames that go out are not the frames that came in.** Nix frames
    with ``FramedSink``, a ``BufferedSink`` of 32 KiB (``serialise.hh:71,724``),
    and a frame boundary carries no meaning -- ``FramedSource`` reassembles the
    frames into one byte stream and never sees them (``serialise.hh:694``). So
    this gathers up to *chunk_size* of client frames into one outgoing frame.
    Measured on one 256 MiB path, this machine, uvloop: 8.6 ms/MiB frame for
    frame against 7.8 ms/MiB coalesced, and 206.9 MiB resident against 18.9.

    *on_bytes* takes each outgoing chunk's length. The caller passes its own
    counter rather than this naming one, because the op a transfer belongs to
    is known at the handler and not here.
    """
    pending: list[bytes] = []
    pending_size = 0

    async def _flush() -> None:
        nonlocal pending_size
        if not pending_size:
            return
        sent = pending_size
        dst.write_uint64(pending_size)
        dst.write(pending[0] if len(pending) == 1 else b"".join(pending))
        pending.clear()
        pending_size = 0
        # Backpressure. `write` hands the chunk to the transport and returns,
        # so without this the transport holds every byte the daemon has not
        # taken yet: measured peak/sent of 1.000 over 16 MiB in
        # tests/unit/test_forward_framed_stream.py.
        await dst.drain()
        # A guaranteed suspension, which `drain` is not: it returns without
        # reaching the loop below the high-water mark, and a read served from
        # a buffer never reaches it at all. The same test measured 0 turns of
        # the loop for a whole payload.
        await checkpoint()
        if on_bytes is not None:
            on_bytes(sent)

    while True:
        size = await src.read_uint64()
        if size == 0:
            break
        pending.append(await src.readexactly(size))
        pending_size += size
        if pending_size >= chunk_size:
            await _flush()

    await _flush()
    dst.write_uint64(0)
    await dst.drain()


async def send_framed(
    read: Callable[[int], Awaitable[bytes]],
    dst: NixWriter,
    chunk_size: int = _CHUNK_SIZE,
    on_bytes: Callable[[int], None] | None = None,
    go_on: Callable[[], Awaitable[bool]] | None = None,
) -> None:
    """:func:`forward_framed` from a byte source: ``read(n)`` gives at most n bytes, and ``b""`` at the end.

    The frames gather up to *chunk_size*, with the drain and the checkpoint
    per frame, for the reasons :func:`forward_framed` gives. *go_on* runs before each
    read; when it answers false, the send stops there, without the last frame.
    """
    pending: list[bytes] = []
    pending_size = 0
    done = False
    while not done:
        if go_on is not None and not await go_on():
            return
        data = await read(chunk_size - pending_size)
        if data:
            pending.append(data)
            pending_size += len(data)
        else:
            done = True
        if pending_size and (done or pending_size >= chunk_size):
            dst.write_uint64(pending_size)
            dst.write(pending[0] if len(pending) == 1 else b"".join(pending))
            await dst.drain()
            await checkpoint()
            if on_bytes is not None:
                on_bytes(pending_size)
            pending.clear()
            pending_size = 0
    dst.write_uint64(0)
    await dst.drain()


async def send_raw(
    read: Callable[[int], Awaitable[bytes]],
    dst: NixWriter,
    size: int,
    chunk_size: int = _CHUNK_SIZE,
    on_bytes: Callable[[int], None] | None = None,
) -> None:
    """:func:`forward_raw` from a byte source: exactly *size* bytes, or :exc:`EOFError`."""
    remaining = size
    while remaining > 0:
        chunk = await read(min(remaining, chunk_size))
        if not chunk:
            raise EOFError(f"the source ended, {remaining} of {size} bytes unsent")
        dst.write(chunk)
        await dst.drain()
        await checkpoint()
        remaining -= len(chunk)
        if on_bytes is not None:
            on_bytes(len(chunk))


async def forward_raw(
    src: NixReader,
    dst: NixWriter,
    size: int,
    chunk_size: int = _CHUNK_SIZE,
    on_bytes: Callable[[int], None] | None = None,
    on_chunk: Callable[[bytes], None] | None = None,
) -> None:
    """Forward exactly *size* unframed bytes from src to dst.

    The serving direction of a NAR: pynixd reads from the local daemon, which
    is a Unix socket that is nearly always ready, and writes to the client.
    Neither end reaches the event loop on its own, so the drain and the
    checkpoint per chunk are what keep the process answering while a closure
    moves. See :func:`forward_framed`.

    *on_bytes* takes each chunk's length. The caller passes its own counter
    rather than this naming one, because the op a transfer belongs to is
    known at the handler and not here. *on_chunk* sees each chunk itself.
    """
    remaining = size
    while remaining > 0:
        to_read = min(remaining, chunk_size)
        chunk = await src.readexactly(to_read)
        if on_chunk is not None:
            on_chunk(chunk)
        dst.write(chunk)
        await dst.drain()
        await checkpoint()
        remaining -= to_read
        if on_bytes is not None:
            on_bytes(len(chunk))


class FramedReader(NixReader):
    """Reassembles framed chunks into a logical byte stream.

    Reads [uint64 size][data]... [uint64 0] from a DaemonReader and
    presents a readexactly() interface. Inherits from NixReader so it
    can be passed directly to code expecting a NixReader.

    This allows parsing structured data (PathInfo, NAR tokens, etc.)
    from inside framed payloads without buffering the entire payload.
    """

    def __init__(self, src: NixReader) -> None:
        super().__init__()
        self._src = src
        self.budget = src.budget
        self._buf = bytearray()
        self._pos = 0
        self._eof = False
        self._left = 0
        """Bytes of the current frame not read from :attr:`_src` yet."""
        self._payload_bytes = 0

    @property
    def wire_bytes(self) -> int:
        """The payload bytes read from :attr:`_src` so far: what the link carried, apart from the frame headers."""
        return self._payload_bytes

    def _compact(self) -> None:
        if self._pos > 0:
            del self._buf[: self._pos]
            self._pos = 0

    async def _piece(self) -> bytes:
        """The next :data:`FRAME_PIECE` bytes at most of the stream, ``b""`` at its end.

        The peer declares each frame's size; reading a frame whole would let one header of 2^40 bytes fill memory
        before any limit of the caller sees a byte.
        """
        if self._eof:
            return b""
        while self._left == 0:
            self._left = await self._src.read_uint64()
            if self._left == 0:
                self._eof = True
                return b""
        data = await self._src.readexactly(min(self._left, FRAME_PIECE))
        self._left -= len(data)
        self._payload_bytes += len(data)
        return data

    async def readexactly(self, n: int) -> bytes:
        while (len(self._buf) - self._pos) < n:
            data = await self._piece()
            if not data:
                have = len(self._buf) - self._pos
                raise EOFError(f"Framed stream ended, need {n} bytes, have {have}")
            self._buf.extend(data)
        result = bytes(self._buf[self._pos : self._pos + n])
        self._pos += n
        if self._pos > 64 * 1024:
            self._compact()
        return result

    async def next_chunk(self) -> bytes:
        """What is buffered, else the next frame, :data:`FRAME_PIECE` bytes at most; ``b""`` at the end.

        A reader on another thread pays one hop per call, so a frame is the unit, not a token.
        """
        if self._pos < len(self._buf):
            rest = bytes(self._buf[self._pos :])
            self._buf.clear()
            self._pos = 0
            return rest
        return await self._piece()

    async def read(self, n: int) -> bytes:
        """At most *n* bytes of the next frame, ``b""`` at the end: the store engine's ``Source``."""
        chunk = await self.next_chunk()
        if len(chunk) > n:
            self.unread(chunk[n:])
            return chunk[:n]
        return chunk

    def unread(self, data: bytes) -> None:
        """Put *data* back in front of the stream: what a reader took past the end of its own record."""
        if data:
            self._buf[: self._pos] = data
            self._pos = 0

    async def skip(self, n: int) -> None:
        """Discard *n* bytes of the stream, a frame at a time."""
        while n > 0:
            chunk = await self.next_chunk()
            if not chunk:
                raise EOFError(f"Framed stream ended, need {n} more bytes")
            if len(chunk) > n:
                self.unread(chunk[n:])
            n -= min(n, len(chunk))

    async def ensure_eof(self) -> None:
        """Read until the end of the framed stream (size=0).

        Discards any remaining data in the current framed stream.
        This is important to ensure the underlying reader is positioned
        correctly for the next operation.
        """
        # Data still in _buf does not matter: for protocol sync, seeing the 0 frame from _src is what matters.
        while await self._piece():
            pass

    async def is_dirty(self) -> bool:
        if self._pos < len(self._buf):
            return True
        return await self._src.is_dirty()

    @property
    def at_eof(self) -> bool:
        return self._eof and self._pos == len(self._buf)


class FramedWriter(NixWriter):
    """Buffers writes and emits framed chunks to an underlying writer.

    Framed format: [uint64 size][data]... [uint64 0] (terminator).
    Call finalize() when done to flush remaining data and write terminator.
    """

    def __init__(
        self,
        dst: NixWriter,
    ) -> None:
        super().__init__(identifier=dst.identifier)
        self._dst = dst

    def write_bytes(self, data: bytes) -> None:
        self._dst.write(data)

    def write(self, data: bytes) -> None:
        self._dst.write_uint64(len(data))
        self._dst.write(data)

    async def drain(self) -> None:
        """Drain the writer underneath, which is the one holding the bytes.

        :meth:`NixWriter.drain` would call this object's own :meth:`_drain_transport`, and
        a FramedWriter has no transport -- it writes through :attr:`_dst`.
        """
        await self._dst.drain()

    async def finalize(self) -> None:
        self._dst.write_uint64(0)  # terminator
        await self._dst.drain()
