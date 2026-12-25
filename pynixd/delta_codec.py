"""The codecs of a delta's streams (:class:`~pynixd.daemon_extensions.delta.DeltaCodec`, ``docs/design/delta-transfer.md``,
*Compression*).

Under :attr:`DeltaCodec.ZSTD` the payload of the Nix framing is a run of zstd frames, each one piece of at most
:data:`~pynixd.wire.FRAME_PIECE` bytes with its content size in its header. The Nix frames and the zstd frames are cut
independently, so the sender keeps :func:`~pynixd.wire.send_framed`. Independent frames cost little: level 1's window
is 512 KiB, half a piece.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Final

import anyio.to_thread
import zstandard

from .daemon_extensions.delta import DeltaCodec
from .wire import FRAME_PIECE, FramedReader

if TYPE_CHECKING:
    from collections.abc import Generator, Iterator

    from .wire import NixReader

ZSTD_LEVEL: Final = 1
"""Measured on 2026-12-21: 2.9 times on Chromium binaries at 318 MiB/s on one thread (nixidae/nixidae#1976)."""

_BLOCK_MAX: Final = 128 * 1024
"""``ZSTD_BLOCKSIZE_MAX``: no block of a valid frame holds more."""

_FRAME_MAX: Final = FRAME_PIECE + FRAME_PIECE // 16
"""The most compressed bytes a frame of one piece may take: raw blocks and their headers stay far below it."""

_PREFIX: Final = 5
"""``ZSTD_FRAMEHEADERSIZE_PREFIX``: the bytes that give the size of the whole frame header."""


class ZstdFrameError(ValueError):
    """A peer sent a zstd frame the codec refuses. A delta that meets one falls back to the NAR."""


def compressed(pieces: Iterator[bytes]) -> Generator[bytes]:
    """*pieces* cut into pieces of :data:`FRAME_PIECE` bytes, each one zstd frame that names its content size.

    It blocks: run it on a worker thread, as :func:`~pynixd_store.source.on_a_thread` does.
    """
    compressor = zstandard.ZstdCompressor(level=ZSTD_LEVEL, write_content_size=True)
    pending = bytearray()
    for piece in pieces:
        pending += piece
        while len(pending) >= FRAME_PIECE:
            yield compressor.compress(pending[:FRAME_PIECE])
            del pending[:FRAME_PIECE]
    if pending:
        yield compressor.compress(pending)


def pieces_for(codec: DeltaCodec, pieces: Generator[bytes]) -> Generator[bytes]:
    """*pieces* as *codec* sends them."""
    if codec == DeltaCodec.ZSTD:
        return compressed(pieces)
    return pieces


def framed_reader(codec: DeltaCodec, src: NixReader) -> FramedReader:
    """The reader of a framed stream that *codec* encoded."""
    if codec == DeltaCodec.ZSTD:
        return ZstdFramedReader(src)
    return FramedReader(src)


class ZstdFramedReader(FramedReader):
    """A framed stream of zstd frames, read as the bytes they hold.

    Each frame is read whole through the plain framing, its blocks walked by their headers, and decompressed on a
    worker thread into at most :data:`FRAME_PIECE` bytes. A frame that hides its size or exceeds one piece is refused
    before its decompression: a peer cannot make the reader hold more than one piece.
    """

    def __init__(self, src: NixReader) -> None:
        super().__init__(src)
        self._frames = FramedReader(src)
        self._zstd = zstandard.ZstdDecompressor()

    @property
    def wire_bytes(self) -> int:
        return self._frames.wire_bytes

    async def _piece(self) -> bytes:
        if self._eof:
            return b""
        first = await self._frames.next_chunk()
        if not first:
            self._eof = True
            return b""
        self._frames.unread(first)
        frame = await self._frame()
        return await anyio.to_thread.run_sync(self._decompress, frame)

    async def _frame(self) -> bytes:
        read = self._frames.readexactly
        frame = bytearray(await read(_PREFIX))
        try:
            frame += await read(zstandard.frame_header_size(bytes(frame)) - _PREFIX)
            size = zstandard.frame_content_size(bytes(frame))
            checksum = zstandard.get_frame_parameters(bytes(frame)).has_checksum
        except zstandard.ZstdError as error:
            raise ZstdFrameError(f"not a zstd frame: {error}") from error
        if not 0 < size <= FRAME_PIECE:
            raise ZstdFrameError(f"a zstd frame of content size {size}, not 1 to {FRAME_PIECE}")
        last = False
        while not last:
            header = await read(3)
            value = int.from_bytes(header, "little")
            last = bool(value & 1)
            kind = (value >> 1) & 3
            block = value >> 3
            if kind == 3 or block > _BLOCK_MAX:
                raise ZstdFrameError(f"a zstd block of type {kind} and size {block}")
            frame += header
            frame += await read(1 if kind == 1 else block)
            if len(frame) > _FRAME_MAX:
                raise ZstdFrameError(f"a zstd frame over {_FRAME_MAX} bytes")
        if checksum:
            frame += await read(4)
        return bytes(frame)

    def _decompress(self, frame: bytes) -> bytes:
        try:
            return self._zstd.decompress(frame, max_output_size=FRAME_PIECE, allow_extra_data=False)
        except zstandard.ZstdError as error:
            raise ZstdFrameError(f"a zstd frame that does not decompress: {error}") from error
