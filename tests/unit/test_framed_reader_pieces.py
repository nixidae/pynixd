"""A frame's declared size does not decide what :class:`FramedReader` holds in memory.

A delta's manifest and positions have caps (``pynixd.delta``), and a frame read whole ran ahead of them: one
header of 2^40 bytes made the reader ask its source for all of it before the cap saw a byte.
"""

from __future__ import annotations

import struct

from pynixd.wire import FRAME_PIECE, BytesReader, BytesWriter, FramedReader, FramedWriter, NixReader


class Endless(NixReader):
    """One frame header of 2^40 bytes, then as many zero bytes as asked for; counts what it served."""

    def __init__(self) -> None:
        super().__init__()
        self.head = struct.pack("<Q", 1 << 40)
        self.served = 0

    async def readexactly(self, n: int) -> bytes:
        head, self.head = self.head[:n], self.head[n:]
        self.served += n
        return head + bytes(n - len(head))


async def test_a_declared_frame_is_read_a_piece_at_a_time() -> None:
    src = Endless()
    frames = FramedReader(src)
    chunk = await frames.next_chunk()
    assert len(chunk) == FRAME_PIECE
    assert src.served == 8 + FRAME_PIECE
    await frames.readexactly(10)
    assert src.served == 8 + 2 * FRAME_PIECE


async def test_a_frame_over_one_piece_reads_back_whole() -> None:
    payload = bytes(range(256)) * (FRAME_PIECE // 256 * 2 + 3)
    w = BytesWriter()
    w.write_uint64(len(payload))
    w.write(payload)
    w.write_uint64(5)
    w.write(b"tail!")
    w.write_uint64(0)
    w.write_uint64(42)

    frames = FramedReader(BytesReader(w.get_bytes()))
    got = b""
    while chunk := await frames.next_chunk():
        got += chunk
    assert got == payload + b"tail!"

    src = BytesReader(w.get_bytes())
    frames = FramedReader(src)
    assert await frames.readexactly(len(payload) + 3) == payload + b"tai"
    await frames.ensure_eof()
    assert await src.read_uint64() == 42


async def test_ensure_eof_skips_a_large_frame() -> None:
    w = BytesWriter()
    fw = FramedWriter(w)
    fw.write(bytes(3 * FRAME_PIECE + 1))
    await fw.finalize()
    w.write_uint64(7)
    src = BytesReader(w.get_bytes())
    await FramedReader(src).ensure_eof()
    assert await src.read_uint64() == 7
