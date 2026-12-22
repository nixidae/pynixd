"""The zstd codec of a delta's streams: one zstd frame per piece of at most :data:`FRAME_PIECE` bytes, read through
the Nix framing in any cut (``docs/design/delta-transfer.md``, *Compression*; nixidae/nixidae#1976)."""

from __future__ import annotations

import os
import struct

import pytest
import zstandard

from pynixd.delta_codec import ZstdFramedReader, compressed, framed_reader, pieces_for
from pynixd.serde import DeltaCodec
from pynixd.wire import FRAME_PIECE, BytesReader, FramedReader

_TEXT = b"the same line of a source file, many times over\n" * 60_000
_PAYLOAD = _TEXT + os.urandom(300_000) + _TEXT[:12345]


def _framed(payload: bytes, frame: int) -> bytes:
    chunks = [payload[i : i + frame] for i in range(0, len(payload), frame)]
    return b"".join(struct.pack("<Q", len(c)) + c for c in chunks) + struct.pack("<Q", 0)


def _pieces(payload: bytes, size: int) -> list[bytes]:
    return [payload[i : i + size] for i in range(0, len(payload), size)]


async def _all(frames: FramedReader) -> bytes:
    out = bytearray()
    while chunk := await frames.next_chunk():
        out += chunk
    return bytes(out)


@pytest.mark.parametrize("frame", [1, 7, 4096, FRAME_PIECE, 3 * FRAME_PIECE])
@pytest.mark.parametrize("piece", [1000, FRAME_PIECE + 17])
async def test_any_cut_of_the_framing_reads_back_the_stream(frame: int, piece: int) -> None:
    """The Nix frames and the zstd frames are cut independently: a sender may gather reads into one frame."""
    wire = b"".join(compressed(iter(_pieces(_PAYLOAD, piece))))
    frames = ZstdFramedReader(BytesReader(_framed(wire, frame)))

    assert await _all(frames) == _PAYLOAD
    assert frames.at_eof
    assert frames.wire_bytes == len(wire)


def test_each_zstd_frame_holds_at_most_one_piece_and_names_its_size() -> None:
    for frame in compressed(iter([_PAYLOAD])):
        size = zstandard.frame_content_size(frame)
        assert 0 < size <= FRAME_PIECE


async def test_compression_is_what_crosses() -> None:
    wire = b"".join(compressed(iter([_TEXT])))

    assert len(wire) < len(_TEXT) // 10


async def test_the_plain_codec_is_the_plain_framing() -> None:
    frames = framed_reader(DeltaCodec.NONE, BytesReader(_framed(_PAYLOAD, 4096)))

    assert type(frames) is FramedReader
    assert await _all(frames) == _PAYLOAD
    assert frames.wire_bytes == len(_PAYLOAD)
    assert list(pieces_for(DeltaCodec.NONE, (p for p in [b"a", b"b"]))) == [b"a", b"b"]


async def test_the_zstd_codec_round_trips() -> None:
    wire = b"".join(pieces_for(DeltaCodec.ZSTD, (p for p in _pieces(_PAYLOAD, 5000))))

    assert await _all(framed_reader(DeltaCodec.ZSTD, BytesReader(_framed(wire, 9999)))) == _PAYLOAD


async def test_an_empty_stream_is_an_empty_stream() -> None:
    frames = ZstdFramedReader(BytesReader(_framed(b"".join(compressed(iter([]))), 10)))

    assert await _all(frames) == b""
    assert frames.at_eof


def _refused(wire: bytes) -> FramedReader:
    return ZstdFramedReader(BytesReader(_framed(wire, 4096)))


async def test_a_frame_without_its_content_size_is_refused() -> None:
    """The size bounds the decompression: without it, one frame could expand without limit."""
    wire = zstandard.ZstdCompressor(write_content_size=False).compress(b"x" * 1000)
    with pytest.raises(ValueError, match="content size"):
        await _all(_refused(wire))


async def test_a_frame_over_one_piece_is_refused() -> None:
    wire = zstandard.ZstdCompressor().compress(b"x" * (FRAME_PIECE + 1))
    with pytest.raises(ValueError, match="content size"):
        await _all(_refused(wire))


async def test_an_empty_frame_is_refused() -> None:
    """An empty piece would read as the end of the stream."""
    wire = zstandard.ZstdCompressor().compress(b"")
    with pytest.raises(ValueError, match="content size"):
        await _all(_refused(wire))


async def test_bytes_that_are_no_zstd_frame_are_refused() -> None:
    wire = b"".join(compressed(iter([_TEXT]))) + b"not a frame at all"
    with pytest.raises(ValueError):
        await _all(_refused(wire))


async def test_a_stream_cut_inside_a_frame_is_refused() -> None:
    wire = b"".join(compressed(iter([_TEXT])))
    with pytest.raises(EOFError):
        await _all(_refused(wire[:-3]))


async def test_a_frame_whose_blocks_lie_about_its_size_is_refused() -> None:
    """The header says one size, the blocks hold another: zstd refuses it, and nothing past the cap is written."""
    small = zstandard.ZstdCompressor(level=1).compress(b"y" * 1000)
    big = zstandard.ZstdCompressor(level=1, write_content_size=False).compress(os.urandom(4000))
    header = zstandard.frame_header_size(small)
    wire = small[:header] + big[zstandard.frame_header_size(big) :]
    with pytest.raises(ValueError):
        await _all(_refused(wire))
