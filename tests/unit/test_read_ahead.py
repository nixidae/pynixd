"""`binary_cache.read_ahead`: a cache NAR decoded ahead of its reader by a task of the store (nixidae/nixidae#1942)."""

from __future__ import annotations

import bz2
import contextlib
import gzip
import io
import lzma
import random
import time
import tracemalloc
from typing import TYPE_CHECKING

import anyio
import anyio.from_thread
import anyio.to_thread
import brotli
import lz4.frame
import pytest
import zstandard as zstd

from pynixd.store.binary_cache import NAR_PIECE, open_codec, pull, read_ahead
from pynixd_store.background import Background

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, AsyncIterator, Buffer, Callable

PAYLOAD = random.Random(1942).randbytes(3 * NAR_PIECE) + b"x" * (2 * NAR_PIECE + 17)
"""Five pieces and a bit: some that compress, some that do not."""


def _zstd_frames(data: bytes) -> bytes:
    """`ZstdMultiFrameCompressionSink`: one independent frame for each MiB."""
    return b"".join(zstd.ZstdCompressor().compress(data[i : i + NAR_PIECE]) for i in range(0, len(data), NAR_PIECE))


COMPRESS: dict[str, tuple[str, Callable[[bytes], bytes]]] = {
    "xz": ("xz", lzma.compress),
    "lzma": ("lzma", lambda data: lzma.compress(data, format=lzma.FORMAT_ALONE)),
    "bzip2": ("bzip2", bz2.compress),
    "gzip": ("gzip", gzip.compress),
    "br": ("br", brotli.compress),
    "lz4": ("lz4", lz4.frame.compress),
    "zstd": ("zstd", lambda data: zstd.ZstdCompressor().compress(data)),
    "zstd-frames": ("zstd", _zstd_frames),
}
"""Each name pynixd decodes, and the library that writes it; `zstd-frames` as Nix writes zstd."""

ENCODED = {case: compress(PAYLOAD) for case, (_name, compress) in COMPRESS.items()}


class _Object(io.BytesIO):
    """A cache object that records its close."""

    shut = False

    def close(self) -> None:
        self.shut = True
        super().close()


def _pull(case: str, data: bytes) -> tuple[AsyncGenerator[bytes], _Object]:
    raw = _Object(data)
    return pull(open_codec(COMPRESS[case][0], io.BufferedReader(raw))), raw  # type: ignore[arg-type]  # a BytesIO reads as a file does


async def _joined(pieces: AsyncGenerator[bytes]) -> bytes:
    out = bytearray()
    async with contextlib.aclosing(pieces):
        async for piece in pieces:
            out += piece
    return bytes(out)


@contextlib.asynccontextmanager
async def _store() -> AsyncIterator[Background]:
    background = Background("test store")
    async with background.running():
        yield background


@pytest.mark.parametrize("case", sorted(COMPRESS))
async def test_every_codec_reads_back(case: str) -> None:
    async with _store() as background:
        pieces, raw = _pull(case, ENCODED[case])
        assert await _joined(read_ahead(pieces, background)) == PAYLOAD
    assert raw.shut


async def _outcome(pieces: AsyncGenerator[bytes]) -> bytes | tuple[type[Exception], str]:
    try:
        return await _joined(pieces)
    except Exception as error:  # noqa: BLE001 -- the test compares two outcomes, whatever they are
        return type(error), str(error)


@pytest.mark.parametrize("case", sorted(COMPRESS))
async def test_a_truncated_stream_ends_as_pull_ends_it(case: str) -> None:
    """The codec's error as itself, `BucketObjectDamaged` mostly, never in an `ExceptionGroup`."""
    cut = ENCODED[case][: len(ENCODED[case]) // 2]
    plain = await _outcome(_pull(case, cut)[0])
    async with _store() as background:
        pieces, raw = _pull(case, cut)
        assert await _outcome(read_ahead(pieces, background)) == plain
    assert raw.shut
    assert plain != PAYLOAD


async def test_an_early_stop_with_a_full_queue_closes_the_codec() -> None:
    async with _store() as background:
        pieces, raw = _pull("zstd-frames", ENCODED["zstd-frames"])
        ahead = read_ahead(pieces, background, depth=1)
        assert len(await anext(ahead)) == NAR_PIECE
        # The task decodes until the queue is full, and waits to send.
        await anyio.wait_all_tasks_blocked()
        assert not raw.shut
        await ahead.aclose()
        assert raw.shut


class _StalledSocket(io.RawIOBase):
    """A response body whose server sends nothing more, read as `_SocketReader` reads one: through the loop."""

    def __init__(self) -> None:
        self.waiting = anyio.Event()
        self.shut = False

    def readable(self) -> bool:
        return True

    def readinto(self, buffer: Buffer) -> int:
        anyio.from_thread.run_sync(self.waiting.set)
        anyio.from_thread.run(anyio.sleep_forever)
        return 0

    def close(self) -> None:
        self.shut = True
        super().close()


async def test_a_cancel_reaches_a_codec_that_waits_on_its_socket() -> None:
    socket = _StalledSocket()
    async with _store() as background:
        ahead = read_ahead(pull(open_codec("xz", io.BufferedReader(socket))), background)
        with anyio.move_on_after(30) as waited:
            async with anyio.create_task_group() as group:

                async def reader() -> None:
                    await anext(ahead)

                group.start_soon(reader)
                await socket.waiting.wait()
                group.cancel_scope.cancel()
        assert not waited.cancelled_caught
        with anyio.fail_after(5):
            await ahead.aclose()
        assert socket.shut


async def test_a_store_that_closes_mid_stream_ends_no_stream_cleanly() -> None:
    """A truncated NAR must not read as a whole one: the store's close cancels the task, and the reader raises."""
    background = Background("test store")
    pieces, raw = _pull("zstd-frames", ENCODED["zstd-frames"])
    ahead = read_ahead(pieces, background, depth=1)
    async with background.running():
        await anext(ahead)
        await background.aclose()
    with pytest.raises(RuntimeError, match="closed before its NAR stream ended"):
        async for _ in ahead:
            pass
    assert raw.shut


async def test_a_store_outside_its_async_with_reads_inline() -> None:
    pieces, raw = _pull("xz", ENCODED["xz"])
    assert await _joined(read_ahead(pieces, Background("test store"))) == PAYLOAD
    assert raw.shut


async def test_the_queue_bounds_what_a_slow_reader_holds() -> None:
    """64 MiB that a slow reader takes a piece at a time: what the task decoded and holds stays near *depth* pieces."""
    zeros = zstd.ZstdCompressor().compress(bytes(64 * NAR_PIECE))
    async with _store() as background:
        tracemalloc.start()
        try:
            async with contextlib.aclosing(read_ahead(_pull("zstd", zeros)[0], background, depth=2)) as ahead:
                async for _ in ahead:
                    await anyio.to_thread.run_sync(time.sleep, 0.002)
            _now, peak = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()
    # Not near *depth* + 3 pieces: the guest's per-test profiler and logs count too (peak 9.0 MiB there). A queue
    # with no bound holds most of the 64 MiB.
    assert peak < 16 * NAR_PIECE
