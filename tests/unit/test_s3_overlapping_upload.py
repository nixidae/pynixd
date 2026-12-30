"""How :meth:`S3Bucket.upload` reads ahead and asks again. ``docs/design/fast-uploads.md``."""

from __future__ import annotations

import contextlib
import hashlib
import os
import threading
from typing import TYPE_CHECKING, Any, cast

import aiohttp
import anyio
import pytest
import zstandard
from aiohttp import web

from pynixd.config import ImpureCacheBucketSpec, S3BinaryCacheSpec
from pynixd.exceptions import CacheFault
from pynixd.store import s3_bucket
from pynixd.store.s3_bucket import S3Bucket
from pynixd.store.s3_upload import compressor
from pynixd_store.nar_fs import dump_path
from pynixd_store.source import CHUNK, Pieces, gathered
from pynixd_store.utils import nix32_encode
from tests._conftest.signed_bucket import signed_bucket

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, AsyncIterator, Generator
    from pathlib import Path

    from tests._conftest.signed_bucket import SignedBucket

pytestmark = pytest.mark.anyio

PART = 5 * CHUNK
NAR = os.urandom(12 * CHUNK)


async def _pieces(data: bytes = NAR) -> AsyncGenerator[bytes]:
    for at in range(0, len(data), CHUNK):
        yield data[at : at + CHUNK]


@contextlib.asynccontextmanager
async def _open(monkeypatch: pytest.MonkeyPatch, home: Path) -> AsyncIterator[tuple[SignedBucket, S3Bucket]]:
    monkeypatch.setattr(s3_bucket, "AGAIN_AFTER", (0.01, 0.01))
    async with signed_bucket(monkeypatch, home) as there, aiohttp.ClientSession() as session:
        bucket = S3Bucket(
            f"{there.endpoint}/cache/", key="", region="us-east-1", profile=None, label="b", session=lambda: session,
            chunk_size=PART, parts_in_flight=4, key_write_interval=0, compression_threads=2,
        )  # fmt: skip
        await bucket.start()
        yield there, bucket


def _refuse(method: str, times: int) -> Any:
    left = [times]

    def instead(asked: str, _key: str) -> web.Response | None:
        if asked != method or not left[0]:
            return None
        left[0] -= 1
        return web.Response(status=503)

    return instead


def test_small_pieces_are_joined_and_the_generator_is_closed(tmp_path: Path) -> None:
    for number in range(300):
        (tmp_path / f"{number:03d}").write_bytes(b"x" * 3000)
    pieces = list(gathered(dump_path(tmp_path), 1 << 18))
    assert b"".join(pieces) == b"".join(dump_path(tmp_path))
    assert min(map(len, pieces[:-1])) >= 1 << 18
    closed: list[bool] = []

    def source() -> Generator[bytes]:
        try:
            yield b"one"
            yield b"two"
        finally:
            closed.append(True)

    joined = gathered(source(), 1)
    assert next(joined) == b"one"
    joined.close()
    assert closed == [True]


@pytest.mark.parametrize("data", [NAR, NAR[:1000], b""], ids=["parts", "one PUT", "empty"])
@pytest.mark.parametrize("method", ["PUT", "POST"])
async def test_a_write_that_fails_twice_goes_through(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, method: str, data: bytes
) -> None:
    async with _open(monkeypatch, tmp_path) as (there, bucket):
        # A POST that starts an upload may go again, and the one that ends it may not: it comes third here.
        there.instead = _refuse(method, 2)
        digest = await bucket.upload("one", Pieces(_pieces(data)), size=len(data), compression="zstd")
        assert digest.size == len(there.objects["one"])
        assert zstandard.ZstdDecompressor().stream_reader(there.objects["one"]).read() == data
        assert there.parts == {}


async def test_a_bucket_that_only_refuses_fails_the_upload(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    async with _open(monkeypatch, tmp_path) as (there, bucket):
        there.instead = _refuse("PUT", 1000)
        with pytest.raises(CacheFault, match="503"):
            await bucket.upload("one", Pieces(_pieces()), size=len(NAR), compression="none")
        assert (there.objects, there.parts) == ({}, {})


async def test_an_upload_starts_again_only_after_an_answer(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    async with _open(monkeypatch, tmp_path) as (_there, bucket):
        tries: list[int] = []

        async def lost() -> None:
            tries.append(1)
            raise CacheFault("no answer")

        with pytest.raises(CacheFault):
            await bucket._again(lost, unanswered=False)  # noqa: SLF001 -- a lost answer to one request of an upload
        assert len(tries) == 1
        with pytest.raises(CacheFault):
            await bucket._again(lost)  # noqa: SLF001 -- as above
        assert len(tries) == 4


async def test_the_next_piece_is_read_while_one_compresses(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    second = threading.Event()

    class Waits:
        def compress(self, data: bytes) -> bytes:
            assert second.wait(10), "the read waited for the compression"
            return data

        def flush(self) -> bytes:
            return b""

    async def pieces() -> AsyncGenerator[bytes]:
        yield b"one"
        second.set()
        yield b"two"

    monkeypatch.setattr(s3_bucket, "compressor", lambda _compression: Waits())
    async with _open(monkeypatch, tmp_path) as (there, bucket):
        await bucket.upload("one", Pieces(pieces()), size=6, compression="none")
        assert there.objects["one"] == b"onetwo"


@pytest.mark.parametrize(
    ("data", "want"),
    [
        (os.urandom(9 * CHUNK), {"level": 1}),
        (b"text" * (9 * CHUNK // 4), {"threads": 0}),
        (b"text" * (32 * CHUNK // 4), {"threads": 2}),
        (os.urandom(8 * CHUNK), {}),
    ],
    ids=["does not shrink", "medium", "large", "small"],
)
async def test_the_compression_follows_the_nar(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, data: bytes, want: dict[str, int]
) -> None:
    asked: list[dict[str, int]] = []

    def noted(compression: Any, **how: int) -> Any:
        asked.append(how)
        return compressor(compression, **how)

    monkeypatch.setattr(s3_bucket, "compressor", noted)
    async with _open(monkeypatch, tmp_path) as (there, bucket):
        digest = await bucket.upload("one", Pieces(_pieces(data)), size=len(data), compression="zstd")
        assert asked == [want]
        packed = there.objects["one"]
        assert (digest.size, digest.nix32) == (len(packed), nix32_encode(hashlib.sha256(packed).digest()))
        assert zstandard.ZstdDecompressor().decompressobj().decompress(packed) == data, "one frame has it all"


def test_only_a_pool_compresses_with_threads() -> None:
    url = "s3://name/prefix?region=eu-north-1"
    pool = ImpureCacheBucketSpec(url=url, publish_from=1).results()
    assert (pool.compression_threads, pool.parts_in_flight) == (8, 32)
    assert S3BinaryCacheSpec(bucket="name").compression_threads == 0, "the cold tier uploads 16 paths at once"


@pytest.mark.parametrize("after", [1, 8], ids=["before the first part", "after it"])
async def test_a_read_that_fails_leaves_nothing_and_its_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, after: int
) -> None:
    async def pieces() -> AsyncGenerator[bytes]:
        for _ in range(after):
            yield NAR[:CHUNK]
        raise ValueError("the file shrank")

    async with _open(monkeypatch, tmp_path) as (there, bucket):
        with pytest.raises(ValueError, match="shrank"):
            await bucket.upload("one", Pieces(pieces()), size=len(NAR), compression="none")
        assert (there.objects, there.parts) == ({}, {})


async def test_a_compressor_that_fails_ends_the_reader(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    class Fails:
        def compress(self, data: bytes) -> bytes:
            raise ValueError(f"no room for {len(data)}")

    monkeypatch.setattr(s3_bucket, "compressor", lambda _compression: cast("Any", Fails()))
    async with _open(monkeypatch, tmp_path) as (there, bucket):
        with anyio.fail_after(10), pytest.raises(ValueError, match="no room"):
            await bucket.upload("one", Pieces(_pieces()), size=len(NAR), compression="none")
        assert there.objects == {}


async def test_a_cancel_while_a_read_blocks_ends_the_upload(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    blocked = anyio.Event()
    closed: list[bool] = []

    async def pieces() -> AsyncGenerator[bytes]:
        try:
            for at in range(8):
                yield NAR[at * CHUNK : (at + 1) * CHUNK]
            blocked.set()
            await anyio.sleep_forever()
        finally:
            closed.append(True)

    async with _open(monkeypatch, tmp_path) as (there, bucket):
        with anyio.fail_after(10):
            async with anyio.create_task_group() as tg:

                async def upload() -> None:
                    async with Pieces(pieces()) as nar:
                        await bucket.upload("one", nar, size=len(NAR), compression="none")

                tg.start_soon(upload)
                await blocked.wait()
                tg.cancel_scope.cancel()
        assert (there.objects, there.parts, closed) == ({}, {}, [True])
