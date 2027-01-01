"""Which writes to one object of a bucket wait for each other. ``docs/design/object-write-gate.md``."""

from __future__ import annotations

import contextlib
import os
import time
from typing import TYPE_CHECKING

import aiohttp
import anyio
import pytest

from pynixd.config import ImpureCacheBucketSpec, S3BinaryCacheSpec
from pynixd.exceptions import CacheFault
from pynixd.store import s3_bucket
from pynixd.store.s3_bucket import S3Bucket, write_interval
from pynixd_store.source import CHUNK, Pieces
from tests._conftest.signed_bucket import signed_bucket

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, AsyncIterator
    from pathlib import Path

    from tests._conftest.signed_bucket import SignedBucket

pytestmark = pytest.mark.anyio

LATE_S = 0.3
"""The test's :data:`LATE_WRITE_S`: long enough to tell from no pause on a busy host."""


@contextlib.asynccontextmanager
async def _open(
    monkeypatch: pytest.MonkeyPatch, home: Path, interval: float = 0
) -> AsyncIterator[tuple[SignedBucket, S3Bucket]]:
    monkeypatch.setattr(s3_bucket, "AGAIN_AFTER", ())
    monkeypatch.setattr(s3_bucket, "LATE_WRITE_S", LATE_S)
    async with signed_bucket(monkeypatch, home) as there, aiohttp.ClientSession() as session:
        bucket = S3Bucket(
            f"{there.endpoint}/cache/", key="", region="us-east-1", profile=None, label="b", session=lambda: session,
            chunk_size=5 * CHUNK, parts_in_flight=4, key_write_interval=interval,
        )  # fmt: skip
        await bucket.start()
        yield there, bucket


@pytest.mark.parametrize(
    ("where", "interval"),
    [
        ({"endpoint": "https://account.r2.cloudflarestorage.com"}, 1.0),
        ({"endpoint": "https://account.eu.r2.cloudflarestorage.com:443", "addressing_style": "virtual"}, 1.0),
        ({"endpoint": "Account.R2.CloudflareStorage.com"}, 1.0),
        ({}, 0.0),
        ({"endpoint": "http://rgw.rook-ceph.svc:80"}, 0.0),
        ({"endpoint": "https://account.r2.cloudflarestorage.com.example.org"}, 0.0),
        ({"endpoint": "https://notr2.cloudflarestorage.com"}, 0.0),
        ({"endpoint": "http://rgw", "bucket": "r2.cloudflarestorage.com"}, 0.0),
        ({"endpoint": "https://account.r2.cloudflarestorage.com", "key_write_interval": 0}, 0.0),
        ({"endpoint": "http://rgw", "key_write_interval": 1}, 1.0),
    ],
    ids=["R2", "R2 with jurisdiction, virtual", "R2 in capitals", "AWS", "Ceph", "R2 in front", "R2 in a word", "R2 as the bucket", "0 on R2", "1 on Ceph"],
)  # fmt: skip
def test_only_r2_gets_an_interval_and_a_number_wins(where: dict[str, object], interval: float) -> None:
    spec = S3BinaryCacheSpec.model_validate({"bucket": "nars", **where})
    assert spec.to_store("cache").bucket.key_write_interval == interval


def test_an_endpoint_from_a_file_counts(tmp_path: Path) -> None:
    (tmp_path / "endpoint").write_text("https://account.eu.r2.cloudflarestorage.com\n")
    spec = S3BinaryCacheSpec(bucket="nars", endpoint_file=tmp_path / "endpoint")
    assert spec.to_store("cache").bucket.key_write_interval == 1.0


def test_a_pool_has_no_interval() -> None:
    pool = ImpureCacheBucketSpec(url="s3://name/prefix?region=eu-north-1", publish_from=1)
    assert pool.results().key_write_interval == 0


def test_a_url_with_no_host_has_no_interval() -> None:
    assert write_interval("nars") == 0


@pytest.mark.parametrize(("interval", "together"), [(0.0, 3), (0.001, 1)])
async def test_the_parts_of_one_nar_overlap_only_without_an_interval(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, interval: float, together: int
) -> None:
    nar = os.urandom(15 * CHUNK)
    now = most = 0
    all_there = anyio.Event()

    async def hold() -> None:
        nonlocal now, most
        now += 1
        most = max(most, now)
        if now == 3:
            all_there.set()
        # Alone, a part must still end: then the others never come.
        with anyio.move_on_after(0.5):
            await all_there.wait()
        now -= 1

    async def pieces() -> AsyncGenerator[bytes]:
        for at in range(0, len(nar), CHUNK):
            yield nar[at : at + CHUNK]

    async with _open(monkeypatch, tmp_path, interval) as (there, bucket):
        there.instead = lambda method, _key: hold() if method == "PUT" else None
        await bucket.upload("one", Pieces(pieces()), size=len(nar), compression="none")
        assert (most, there.objects["one"]) == (together, nar)


async def test_a_delete_waits_for_the_put_before_it(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A slow PUT that the server applies after a later DELETE would leave the object there."""
    arrived, go = anyio.Event(), anyio.Event()

    async def slow() -> None:
        arrived.set()
        await go.wait()

    async with _open(monkeypatch, tmp_path) as (there, bucket):
        there.instead = lambda method, _key: slow() if method == "PUT" else None
        with anyio.fail_after(10):
            async with anyio.create_task_group() as tg:
                tg.start_soon(lambda: bucket.put("one.narinfo", b"old", content_type="t"))
                await arrived.wait()
                tg.start_soon(bucket.remove, "one.narinfo")
                # Another object does not wait, and its answer shows that the bucket serves requests.
                await bucket.remove("two.narinfo")
                assert ("DELETE", "one.narinfo") not in there.asked
                go.set()
        assert [method for method, key in there.asked if key == "one.narinfo"] == ["PUT", "DELETE"]
        assert there.objects == {}


async def test_writes_of_one_object_with_an_answer_have_no_pause(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with _open(monkeypatch, tmp_path) as (there, bucket):
        monkeypatch.setattr(s3_bucket, "LATE_WRITE_S", 60.0)
        with anyio.fail_after(10):
            for text in (b"as sent", b"signed"):
                await bucket.put("one.narinfo", text, content_type="t")
        assert there.objects == {"one.narinfo": b"signed"}


@pytest.mark.parametrize("how", ["no answer", "sent twice", "cancelled"])
async def test_a_write_waits_after_one_that_got_no_answer(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, how: str
) -> None:
    """The server may still apply the first one, and the last write applied stays."""
    arrived = anyio.Event()

    async def never() -> None:
        arrived.set()
        await anyio.sleep_forever()

    async with _open(monkeypatch, tmp_path) as (there, bucket):
        started = time.monotonic()
        if how == "no answer":
            # aiohttp sends a PUT again once.
            there.cut = 2
            with pytest.raises(CacheFault):
                await bucket.put("one.narinfo", b"old", content_type="t")
        elif how == "sent twice":
            there.cut = 1
            await bucket.put("one.narinfo", b"old", content_type="t")
            assert len(there.asked) == 2, "aiohttp sent it once: this case shows nothing"
        else:
            there.instead = lambda _method, _key: never()
            async with anyio.create_task_group() as tg:
                tg.start_soon(lambda: bucket.put("one.narinfo", b"old", content_type="t"))
                await arrived.wait()
                tg.cancel_scope.cancel()
            there.instead = lambda _method, _key: None
        await bucket.put("one.narinfo", b"new", content_type="t")
        assert time.monotonic() - started >= LATE_S
        assert there.objects == {"one.narinfo": b"new"}


async def test_a_put_waits_after_a_delete_that_was_sent_twice(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    async with _open(monkeypatch, tmp_path) as (there, bucket):
        started = time.monotonic()
        there.cut = 1
        assert not await bucket.delete("one.narinfo"), "aiohttp sent it once: this test shows nothing"
        await bucket.put("one.narinfo", b"new", content_type="t")
        assert time.monotonic() - started >= LATE_S
        # The doubt was of that one write.
        assert await bucket.delete("one.narinfo")


async def test_a_gate_with_a_pause_left_is_kept(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    async with _open(monkeypatch, tmp_path) as (_there, bucket):
        monkeypatch.setattr(s3_bucket, "_GATES_KEPT", 1)
        with contextlib.suppress(ValueError):
            async with bucket.writing("late"):
                raise ValueError("no answer")
        for name in ("a", "b", "c"):
            async with bucket.writing(name):
                pass
        assert set(bucket._gates) == {"late", "c"}  # noqa: SLF001 -- the table is what this is about
