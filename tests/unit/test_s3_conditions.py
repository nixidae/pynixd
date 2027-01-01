"""The conditions of a PUT and a DELETE (``If-None-Match``, ``If-Match``), against moto's reading of S3 and not only our own.

A server that does not know ``If-Match`` on a DELETE answers 204 and deletes: the shared pool store would lose the narinfo of a valid
path and see nothing. ``docs/design/shared-pool-store.md``.
"""

from __future__ import annotations

import contextlib
from typing import TYPE_CHECKING

import aiohttp
import pytest
from aiohttp import web

from pynixd.exceptions import CacheFault
from pynixd.store import s3_bucket
from pynixd.store.s3_bucket import S3Bucket
from pynixd.store.shared_pool import Added, SharedPoolStore
from pynixd_store.shared_catalog import SharedCatalog
from tests._conftest.s3_bucket import s3_bucket as moto_bucket
from tests._conftest.shared_pool import closure, store_path
from tests._conftest.signed_bucket import signed_bucket

if TYPE_CHECKING:
    from collections.abc import AsyncIterator
    from pathlib import Path

    from tests._conftest.signed_bucket import SignedBucket

TEXT = "text/plain"


@contextlib.asynccontextmanager
async def _bucket(monkeypatch: pytest.MonkeyPatch, endpoint: str, key: str) -> AsyncIterator[S3Bucket]:
    monkeypatch.setattr(s3_bucket, "AGAIN_AFTER", (0.01, 0.01))
    async with aiohttp.ClientSession() as session:
        bucket = S3Bucket(
            f"{endpoint}/cache/{key}", key=key, region="us-east-1", profile=None, label="b", session=lambda: session,
            chunk_size=5 << 20, parts_in_flight=4, key_write_interval=0,
        )  # fmt: skip
        await bucket.start()
        yield bucket


@pytest.fixture
async def on_moto(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> AsyncIterator[S3Bucket]:
    with moto_bucket(monkeypatch, tmp_path) as server:
        # No prefix: moto refuses the signature of a listing whose prefix has a `/` (`test_s3_upload.py`).
        async with _bucket(monkeypatch, server.endpoint, "") as bucket:
            yield bucket


@pytest.fixture
async def on_signed(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> AsyncIterator[tuple[SignedBucket, S3Bucket]]:
    async with signed_bucket(monkeypatch, tmp_path) as there, _bucket(monkeypatch, there.endpoint, "store/") as bucket:
        yield there, bucket


async def test_a_put_goes_only_where_nothing_is(on_moto: S3Bucket) -> None:
    assert await on_moto.read("a.narinfo") is None
    assert await on_moto.put_new("a.narinfo", b"one", content_type=TEXT)
    assert not await on_moto.put_new("a.narinfo", b"two", content_type=TEXT)
    found = await on_moto.read("a.narinfo")
    assert found is not None
    assert found.body == b"one"
    await on_moto.put("a.narinfo", b"three", content_type=TEXT)
    assert (found := await on_moto.read("a.narinfo")) is not None
    assert found.body == b"three"


async def test_a_delete_of_another_version_leaves_the_object(on_moto: S3Bucket) -> None:
    await on_moto.put("a.narinfo", b"one", content_type=TEXT)
    old = await on_moto.read("a.narinfo")
    await on_moto.put("a.narinfo", b"two", content_type=TEXT)
    new = await on_moto.read("a.narinfo")
    assert old is not None
    assert new is not None
    await on_moto.delete_version("a.narinfo", old.etag)
    assert await on_moto.read("a.narinfo") == new
    await on_moto.delete_version("a.narinfo", new.etag)
    assert await on_moto.read("a.narinfo") is None
    # Gone already.
    await on_moto.delete_version("a.narinfo", new.etag)
    await on_moto.remove("a.narinfo")


async def test_only_the_version_that_was_read_is_replaced(on_moto: S3Bucket) -> None:
    assert not await on_moto.replace("record", '"0123456789abcdef0123456789abcdef"', b"none", content_type=TEXT)
    assert await on_moto.read("record") is None
    await on_moto.put("record", b"one", content_type=TEXT)
    old = await on_moto.read("record")
    assert old is not None
    assert await on_moto.replace("record", old.etag, b"two", content_type=TEXT)
    assert not await on_moto.replace("record", old.etag, b"three", content_type=TEXT)
    assert (found := await on_moto.read("record")) is not None
    assert found.body == b"two"


async def test_the_shared_store_over_http(on_moto: S3Bucket, postgres_conninfo: str) -> None:
    """The store on moto, so each request of an add, a delete and a listing is signed with its condition."""

    async def ask() -> str:
        return postgres_conninfo

    libc, app = store_path(1, "libc"), store_path(2, "app")
    infos, source = await closure({libc: [libc], app: [libc]})
    async with SharedCatalog(ask, claim_seconds=0) as catalog:
        store = SharedPoolStore(catalog, on_moto, label="pool")
        await store.claim()
        await store.claim()
        await on_moto.put_new("0" * 31 + "2.narinfo", b"URL: nar/1-ab-old.nar\n", content_type=TEXT)
        done = Added()
        await store.add(infos, source, done)
        assert done.failed == {}
        assert len(done.written) == 2
        assert await store.listing_due(await catalog.now())
        assert (await store.reconcile()).narinfos == 0
        assert not await store.listing_due(await catalog.now())
        assert await store.delete(app, unused_since=None)
        assert await store.delete(libc, unused_since=None)
    assert [name async for name in on_moto.names()] == ["last-listing", "pynixd-store-id"]


@pytest.mark.parametrize("status", [409, 500, 503])
async def test_a_condition_that_the_bucket_could_not_check_is_asked_again(
    on_signed: tuple[SignedBucket, S3Bucket], status: int
) -> None:
    there, bucket = on_signed
    left = [2]

    def instead(_method: str, _key: str) -> web.Response | None:
        left[0] -= 1
        return web.Response(status=status) if left[0] >= 0 else None

    there.instead = instead
    assert await bucket.put_new("a", b"one", content_type=TEXT)
    assert there.asked == [("PUT", "store/a")] * 3
    left[0] = 3
    with pytest.raises(CacheFault):
        await bucket.delete_version("a", '"x"')


async def test_a_delete_that_was_sent_twice_says_so(on_signed: tuple[SignedBucket, S3Bucket]) -> None:
    """aiohttp sends it again when the connection ends with no answer. The first request can still do its work later."""
    there, bucket = on_signed
    assert await bucket.delete("a")
    there.cut = 1
    there.asked.clear()
    assert not await bucket.delete("a")
    assert there.asked == [("DELETE", "store/a")] * 2


async def test_a_refusal_is_not_asked_again(on_signed: tuple[SignedBucket, S3Bucket]) -> None:
    there, bucket = on_signed
    there.instead = lambda _method, _key: web.Response(status=403)
    with pytest.raises(CacheFault, match="403"):
        await bucket.put_new("a", b"one", content_type=TEXT)
    assert len(there.asked) == 1
