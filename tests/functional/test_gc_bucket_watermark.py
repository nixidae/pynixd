"""The watermarks of a bucket store: pynixd collects the bucket itself, from the high one to the low one."""

from __future__ import annotations

import os
import tempfile
from pathlib import Path
from typing import TYPE_CHECKING

import anyio
import anyio.to_thread
import pytest

from nix_daemon_protocol.ids import StoreId
from nix_daemon_protocol.store_path import StorePath
from pynixd import Server
from pynixd.config import S3BinaryCacheSpec
from pynixd.gc import store_usage
from pynixd.store import S3BinaryCacheStore
from pynixd.store.bucket_store import BucketStore
from pynixd_store.bucket_gc import footprint
from pynixd_store.nar_fs import dump_path
from pynixd_store.sql.bucket_nar import OBJECT_BLOCK
from tests._conftest.s3_bucket import s3_bucket
from tests.conftest import NIX_BIN, make_test_spec, run_subproc

if TYPE_CHECKING:
    from pynixd.store.s3_bucket import S3Bucket

BLOB = 200_000
HIGH = 0.9
LOW = 0.5


async def _nix(*args: str) -> str:
    _rc, stdout, _stderr, _both = await run_subproc([str(NIX_BIN), *args], verbose=False)
    return stdout.strip()


async def _held(bucket: S3Bucket) -> int:
    """The bytes the bucket itself lists, as a quota counts them."""
    return sum([footprint(found.size) async for found in bucket.listing()])


async def test_a_bucket_over_the_high_watermark_is_collected_to_the_low_one(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    src = tmp_path / "src"
    paths: list[str] = []
    for number in range(10):
        blob = tmp_path / f"blob-{number}"
        blob.write_bytes(os.urandom(BLOB))  # noqa: ASYNC240 -- test setup
        paths.append(await _nix("store", "add-path", "--store", str(src), str(blob)))
    key = tmp_path / "bucket.sec"
    key.write_text(await _nix("key", "generate-secret", "--key-name", "watermark"))  # noqa: ASYNC240 -- test setup
    # Random bytes do not compress: each path is its blob's blocks, with zstd's few bytes, and a narinfo.
    each = footprint(BLOB + 200) + OBJECT_BLOCK
    capacity = int(each * 10 / 0.95)
    with s3_bucket(monkeypatch, tmp_path / "xdg-cache") as server:
        store = BucketStore(
            make_test_spec(
                store_id="local",
                store_path=tmp_path / "central",
                no_probe=True,
                managed=True,
                gc_max_age=10**9,
                gc_target_usage=LOW,
                gc_allow_execute=True,
                bucket_capacity=capacity,
                bucket=S3BinaryCacheSpec(
                    bucket="cache",
                    endpoint=server.endpoint,
                    region="us-east-1",
                    addressing_style="path",
                    secret_key=key,
                    key_write_interval=0,
                ),
            )
        )
        assert isinstance(store.bucket, S3BinaryCacheStore)
        bucket = store.bucket.bucket
        # Not `tmp_path`: a unix socket path holds at most 107 bytes.
        with tempfile.TemporaryDirectory(prefix="pynixd-watermark-") as directory:
            uri = f"unix://{directory}/sock"
            async with Server(
                stores={StoreId("local"): store},
                unix_path=Path(directory) / "sock",
                ssh_port=None,
                http_port=None,
                gc_high_watermark=HIGH,
                gc_poll_interval=0.2,
            ) as pynixd:
                await _nix("copy", "--no-check-sigs", "--from", str(src), "--to", uri, *paths[:9])
                usage = await store_usage(store)
                assert usage is not None
                assert usage[1] == capacity
                assert LOW < usage[0] / capacity < HIGH
                assert not await pynixd._over_watermark()  # noqa: SLF001 -- between the marks nothing starts
                assert len(await store.query_all_valid_paths()) == 9

                await _nix("copy", "--no-check-sigs", "--from", str(src), "--to", uri, paths[9])
                with anyio.fail_after(60):
                    # Polled: the pass is the daemon's own, and it tells no client.
                    while await _held(bucket) > LOW * capacity:
                        await anyio.sleep(0.1)
                left = {str(path) for path in await store.query_all_valid_paths()}
                # Down to the low mark, and not one path further.
                assert len(left) == int(LOW * capacity / each)
                assert await _held(bucket) + each > LOW * capacity
                assert len([name async for name in bucket.names("nar")]) == len(left)
                for path in left:
                    name = StorePath(path=path).name
                    nar = await anyio.to_thread.run_sync(lambda n=name: b"".join(dump_path(src / "nix" / "store" / n)))
                    assert b"".join([piece async for piece in store.nar_pieces(StorePath(path=path))]) == nar
