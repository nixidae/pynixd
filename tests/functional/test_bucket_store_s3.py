"""A bucket store on S3 (moto): what Nix writes reads back, a refused NAR leaves no object, a collection empties it.

nixidae/nixidae#1845. The NAR of `big` takes three parts, so the refusal covers one PUT and a multipart upload.
"""

from __future__ import annotations

import os
import tempfile
from pathlib import Path
from typing import TYPE_CHECKING

import anyio.to_thread
import pytest

from nix_daemon_protocol.ids import StoreId
from nix_daemon_protocol.nar_hash import NARHash
from nix_daemon_protocol.protocol import GCAction, Verbosity
from nix_daemon_protocol.store_path import StorePath
from nix_daemon_protocol.valid_path_info import ValidPathInfo
from pynixd import Server
from pynixd.config import S3BinaryCacheSpec
from pynixd.store import S3BinaryCacheStore
from pynixd.store.bucket_store import BucketStore
from pynixd.store.s3_upload import MIN_PART
from pynixd_store.add import AddError
from pynixd_store.collect import GCOptions, GCSettings
from pynixd_store.nar_fs import dump_path
from pynixd_store.source import Pieces
from tests._conftest.config import TEST_OP_ROUTES
from tests._conftest.s3_bucket import s3_bucket
from tests.conftest import NIX_BIN, make_test_spec, run_subproc

if TYPE_CHECKING:
    from collections.abc import AsyncIterator


async def _nix(*args: str, stdin: bytes | None = None) -> str:
    _rc, stdout, _stderr, _both = await run_subproc([str(NIX_BIN), *args], verbose=False, stdin=stdin)
    return stdout.strip()


async def _bytes(data: bytes) -> AsyncIterator[bytes]:
    yield data


async def _say_nothing(_level: Verbosity, _text: str) -> None:
    pass


async def test_a_bucket_store_on_s3(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    src = tmp_path / "src"
    small = await _nix("eval", "--store", str(src), "--raw", "--expr", 'builtins.toFile "small" "a small path"')
    blob = tmp_path / "big"
    blob.mkdir()
    (blob / "random").write_bytes(os.urandom(2 * MIN_PART + MIN_PART // 2))  # noqa: ASYNC240 -- test setup
    big = await _nix("store", "add-path", "--store", str(src), str(blob))
    key = tmp_path / "bucket.sec"
    key.write_text(await _nix("key", "generate-secret", "--key-name", "bucket-s3"))  # noqa: ASYNC240 -- test setup
    with s3_bucket(monkeypatch, tmp_path / "xdg-cache", buckets=("cache",)) as server:
        bucket = S3BinaryCacheSpec(
            bucket="cache",
            endpoint=server.endpoint,
            region="us-east-1",
            addressing_style="path",
            secret_key=key,
            multipart_chunk_size=MIN_PART,
            key_write_interval=0,
        )
        store = BucketStore(
            make_test_spec(
                store_id="local",
                store_path=tmp_path / "central",
                no_probe=True,
                daemon=False,
                op_routes={op: "pynixd" for op in TEST_OP_ROUTES},
                bucket=bucket,
            )
        )
        cache = store.bucket
        assert isinstance(cache, S3BinaryCacheStore)
        # Not `tmp_path`: a unix socket path holds at most 107 bytes.
        with tempfile.TemporaryDirectory(prefix="pynixd-bucket-") as directory:
            sock = Path(directory) / "sock"
            async with Server(stores={StoreId("local"): store}, unix_path=sock, ssh_port=None, http_port=None):
                await _nix("copy", "--no-check-sigs", "--from", str(src), "--to", f"unix://{sock}", small, big)
                stored = {name async for name in cache.bucket.names()}
                for path in (small, big):
                    base = StorePath(path=path).name
                    nar = await anyio.to_thread.run_sync(lambda b=base: b"".join(dump_path(src / "nix" / "store" / b)))
                    assert b"".join([piece async for piece in store.nar_pieces(StorePath(path=path))]) == nar
                    # The same NAR under another path, with a hash it does not have: the bucket commits nothing.
                    info = await store.engine.query_path_info(path)
                    assert info is not None
                    wrong = ValidPathInfo(
                        path=StorePath(path=f"/nix/store/{'3' * 32}-wrong-{base[33:]}"),
                        info=info.info.model_copy(update={"nar_hash": NARHash(hash="00" * 32), "ca": None}),
                    )
                    with pytest.raises(AddError, match="hash mismatch"):
                        await store.engine.add_to_store(wrong, Pieces(_bytes(nar)), repair=False)
                assert {name async for name in cache.bucket.names()} == stored
                assert len([name for name in stored if name.startswith("nar/")]) == 2
                other = tmp_path / "other.sec"
                other.write_text(await _nix("key", "generate-secret", "--key-name", "other"))  # noqa: ASYNC240 -- test setup
                uri = f"unix://{sock}"
                sign = [str(NIX_BIN), "store", "sign", "--store", uri, "--key-file", str(other), small]
                signed, _stdout, sign_err, _both = await run_subproc(sign, verbose=False, expected_retcode=None)
                assert signed == 0, sign_err
                narinfo = await cache._get_file(f"{StorePath(path=small).hash_part()}.narinfo")  # noqa: SLF001 -- what a cache client reads
                assert narinfo is not None
                assert "Sig: other:" in narinfo
                verify = [str(NIX_BIN.with_name("nix-store")), "--verify", "--check-contents", "--store", uri]
                verified, _stdout, verify_err, _both = await run_subproc(verify, verbose=False, expected_retcode=None)
                assert verified == 0, verify_err
                results = await store.engine.collect_garbage(
                    GCOptions(GCAction.DELETE_DEAD), settings=GCSettings(), report=_say_nothing
                )
                assert results.paths == {small, big}
                assert {name async for name in cache.bucket.names()} == {"nix-cache-info"}


async def test_a_build_log_goes_to_the_s3_bucket(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The log is the object `log/<drv>`, which `BinaryCacheStore::getBuildLogExact` reads; a second log replaces it."""
    drv = f"{'4' * 32}-hello.drv"
    key = tmp_path / "bucket.sec"
    key.write_text(await _nix("key", "generate-secret", "--key-name", "bucket-s3"))  # noqa: ASYNC240 -- test setup
    with s3_bucket(monkeypatch, tmp_path / "xdg-cache", buckets=("cache",)) as server:
        bucket = S3BinaryCacheSpec(
            bucket="cache", endpoint=server.endpoint, region="us-east-1", addressing_style="path", secret_key=key
        )
        store = BucketStore(
            make_test_spec(
                store_id="local", store_path=tmp_path / "central", no_probe=True, daemon=False, bucket=bucket
            )
        )
        cache = store.bucket
        assert isinstance(cache, S3BinaryCacheStore)
        async with store:
            await store.engine.add_build_log(drv, [b"building\n", b"done\n"])
            first = await cache._get_file(f"log/{drv}")  # noqa: SLF001 -- the reader `nix log` goes through
            await store.engine.add_build_log(drv, b"again\n")
            second = await cache._get_file(f"log/{drv}")  # noqa: SLF001 -- the reader `nix log` goes through
            names = {name async for name in cache.bucket.names()}
    assert (first, second) == ("building\ndone\n", "again\n")
    assert names == {"nix-cache-info", f"log/{drv}"}
    assert not any((tmp_path / "central").rglob("*.bz2"))
