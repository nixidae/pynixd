"""A bucket store does not start on a bucket its catalog did not write (nixidae/nixidae#1923), on S3 (moto).

The live case: the bucket was deleted and made again under its name, and the catalog kept its rows.
"""

from __future__ import annotations

import tempfile
from pathlib import Path
from typing import TYPE_CHECKING, Any

import anyio.to_thread
import botocore.session
import pytest

from nix_daemon_protocol.ids import StoreId
from pynixd import Server
from pynixd.config import S3BinaryCacheSpec
from pynixd.store.bucket_store import BucketStore
from pynixd_store.bucket_content import ID_OBJECT, ForeignBucket
from tests._conftest.s3_bucket import s3_bucket
from tests.conftest import NIX_BIN, make_test_spec, run_subproc

if TYPE_CHECKING:
    from tests._conftest.s3_bucket import S3Server

THEIRS = "nar/" + "0" * 52 + ".nar"


async def _nix(*args: str) -> str:
    _rc, stdout, _stderr, _both = await run_subproc([str(NIX_BIN), *args], verbose=False)
    return stdout.strip()


def _errors(error: BaseException) -> list[BaseException]:
    if isinstance(error, BaseExceptionGroup):
        return [inner for nested in error.exceptions for inner in _errors(nested)]
    return [error]


def _store(tmp_path: Path, server: S3Server, key: Path) -> BucketStore:
    bucket = S3BinaryCacheSpec(
        bucket="cache",
        endpoint=server.endpoint,
        region="us-east-1",
        addressing_style="path",
        secret_key=key,
        key_write_interval=0,
    )
    spec = make_test_spec(store_id="local", store_path=tmp_path / "central", no_probe=True, managed=True, bucket=bucket)
    return BucketStore(spec)


async def _serve(store: BucketStore, src: Path | None = None, path: str = "") -> None:
    # Not `tmp_path`: a unix socket path holds at most 107 bytes.
    with tempfile.TemporaryDirectory(prefix="pynixd-bucket-") as directory:
        sock = Path(directory) / "sock"
        async with Server(stores={StoreId("local"): store}, unix_path=sock, ssh_port=None, http_port=None):
            if src is not None:
                await _nix("copy", "--no-check-sigs", "--from", str(src), "--to", f"unix://{sock}", path)


async def _names(s3: Any) -> set[str]:  # noqa: ANN401 -- botocore builds its clients at run time
    page = await anyio.to_thread.run_sync(lambda: s3.list_objects_v2(Bucket="cache"))
    return {item["Key"] for item in page.get("Contents", [])}


@pytest.mark.parametrize("recreated", [True, False], ids=["recreated", "control"])
async def test_a_re_created_bucket_stops_the_start(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, *, recreated: bool
) -> None:
    """The refusal comes before the sweep of an unclean stop, which deletes objects: the bucket keeps each one."""
    src = tmp_path / "src"
    small = await _nix("eval", "--store", str(src), "--raw", "--expr", 'builtins.toFile "small" "a small path"')
    key = tmp_path / "bucket.sec"
    key.write_text(await _nix("key", "generate-secret", "--key-name", "bucket-id"))  # noqa: ASYNC240 -- test setup
    with s3_bucket(monkeypatch, tmp_path / "xdg-cache", buckets=("cache",)) as server:
        s3 = botocore.session.get_session().create_client("s3", endpoint_url=server.endpoint, region_name="us-east-1")
        await _serve(_store(tmp_path, server, key), src, small)
        assert ID_OBJECT in await _names(s3)
        if recreated:
            for name in await _names(s3) - {"nix-cache-info"}:
                await anyio.to_thread.run_sync(lambda n=name: s3.delete_object(Bucket="cache", Key=n))
            # What another store wrote since.
            await anyio.to_thread.run_sync(lambda: s3.put_object(Bucket="cache", Key=THEIRS, Body=b"theirs"))
        before = await _names(s3)

        if not recreated:
            await _serve(_store(tmp_path, server, key))
            assert await _names(s3) == before
            return
        with pytest.raises(BaseException) as raised:  # noqa: PT011 -- a group or the error itself, read below
            await _serve(_store(tmp_path, server, key))
        refusals = [e for e in _errors(raised.value) if isinstance(e, ForeignBucket)]
        assert refusals, f"no ForeignBucket in {raised.value!r}"
        # The NAR object and the narinfo.
        assert "names 2 objects in a bucket it did not write" in str(refusals[0])
        assert f"{ID_OBJECT} object is missing" in str(refusals[0])
        assert await _names(s3) == before
