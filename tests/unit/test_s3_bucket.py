"""The prefix arithmetic of an `S3Bucket`: where it lists, and the names it gives back. nixidae/nixidae#1840."""

from __future__ import annotations

import aiohttp
import pytest

from pynixd.store.s3_bucket import S3Bucket
from pynixd_store.s3_url import https_url


def _no_session() -> aiohttp.ClientSession:
    raise AssertionError("no request in this test")


@pytest.mark.parametrize("key", ["", "cold", "cold/tier", "/cold/tier/"])
def test_a_bucket_lists_at_its_root_and_strips_its_prefix(key: str) -> None:
    url = https_url("cache", key, endpoint="http://127.0.0.1:1", style="path")
    bucket = S3Bucket(
        url,
        key=key,
        region="us-east-1",
        profile=None,
        label="cold",
        session=_no_session,
        chunk_size=1,
        parts_in_flight=1,
        key_write_interval=0,
    )
    assert bucket.root == https_url("cache", "", endpoint="http://127.0.0.1:1", style="path")
    assert bucket.root + bucket.prefix == url
    assert bucket.prefix == (f"{key.strip('/')}/" if key.strip("/") else "")
