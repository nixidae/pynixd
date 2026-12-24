"""The prefix arithmetic of an `S3Bucket`: where it lists, and the names it gives back. nixidae/nixidae#1840."""

from __future__ import annotations

import aiohttp
import pytest
from botocore.exceptions import CredentialRetrievalError

from pynixd.exceptions import CacheFault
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


class _Expired:
    """Credentials whose source does not answer when they need a refresh."""

    def get_frozen_credentials(self) -> object:
        raise CredentialRetrievalError(provider="test", error_msg="no answer")


async def test_a_refused_refresh_of_the_credentials_is_a_fault_of_the_cache() -> None:
    """botocore's own error is no `BucketFault`, and ended the daemon from a loop that expects one."""
    bucket = S3Bucket(
        https_url("cache", "", endpoint="http://127.0.0.1:1", style="path"),
        key="",
        region="us-east-1",
        profile=None,
        label="cold",
        session=_no_session,
        chunk_size=1,
        parts_in_flight=1,
        key_write_interval=0,
    )
    bucket.credentials = _Expired()  # type: ignore[assignment]  # the one method a signature calls
    with pytest.raises(CacheFault, match="cannot refresh its AWS credentials"):
        await bucket.signed("GET", bucket.root, b"")
