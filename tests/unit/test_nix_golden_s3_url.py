"""`s3://` URLs against `src/libstore-tests/s3-url.cc` (nixidae/nixidae#1693), each value list in full.

`ParsedS3URL::parse` is `parse` and `toHttpsUrl` is `object_url`. pynixd keeps the key as one string with its
slashes, and an endpoint as the string the URL gave: a host, or a whole URL when it has a scheme. Nix keeps a
list of segments and an `Authority` or a `ParsedURL`. The port compares a conversion by the rendered URL, which
each Nix case also checks.
"""

from __future__ import annotations

from typing import Any

import pytest

from pynixd_store.s3_url import ParsedS3URL, S3URLError, object_url, parse
from tests._conftest.nix_golden import unaccounted

SOURCE = "libstore-tests/s3-url.cc"

PORTED = {
    "ParsedS3URLTest.parseS3URLSuccessfully",
    "InvalidParsedS3URLTest.parseS3URLErrors",
    "ParsedS3URLTest.invalidAddressingStyleThrows",
    "ParsedS3URLTest.virtualStyleWithAuthoritylessEndpointThrows",
    "S3ToHttpsConversionTest.ConvertsCorrectly",
    "S3ToHttpsConversionErrorTest.ThrowsOnConversion",
}

NOT_PORTED: dict[str, str] = {}

DATA: dict[str, str | None] = {}


def test_every_case_is_ported_or_has_a_reason() -> None:
    missing, stale = unaccounted(SOURCE, PORTED, NOT_PORTED)
    assert missing == []
    assert stale == [], "an entry names no case of the pinned Nix"


def s3(bucket: str, key: str, **fields: Any) -> ParsedS3URL:
    return ParsedS3URL(bucket=bucket, key=key, **fields)


@pytest.mark.parametrize(
    ("url", "expected"),
    [
        pytest.param("s3://my-bucket/my-key.txt", s3("my-bucket", "my-key.txt"), id="basic_s3_bucket"),
        pytest.param(
            "s3://prod-cache/nix/store/abc123.nar.xz?region=eu-west-1",
            s3("prod-cache", "nix/store/abc123.nar.xz", region="eu-west-1"),
            id="with_region",
        ),
        pytest.param(
            "s3://bucket/key?region=us-west-2&profile=prod&endpoint=custom.s3.com&scheme=https&region=us-east-1",
            s3("bucket", "key", profile="prod", region="us-west-2", scheme="https", endpoint="custom.s3.com"),
            id="complex",
        ),
        pytest.param(
            "s3://cache/file.txt?profile=production&region=ap-southeast-2",
            s3("cache", "file.txt", profile="production", region="ap-southeast-2"),
            id="with_profile_and_region",
        ),
        pytest.param(
            "s3://my-bucket/my-key.txt?versionId=abc123xyz",
            s3("my-bucket", "my-key.txt", version_id="abc123xyz"),
            id="with_versionId",
        ),
        pytest.param(
            "s3://bucket/path/to/object?region=eu-west-1&versionId=version456",
            s3("bucket", "path/to/object", region="eu-west-1", version_id="version456"),
            id="with_region_and_versionId",
        ),
        pytest.param(
            "s3://bucket/key?endpoint=https://minio.local&scheme=http",
            s3("bucket", "key", scheme="http", endpoint="https://minio.local"),
            id="with_absolute_endpoint_uri",
        ),
        pytest.param(
            "s3://bucket/key?endpoint=localhost:9000",
            s3("bucket", "key", endpoint="localhost:9000"),
            id="bare_host_port_endpoint",
        ),
        *(
            pytest.param(
                f"s3://bucket/key?addressing-style={style}",
                s3("bucket", "key", style=style),
                id=f"with_addressing_style_{style}",
            )
            for style in ("virtual", "path", "auto")
        ),
    ],
)
def test_pynixd_parses_an_s3_url_as_nix_does(url: str, expected: ParsedS3URL) -> None:
    assert parse(url) == expected


@pytest.mark.parametrize(
    ("url", "message"),
    [
        pytest.param("s3:///key", "URI has a missing or invalid bucket name", id="empty_bucket"),
        pytest.param("s3://127.0.0.1", "URI has a missing or invalid bucket name", id="ip_address_bucket"),
        pytest.param("s3://bucket with spaces/key", "is not a valid URL", id="bucket_with_spaces"),
        pytest.param("s3://", "URI has a missing or invalid bucket name", id="completely_empty"),
        pytest.param("s3://bucket", "URI has a missing or invalid key", id="missing_key"),
    ],
)
def test_pynixd_refuses_an_s3_url_nix_refuses(url: str, message: str) -> None:
    with pytest.raises(S3URLError, match=message):
        parse(url)


def test_an_unknown_addressing_style_is_refused() -> None:
    with pytest.raises(S3URLError, match="unknown S3 addressing style"):
        parse("s3://bucket/key?addressing-style=bogus")


def test_virtual_style_needs_an_endpoint_with_a_host() -> None:
    with pytest.raises(S3URLError, match="has no authority"):
        object_url(s3("bucket", "key", style="virtual", endpoint="file:///some/path"))


@pytest.mark.parametrize(
    ("url", "rendered"),
    [
        pytest.param(
            s3("my-bucket", "my-key.txt"),
            "https://my-bucket.s3.us-east-1.amazonaws.com/my-key.txt",
            id="basic_s3_default_region",
        ),
        pytest.param(
            s3("prod-cache", "nix/store/abc123.nar.xz", region="eu-west-1"),
            "https://prod-cache.s3.eu-west-1.amazonaws.com/nix/store/abc123.nar.xz",
            id="with_eu_west_1_region",
        ),
        pytest.param(
            s3("bucket", "key", scheme="http", endpoint="custom.s3.com"),
            "http://custom.s3.com/bucket/key",
            id="custom_endpoint_authority",
        ),
        pytest.param(
            s3("bucket", "key", endpoint="http://server:9000"),
            "http://server:9000/bucket/key",
            id="custom_endpoint_with_port",
        ),
        pytest.param(
            s3("bucket", "path/to/file.txt", region="ap-southeast-2", scheme="https"),
            "https://bucket.s3.ap-southeast-2.amazonaws.com/path/to/file.txt",
            id="complex_path_and_region",
        ),
        pytest.param(
            s3("my-bucket", "my-key.txt", version_id="abc123xyz"),
            "https://my-bucket.s3.us-east-1.amazonaws.com/my-key.txt?versionId=abc123xyz",
            id="with_versionId",
        ),
        pytest.param(
            s3("versioned-bucket", "path/to/object", region="eu-west-1", version_id="version456"),
            "https://versioned-bucket.s3.eu-west-1.amazonaws.com/path/to/object?versionId=version456",
            id="with_region_and_versionId",
        ),
        pytest.param(
            s3("my-bucket", "my-key.txt", region="us-west-2", style="path"),
            "https://s3.us-west-2.amazonaws.com/my-bucket/my-key.txt",
            id="explicit_path_style",
        ),
        pytest.param(
            s3("bucket", "key", scheme="http", style="virtual", endpoint="custom.s3.com"),
            "http://bucket.custom.s3.com/key",
            id="explicit_virtual_style_custom_endpoint",
        ),
        pytest.param(
            s3("bucket", "key", style="virtual", endpoint="http://server:9000"),
            "http://bucket.server:9000/key",
            id="explicit_virtual_style_full_endpoint_url",
        ),
        pytest.param(
            s3("my.bucket", "key", style="path"),
            "https://s3.us-east-1.amazonaws.com/my.bucket/key",
            id="dotted_bucket_with_path_style",
        ),
        pytest.param(
            s3("my.bucket.name", "key"),
            "https://s3.us-east-1.amazonaws.com/my.bucket.name/key",
            id="dotted_bucket_with_auto_style_on_aws",
        ),
        pytest.param(
            s3("my.bucket", "key", endpoint="minio.local"),
            "https://minio.local/my.bucket/key",
            id="dotted_bucket_with_auto_style_custom_endpoint",
        ),
    ],
)
def test_pynixd_converts_an_s3_url_as_nix_does(url: ParsedS3URL, rendered: str) -> None:
    assert object_url(url) == rendered


@pytest.mark.parametrize(
    "url",
    [
        pytest.param(s3("bucket", "key", style="virtual", endpoint=""), id="virtual_style_with_empty_host_authority"),
        pytest.param(s3("my.bucket", "key", style="virtual"), id="dotted_bucket_with_explicit_virtual_style"),
        pytest.param(
            s3("my.bucket.name", "key", style="virtual"), id="dotted_bucket_with_explicit_virtual_style_multi_dot"
        ),
        pytest.param(
            s3("my.bucket", "key", style="virtual", endpoint="minio.local"),
            id="dotted_bucket_with_explicit_virtual_style_custom_authority",
        ),
        pytest.param(
            s3("my.bucket", "key", style="virtual", endpoint="http://minio.local:9000"),
            id="dotted_bucket_with_explicit_virtual_style_full_endpoint_url",
        ),
    ],
)
def test_pynixd_refuses_a_conversion_nix_refuses(url: ParsedS3URL) -> None:
    with pytest.raises(S3URLError):
        object_url(url)
