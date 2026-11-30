"""A URL as pynixd shows it, against `src/libstore-tests/filetransfer-request.cc` (nixidae/nixidae#1693).

`FileTransferRequest::displayUri` is `display_url`. A store's id is a name too, and shows the user but no password.
nixidae/security#49.
"""

from __future__ import annotations

from structlog.testing import capture_logs

from pynixd.config import HTTPBinaryCacheSpec
from pynixd.store.http_binary_cache import HTTPBinaryCacheStore
from pynixd.store_url import spec_for
from pynixd_store.url import display_url
from tests._conftest.nix_golden import unaccounted

SOURCE = "libstore-tests/filetransfer-request.cc"

PORTED = {"FileTransferRequest.displayUriStripsUserinfo"}

NOT_PORTED: dict[str, str] = {}

DATA: dict[str, str | None] = {}

URL = "https://alice:s3cr3t@example.org:8443/path/file.toml?x=1"


def test_every_case_is_ported_or_has_a_reason() -> None:
    missing, stale = unaccounted(SOURCE, PORTED, NOT_PORTED)
    assert missing == []
    assert stale == [], "an entry names no case of the pinned Nix"


def test_a_url_shows_no_userinfo() -> None:
    assert display_url(URL) == "https://example.org:8443/path/file.toml?x=1"
    assert display_url("https://example.org/file") == "https://example.org/file"


def test_a_cache_keeps_its_credentials_and_names_none() -> None:
    spec = spec_for("https://alice:s3cr3t@example.org:8443/cache?trusted=1")
    assert isinstance(spec, HTTPBinaryCacheSpec)
    assert spec.url == "https://alice:s3cr3t@example.org:8443/cache"
    assert "s3cr3t" not in str(spec.store_id)
    assert "alice" in str(spec.store_id)


async def test_a_cache_logs_no_password() -> None:
    spec = spec_for("https://alice:s3cr3t@127.0.0.1:1/cache?trusted=1")
    assert isinstance(spec, HTTPBinaryCacheSpec)
    store = HTTPBinaryCacheStore(spec)
    with capture_logs() as logs:
        try:
            await store.start()
        finally:
            await store.close()
    assert logs, "the store logged nothing, so the check checks nothing"
    assert "s3cr3t" not in repr(logs)
