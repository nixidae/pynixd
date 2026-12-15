"""The `s3_bucket` fixture makes its users whatever else reaches moto in the process (nixidae/nixidae#1695)."""

from __future__ import annotations

import contextlib
import urllib.error
import urllib.request
from typing import TYPE_CHECKING

import botocore.session
from moto.server import ThreadedMotoServer

from tests._conftest.s3_bucket import s3_bucket

if TYPE_CHECKING:
    from pathlib import Path

    import pytest


def test_a_stray_request_before_the_setup_leaves_the_users_made(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """A request that reaches the server before the users are made took one of the unsigned requests the setup
    counted on, and its last IAM call failed with `InvalidClientTokenId`."""
    start = ThreadedMotoServer.start

    def start_then_stray(server: ThreadedMotoServer) -> None:
        start(server)
        host, port = server.get_host_and_port()
        # The answer is a refusal or a list; the request is what counts.
        with contextlib.suppress(urllib.error.HTTPError):
            urllib.request.urlopen(f"http://{host}:{port}/").close()  # noqa: S310 -- the test's own loopback server

    monkeypatch.setattr(ThreadedMotoServer, "start", start_then_stray)
    with s3_bucket(monkeypatch, tmp_path / "cache-home") as server:
        s3 = botocore.session.get_session().create_client("s3", endpoint_url=server.endpoint, region_name="us-east-1")
        assert [bucket["Name"] for bucket in s3.list_buckets()["Buckets"]] == ["cache"]
