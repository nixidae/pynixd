"""An S3 server in the test process that checks every signature, for the `s3://` store tests."""

from __future__ import annotations

import json
import urllib.request
from contextlib import contextmanager
from dataclasses import dataclass
from typing import TYPE_CHECKING

import botocore.session
from moto import settings as moto_settings
from moto.core.models import DEFAULT_ACCOUNT_ID
from moto.iam.models import iam_backends
from moto.moto_server.werkzeug_app import DomainDispatcherApplication, create_backend_app
from moto.server import ThreadedMotoServer
from werkzeug.serving import make_server

if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path

    import pytest


class _MotoServer(ThreadedMotoServer):
    """moto's `stop` waits for the next poll of `serve_forever`, 0.5 s apart by default."""

    def _server_entry(self) -> None:
        app = DomainDispatcherApplication(create_backend_app)
        self._server = make_server(self._ip_address, self._port, app, threaded=True)
        self._server_ready_event.set()
        self._server.serve_forever(poll_interval=0.02)


@dataclass(frozen=True)
class S3Server:
    endpoint: str
    read_only: tuple[str, str]
    """The access key and secret of a user that may read every bucket and write none."""


@contextmanager
def s3_bucket(
    monkeypatch: pytest.MonkeyPatch, cache_home: Path, buckets: tuple[str, ...] = ("cache",)
) -> Iterator[S3Server]:
    """An S3 server that checks each signature, *buckets*, and keys for them in the environment.

    moto checks every signature (`INITIAL_NO_AUTH_ACTION_COUNT` 0): the users and their keys are made in its IAM
    backend, in the process, with no request. A request without a valid signature gets 403, so a pass proves pynixd
    signed. Not by unsigned requests that moto lets through first: its count of them is the process's, and any other
    request that reached the server took one (#1695).

    *cache_home* holds Nix's narinfo disk cache. Nix keys it by `s3://cache` alone, whatever the endpoint
    (`http-binary-cache-store.cc:76`), so with a shared one `nix copy` takes the last test's bucket for this one
    and uploads nothing (Lillecarl/nix#406).
    """
    monkeypatch.setenv("XDG_CACHE_HOME", str(cache_home))
    monkeypatch.setattr(moto_settings, "INITIAL_NO_AUTH_ACTION_COUNT", 0)
    for name, value in {
        "AWS_ACCESS_KEY_ID": "bootstrap",
        "AWS_SECRET_ACCESS_KEY": "bootstrap",
        "AWS_EC2_METADATA_DISABLED": "true",
        "AWS_CONFIG_FILE": "/dev/null",
        "AWS_SHARED_CREDENTIALS_FILE": "/dev/null",
    }.items():
        monkeypatch.setenv(name, value)
    server = _MotoServer(ip_address="127.0.0.1", port=0, verbose=False)
    server.start()
    host, port = server.get_host_and_port()
    endpoint = f"http://{host}:{port}"
    # moto's accounts live in the process, past the server: each bucket starts from none.
    reset = urllib.request.Request(f"{endpoint}/moto-api/reset", method="POST")
    try:
        urllib.request.urlopen(reset).close()  # noqa: S310 -- the test's own loopback server
        iam = iam_backends[DEFAULT_ACCOUNT_ID]["global"]
        keys: dict[str, tuple[str, str]] = {}
        for user, actions in {"cache": ["s3:*"], "reader": ["s3:GetObject", "s3:ListBucket"]}.items():
            iam.create_user("us-east-1", user)
            statement = {"Effect": "Allow", "Action": actions, "Resource": "*"}
            iam.put_user_policy(user, user, json.dumps({"Version": "2012-10-17", "Statement": [statement]}))
            made = iam.create_access_key(user)
            keys[user] = (made.access_key_id, made.secret_access_key)
        monkeypatch.setenv("AWS_ACCESS_KEY_ID", keys["cache"][0])
        monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", keys["cache"][1])
        s3 = botocore.session.get_session().create_client("s3", endpoint_url=endpoint, region_name="us-east-1")
        for bucket in buckets:
            s3.create_bucket(Bucket=bucket)
        yield S3Server(endpoint, keys["reader"])
    finally:
        urllib.request.urlopen(reset).close()  # noqa: S310 -- as above
        server.stop()
