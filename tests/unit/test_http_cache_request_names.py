"""A cache request names a hash, and nothing else reaches the store or an upstream.

A `.narinfo` or `.nar` name from an unauthenticated client went to the store's lookup and, on a
miss, into each upstream's URL (`urljoin(upstream, f"{hash}.narinfo")`), which pynixd fetches
with that upstream's credentials.
"""

from __future__ import annotations

from typing import Any

import pytest
from aiohttp.test_utils import TestClient, TestServer

from nix_daemon_protocol.ids import LOCAL_STORE_ID
from pynixd.config import LocalSocketStoreSpec
from pynixd.http_server import PynixdHttpServer
from pynixd.store.local_daemon import LocalStore

HASH = "1" * 32


class _Asked(Exception):
    pass


def _server() -> tuple[PynixdHttpServer, list[str]]:
    spec = LocalSocketStoreSpec(store_id=LOCAL_STORE_ID, managed=False, monitor=False)
    server = PynixdHttpServer(LocalStore(spec))
    asked: list[str] = []

    async def resolve(hash_part: str) -> Any:  # Any: stands in for `resolve_path`, and answers by raising
        asked.append(hash_part)
        raise _Asked

    server.resolve_path = resolve  # type: ignore[method-assign]  # records what reached the lookup
    return server, asked


@pytest.mark.parametrize(
    "url",
    [
        f"/{'1' * 31}.narinfo",
        f"/{'1' * 33}.narinfo",
        f"/{'e' * 32}.narinfo",
        f"/{'A' * 32}.narinfo",
        "/..%2F..%2Fx.narinfo",
        "/%2F%2Fevil.example%2Fx.narinfo",
        "/x%3Fy.narinfo",
        "/nar/a-b.nar",
        "/nar/%2E%2E.nar",
        "/nar/x%2Fy.nar",
        "/nar/X.nar",
    ],
)
async def test_a_name_that_is_no_hash_asks_nothing(url: str) -> None:
    server, asked = _server()
    async with TestClient(TestServer(server.app)) as client:
        response = await client.get(url)
        assert response.status == 404, url
    assert asked == []


@pytest.mark.parametrize("url", [f"/{HASH}.narinfo", f"/nar/{HASH}.nar", f"/nar/{'ab' * 32}.nar"])
async def test_a_hash_is_looked_up(url: str) -> None:
    server, asked = _server()
    async with TestClient(TestServer(server.app)) as client:
        response = await client.get(url)
        assert response.status == 500
    assert len(asked) == 1
