"""An HTTP connection that does not finish its next request is closed after `http_idle_timeout`.

aiohttp's own bound, `keepalive_timeout`, is 3630 s, so a peer that sent a
request's headers a byte at a time held a connection for an hour
(nixidae/security#56).
"""

from __future__ import annotations

import anyio
import pytest

from nix_daemon_protocol.ids import LOCAL_STORE_ID
from pynixd.config import LocalSocketStoreSpec
from pynixd.http_server import PynixdHttpServer
from pynixd.store.local_daemon import LocalStore

REQUEST = b"GET /nix-cache-info HTTP/1.1\r\nHost: cache\r\n\r\n"


async def test_a_peer_that_trickles_its_next_request_is_closed() -> None:
    spec = LocalSocketStoreSpec(store_id=LOCAL_STORE_ID, managed=False, monitor=False)
    server = PynixdHttpServer(LocalStore(spec), idle_timeout=1)
    runner, port = await server.start(host="127.0.0.1", port=0)
    try:
        async with await anyio.connect_tcp("127.0.0.1", port) as stream:
            await stream.send(REQUEST)
            with anyio.fail_after(10):
                assert (await stream.receive()).startswith(b"HTTP/1.1 200")
            await stream.send(REQUEST[:20])
            with anyio.fail_after(10):
                try:
                    while await stream.receive():
                        pass
                except (anyio.EndOfStream, anyio.BrokenResourceError):
                    pass
    finally:
        await runner.cleanup()


@pytest.mark.parametrize("sent", [b"", REQUEST[:20]], ids=["nothing", "part of a request"])
async def test_a_peer_that_never_completes_its_first_request_is_closed(sent: bytes) -> None:
    spec = LocalSocketStoreSpec(store_id=LOCAL_STORE_ID, managed=False, monitor=False)
    server = PynixdHttpServer(LocalStore(spec), idle_timeout=1)
    runner, port = await server.start(host="127.0.0.1", port=0)
    try:
        async with await anyio.connect_tcp("127.0.0.1", port) as stream:
            if sent:
                await stream.send(sent)
            with anyio.fail_after(10):
                try:
                    while await stream.receive():
                        pass
                except (anyio.EndOfStream, anyio.BrokenResourceError):
                    pass
    finally:
        await runner.cleanup()
