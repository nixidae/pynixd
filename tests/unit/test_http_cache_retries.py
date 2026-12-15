"""A binary cache request that fails transiently is asked again, as Nix's file transfer asks (nixidae/nixidae#1700).

`maybeRetry` (`filetransfer.cc:942`): `download-attempts` tries in all, a transient failure only, and the wait of
`computeRetryDelayMs`.
"""

from __future__ import annotations

import socket
from contextlib import asynccontextmanager
from dataclasses import replace
from typing import TYPE_CHECKING

import pytest
from aiohttp import web

from nix_daemon_protocol.ids import StoreId
from pynixd.config import HTTPBinaryCacheSpec
from pynixd.exceptions import CacheFault
from pynixd.store import http_binary_cache
from pynixd.store.http_binary_cache import HTTPBinaryCacheStore, configure_transfer
from pynixd_store.builder.settings import TransferSettings
from pynixd_store.store_path import StorePath

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Iterator

HASH = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
PATH = f"/nix/store/{HASH}-test"
NAR = b"nar-bytes"
NARINFO = "\n".join(
    [
        f"StorePath: {PATH}",
        f"URL: nar/{HASH}.nar",
        "Compression: none",
        "NarHash: sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
        f"NarSize: {len(NAR)}",
        "References: ",
        "",
    ]
)
QUICK = TransferSettings(tries=3, retry_delay_ms=1, retry_delay_rate_limited_ms=1, retry_max_delay_ms=5)


@pytest.fixture(autouse=True)
def quick_retries() -> Iterator[None]:
    before = http_binary_cache._transfer
    configure_transfer(QUICK)
    yield
    configure_transfer(before)


class Answers:
    """The status each request to a route gets, in order; 200 once the list runs out."""

    def __init__(self, **statuses: list[int]) -> None:
        self.statuses = statuses
        self.asked: dict[str, int] = {}

    def next(self, route: str) -> int:
        self.asked[route] = self.asked.get(route, 0) + 1
        queued = self.statuses.get(route, [])
        return queued.pop(0) if queued else 200


@asynccontextmanager
async def serving(answers: Answers) -> AsyncIterator[HTTPBinaryCacheStore]:
    app = web.Application()

    async def cache_info(_request: web.Request) -> web.Response:
        return web.Response(text="StoreDir: /nix/store\nWantMassQuery: 1\nPriority: 30\n")

    async def narinfo(_request: web.Request) -> web.Response:
        status = answers.next("narinfo")
        return web.Response(text=NARINFO if status == 200 else "busy", status=status)

    async def nar(_request: web.Request) -> web.Response:
        status = answers.next("nar")
        return web.Response(body=NAR if status == 200 else b"busy", status=status)

    app.router.add_get("/nix-cache-info", cache_info)
    app.router.add_get(f"/{HASH}.narinfo", narinfo)
    app.router.add_get("/nar/{name}", nar)
    runner = web.AppRunner(app)
    await runner.setup()
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    await web.TCPSite(runner, "127.0.0.1", port).start()
    store = HTTPBinaryCacheStore(HTTPBinaryCacheSpec(store_id=StoreId("cache"), url=f"http://127.0.0.1:{port}"))
    await store.start()
    try:
        yield store
    finally:
        await store.close()
        await runner.cleanup()


async def test_a_narinfo_the_cache_was_too_busy_for_comes_on_the_next_try() -> None:
    answers = Answers(narinfo=[503, 500])
    async with serving(answers) as store:
        narinfo = await store.get_narinfo(StorePath(PATH))
    assert narinfo is not None
    assert answers.asked["narinfo"] == 3


async def test_a_nar_refused_for_its_rate_comes_on_the_next_try() -> None:
    answers = Answers(nar=[429])
    async with serving(answers) as store:
        narinfo = await store.get_narinfo(StorePath(PATH))
        assert narinfo is not None
        assert b"".join([chunk async for chunk in store.stream_nar(narinfo)]) == NAR
    assert answers.asked["nar"] == 2


async def test_a_request_the_cache_refuses_for_good_is_asked_once() -> None:
    """400 is `Misc` (`filetransfer.cc:787`): no try mends it."""
    answers = Answers(narinfo=[400])
    async with serving(answers) as store:
        with pytest.raises(CacheFault, match="HTTP 400"):
            await store._get_file(f"{HASH}.narinfo")
    assert answers.asked["narinfo"] == 1


async def test_a_cache_that_stays_busy_fails_after_download_attempts() -> None:
    answers = Answers(narinfo=[503] * 10)
    async with serving(answers) as store:
        with pytest.raises(CacheFault, match="HTTP 503"):
            await store._get_file(f"{HASH}.narinfo")
    assert answers.asked["narinfo"] == QUICK.tries


def test_download_attempts_reads_as_nix_reads_it() -> None:
    """`nix config show` names the setting by its primary name; a client may send the alias."""
    assert TransferSettings.from_nix_config({"filetransfer-retry-attempts": {"value": 2}}, {}).tries == 2
    assert TransferSettings.from_nix_config({}, {"download-attempts": "4"}) == replace(TransferSettings(), tries=4)
