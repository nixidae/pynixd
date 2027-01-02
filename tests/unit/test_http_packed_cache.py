"""The cache's second address, `/zstd`: each NAR compressed as it is sent.

`docs/design/compressed-cache.md`, nixidae/nixidae#2520. And what one function now does for both
addresses: a NAR of the wrong size is an error, and `HEAD` sends no NAR.
"""

from __future__ import annotations

import contextlib
import random
import threading
from typing import TYPE_CHECKING, Any, cast

import anyio
import anyio.to_thread
import pytest
import zstandard
from aiohttp import BasicAuth, web
from aiohttp.test_utils import TestClient, TestServer

from pynixd import http_server
from pynixd.http_server import PynixdHttpServer
from pynixd.store.binary_cache import parse_narinfo
from pynixd_store.store_path import StorePath

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Iterator

    from nix_daemon_protocol.valid_path_info import ValidPathInfo
    from pynixd.store.base import Store

HASH = "1" * 32
PATH = StorePath(path=f"/nix/store/{HASH}-widget")
MIB = 1024**2


class _Nars:
    """A store of one path, whose NAR is *pieces*. *fails* ends it with an error after them."""

    def __init__(self, pieces: list[bytes], *, size: int | None = None, fails: bool = False) -> None:
        self.pieces = pieces
        self.size = sum(map(len, pieces)) if size is None else size
        self.fails = fails
        self.holds: set[object] = set()
        self.opened = 0
        self.closed = 0

    def release_holds(self, holder: object) -> None:
        self.holds.discard(holder)

    async def read_nar(self, path: StorePath, nar_size: int) -> AsyncGenerator[bytes]:
        self.opened += 1
        try:
            for piece in self.pieces:
                yield piece
            if self.fails:
                raise OSError("the disk is gone")
        finally:
            self.closed += 1


def _server(nars: _Nars, **options: Any) -> PynixdHttpServer:
    server = PynixdHttpServer(cast("Store", nars), **options)
    narinfo = f"StorePath: {PATH}\nURL: x\nCompression: none\nNarHash: sha256:{'ab' * 32}\nNarSize: {nars.size or 1}\nReferences: \n"
    parsed = parse_narinfo(narinfo, expected_path=None)
    assert parsed is not None
    info = parsed.valid_path_info
    info.info.nar_size = nars.size

    async def resolve(hash_part: str) -> StorePath | None:
        return PATH if hash_part == HASH else None

    async def get(path: StorePath, holder: object | None = None) -> ValidPathInfo:
        if holder is not None:
            nars.holds.add(holder)
        return info

    server.resolve_path = resolve  # type: ignore[method-assign]  # one path, with no database
    server.get_path_info = get  # type: ignore[method-assign,assignment]  # the same
    return server


def _noise(mib: int) -> list[bytes]:
    """Pieces that no compressor makes smaller, so that each one reaches the socket."""
    source = random.Random(2520)
    return [source.randbytes(MIB) for _ in range(mib)]


def _unpacked(data: bytes) -> bytes:
    """*data*, which must be one whole zstd frame and nothing after it."""
    reader = zstandard.ZstdDecompressor().decompressobj()
    out = reader.decompress(data)
    assert reader.eof
    assert reader.unused_data == b""
    return out


async def _raw_get(port: int, url: str, *, method: str = "GET") -> bytes:
    """What the socket gives until the server closes it."""
    got = bytearray()
    async with await anyio.connect_tcp("127.0.0.1", port) as stream:
        await stream.send(f"{method} {url} HTTP/1.1\r\nHost: x\r\n\r\n".encode())
        with contextlib.suppress(anyio.EndOfStream, anyio.BrokenResourceError):
            while True:
                got += await stream.receive()
    return bytes(got)


@pytest.mark.parametrize(
    "pieces",
    [[], [b"x" * 100], [b"y" * MIB], [b"abc" * 50_000] * 40],
    ids=["nothing", "small", "one piece", "many small pieces"],
)
async def test_a_packed_nar_is_the_raw_one(pieces: list[bytes]) -> None:
    nars = _Nars(pieces)
    async with TestClient(TestServer(_server(nars).app)) as client:
        packed = await client.get(f"/zstd/nar/{HASH}.nar.zst")
        raw = await client.get(f"/nar/{HASH}.nar")
        assert (packed.status, raw.status) == (200, 200)
        assert "Content-Length" not in packed.headers
        assert raw.headers["Content-Length"] == str(nars.size)
        assert _unpacked(await packed.read()) == await raw.read() == b"".join(pieces)
    assert nars.closed == nars.opened == 2
    assert not nars.holds


async def test_the_packed_narinfo_differs_in_two_lines() -> None:
    async with TestClient(TestServer(_server(_Nars([b"x"])).app)) as client:
        raw = (await (await client.get(f"/{HASH}.narinfo")).text()).splitlines()
        packed = (await (await client.get(f"/zstd/{HASH}.narinfo")).text()).splitlines()
        assert (
            await (await client.get("/zstd/nix-cache-info")).text()
            == await (await client.get("/nix-cache-info")).text()
        )
    assert [pair for pair in zip(raw, packed, strict=True) if pair[0] != pair[1]] == [
        (f"URL: nar/{HASH}.nar", f"URL: nar/{HASH}.nar.zst"),
        ("Compression: none", "Compression: zstd"),
    ]


@pytest.mark.parametrize(
    "url", [f"/zstd/nar/{HASH}.nar", f"/nar/{HASH}.nar.zst", f"/zstd/nar/{HASH}.nar.xz", "/zstd/x.narinfo"]
)
async def test_each_address_has_one_kind_of_file(url: str) -> None:
    nars = _Nars([b"x"])
    async with TestClient(TestServer(_server(nars).app)) as client:
        assert (await client.get(url)).status == 404
    assert nars.opened == 0


async def test_the_password_counts_for_the_packed_address() -> None:
    async with TestClient(TestServer(_server(_Nars([b"x"]), username="u", password="p").app)) as client:
        for url in (f"/zstd/{HASH}.narinfo", f"/zstd/nar/{HASH}.nar.zst", "/zstd/nix-cache-info"):
            assert (await client.get(url)).status == 401
            assert (await client.get(url, auth=BasicAuth("u", "p"))).status == 200


@pytest.mark.parametrize("url", [f"/zstd/nar/{HASH}.nar.zst", f"/nar/{HASH}.nar"])
@pytest.mark.parametrize("fault", ["fails", "short", "long"])
async def test_a_broken_nar_has_no_end(url: str, fault: str) -> None:
    """Without the check of the size, a short NAR ended as a whole one does."""
    size = {"fails": 5, "short": 5, "long": 2}[fault] * MIB
    nars = _Nars(_noise(4), size=size, fails=fault == "fails")
    async with TestServer(_server(nars).app) as server:
        assert server.port is not None
        with anyio.fail_after(20):
            got = await _raw_get(server.port, url)
    assert len(got) > MIB
    assert not got.endswith(b"0\r\n\r\n")
    head, body = got.split(b"\r\n\r\n", 1)
    if b"Content-Length" in head and fault != "long":
        assert len(body) < size
    assert len(body) <= size
    assert nars.closed == 1
    assert not nars.holds


@pytest.mark.parametrize("url", [f"/zstd/nar/{HASH}.nar.zst", f"/nar/{HASH}.nar"])
async def test_head_sends_no_nar(url: str) -> None:
    nars = _Nars(_noise(2))
    async with TestServer(_server(nars).app) as server:
        assert server.port is not None
        async with await anyio.connect_tcp("127.0.0.1", server.port) as stream:
            await stream.send(
                f"HEAD {url} HTTP/1.1\r\nHost: x\r\n\r\nGET /nix-cache-info HTTP/1.1\r\nHost: x\r\n\r\n".encode()
            )
            got = bytearray()
            with anyio.fail_after(10):
                while b"StoreDir" not in got:
                    got += await stream.receive()
    first, second = bytes(got).split(b"\r\n\r\n", 1)
    assert first.startswith(b"HTTP/1.1 200")
    assert second.startswith(b"HTTP/1.1 200")
    assert nars.opened == 0


async def test_a_client_that_stops_reading_keeps_no_place_and_goes_on_later() -> None:
    """Nix stops reading while it waits for a lock. No limit ends that (``docs/design/waits.md``)."""
    nars = _Nars(_noise(32))
    http = _server(nars)
    async with TestClient(TestServer(http.app)) as client:
        response = await client.get(f"/zstd/nar/{HASH}.nar.zst")
        await anyio.sleep(0.5)  # the time in which a server that holds a place, or reads ahead, would show it
        assert not nars.closed
        assert http.pack_slots.borrowed_tokens == 0
        assert _unpacked(await response.read()) == b"".join(nars.pieces)
    assert nars.closed == 1


class _Blocking:
    """A compressor whose calls wait, and that says when two overlap or when one comes after the end."""

    def __init__(self) -> None:
        self.go = threading.Event()
        self.lock = threading.Lock()
        self.running = 0
        self.most = 0
        self.calls = 0
        self.threads: set[int] = set()

    def compress(self, data: bytes) -> bytes:
        with self.lock:
            self.calls += 1
            self.running += 1
            self.most = max(self.most, self.running)
            self.threads.add(threading.get_ident())
        self.go.wait(20)
        with self.lock:
            self.running -= 1
        return b"c"

    def flush(self) -> bytes:
        self.threads.add(threading.get_ident())
        return b"f"


@pytest.fixture
def blocking(monkeypatch: pytest.MonkeyPatch) -> Iterator[_Blocking]:
    fake = _Blocking()
    monkeypatch.setattr(http_server, "compressor", lambda _kind: fake)
    yield fake
    fake.go.set()


async def test_one_download_more_than_the_places_waits(blocking: _Blocking) -> None:
    http = _server(_Nars([b"x"]))
    http.pack_slots = anyio.CapacityLimiter(2)
    async with TestClient(TestServer(http.app)) as client, anyio.create_task_group() as tg:

        async def get() -> None:
            assert await (await client.get(f"/zstd/nar/{HASH}.nar.zst")).read() == b"cf"

        for _ in range(3):
            tg.start_soon(get)
        with anyio.fail_after(10):
            while http.pack_slots.statistics().tasks_waiting != 1:
                await anyio.sleep(0.01)  # a limiter has no event for a waiter
        assert blocking.running == 2
        blocking.go.set()
    assert blocking.most == 2
    assert blocking.calls == 3
    assert threading.get_ident() not in blocking.threads


async def test_a_stop_in_the_middle_of_a_call_leaves_the_compressor_alone(blocking: _Blocking) -> None:
    """aiohttp's stop cancels the handler and does not wait for its thread. One call more then ends the process."""
    nars = _Nars([b"x" * MIB, b"y" * MIB])
    runner = web.AppRunner(_server(nars).app, shutdown_timeout=0.1)
    await runner.setup()
    await web.TCPSite(runner, "127.0.0.1", 0).start()
    async with await anyio.connect_tcp("127.0.0.1", runner.addresses[0][1]) as stream:
        await stream.send(f"GET /zstd/nar/{HASH}.nar.zst HTTP/1.1\r\nHost: x\r\n\r\n".encode())
        with anyio.fail_after(10):
            while not blocking.running:
                await anyio.sleep(0.01)  # it runs on a thread that has no event loop
            await runner.cleanup()
        assert blocking.running == 1
        blocking.go.set()
    assert blocking.calls == 1
    assert not nars.holds


@pytest.mark.parametrize(("cores", "places"), [(None, 1), (1, 1), (2, 1), (6, 3), (64, 4)])
def test_the_places_for_the_cores(monkeypatch: pytest.MonkeyPatch, cores: int | None, places: int) -> None:
    """anyio takes a limiter of 0 places, and each download then waits for ever."""
    monkeypatch.setattr("os.process_cpu_count", lambda: cores)
    assert http_server._pack_slots() == places
