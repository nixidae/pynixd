"""A large NAR comes from a bucket in ranges, in order and whole (`docs/design/ranged-downloads.md`, nixidae/nixidae#2457)."""

from __future__ import annotations

import contextlib
import random
from typing import TYPE_CHECKING, Any

import anyio
import anyio.from_thread
import anyio.to_thread
import botocore.session
import pytest
from aiohttp import web
from compression import zstd

from nix_daemon_protocol.ids import StoreId
from pynixd.config import HTTPBinaryCacheSpec, S3BinaryCacheSpec
from pynixd.exceptions import CacheFault, NarGone
from pynixd.store import http_binary_cache, ranges
from pynixd.store.binary_cache import parse_narinfo
from pynixd.store.http_binary_cache import HTTPBinaryCacheStore, configure_transfer
from pynixd_store.builder.settings import TransferSettings
from tests._conftest.s3_bucket import s3_bucket

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, AsyncIterator, Iterator
    from pathlib import Path

    from pynixd.store.binary_cache import NarInfo
    from pynixd.store.s3_binary_cache import S3BinaryCacheStore

RANGE = 4096
BODY = random.Random(1).randbytes(10 * RANGE + 123)  # noqa: S311 -- bytes that do not compress; no secret
RANGES = 11


@pytest.fixture(autouse=True)
def small_ranges(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    monkeypatch.setattr(ranges, "RANGE_BYTES", RANGE)
    monkeypatch.setattr(http_binary_cache, "RANGE_BYTES", RANGE)
    before = http_binary_cache._transfer
    configure_transfer(TransferSettings(tries=3, retry_delay_ms=1, retry_delay_rate_limited_ms=1, retry_max_delay_ms=5))
    yield
    configure_transfer(before)


class Server:
    """`/nar/NAME` in ranges. A test sets what goes wrong, by the number of the range."""

    def __init__(self) -> None:
        self.objects = {"one": BODY}
        self.asked: list[int | None] = []
        """The number of the range of each request; `None` for one without a range."""
        self.answers: dict[int, list[web.Response | str]] = {}
        """What the next requests for a range get in place of it: an answer, or `cut` for half of it."""
        self.tags: dict[int, str] = {}
        self.knows_ranges = True
        self.gate: dict[int, anyio.Event] = {}
        """A range waits for its event."""
        self.held: anyio.Event | None = None
        """Each range but the first waits for this one."""
        self.now = 0
        self.most = 0
        self.arrived = anyio.Condition()

    async def nar(self, request: web.Request) -> web.StreamResponse:
        body = self.objects[request.match_info["name"]]
        said = request.headers.get("Range")
        if said is None or not self.knows_ranges:
            self.asked.append(None)
            return web.Response(body=body)
        first, last = (int(n) for n in said.removeprefix("bytes=").split("-"))
        number = first // RANGE
        self.now += 1
        self.most = max(self.most, self.now)
        async with self.arrived:
            self.asked.append(number)
            self.arrived.notify_all()
        try:
            if number in self.gate:
                await self.gate[number].wait()
            if number and self.held is not None:
                await self.held.wait()
            queued = self.answers.get(number)
            special = queued.pop(0) if queued else None
            if isinstance(special, web.Response):
                return special
            part = body[first : last + 1]
            response = web.StreamResponse(
                status=206,
                headers={
                    "Content-Range": f"bytes {first}-{first + len(part) - 1}/{len(body)}",
                    "Content-Length": str(len(part)),
                    "ETag": self.tags.get(number, '"a"'),
                },
            )
            await response.prepare(request)
            if special == "cut":
                await response.write(part[: len(part) // 2])
                if request.transport is not None:
                    request.transport.close()
                return response
            await response.write(part)
            return response
        finally:
            self.now -= 1

    async def until_asked(self, count: int) -> None:
        async with self.arrived:
            while len(self.asked) < count:
                await self.arrived.wait()


@contextlib.asynccontextmanager
async def serving(server: Server, *, in_flight: int = 4) -> AsyncIterator[HTTPBinaryCacheStore]:
    async def cache_info(_request: web.Request) -> web.Response:
        return web.Response(text="StoreDir: /nix/store\nWantMassQuery: 1\nPriority: 30\n")

    app = web.Application()
    app.router.add_get("/nix-cache-info", cache_info)
    app.router.add_get("/nar/{name}", server.nar)
    # Not 0: aiohttp takes that for no limit, and waits for a handler that a test holds.
    runner = web.AppRunner(app, shutdown_timeout=0.1)
    await runner.setup()
    await web.TCPSite(runner, "127.0.0.1", 0).start()
    port = runner.addresses[0][1]
    store = HTTPBinaryCacheStore(HTTPBinaryCacheSpec(store_id=StoreId("cache"), url=f"http://127.0.0.1:{port}"))
    store.ranges_in_flight = in_flight
    try:
        async with store:
            yield store
    finally:
        await runner.cleanup()


def _narinfo(name: str = "one", size: int = len(BODY), compression: str = "none") -> NarInfo:
    parsed = parse_narinfo(
        "\n".join(
            [
                f"StorePath: /nix/store/{'a' * 32}-{name}",
                f"URL: nar/{name}",
                f"Compression: {compression}",
                f"FileSize: {size}",
                f"NarHash: sha256:{'b' * 64}",
                f"NarSize: {size}",
                "References: ",
                "",
            ]
        ),
        expected_path=None,
    )
    assert parsed is not None
    return parsed


async def _read(pieces: AsyncGenerator[bytes]) -> bytes:
    async with contextlib.aclosing(pieces):
        return b"".join([piece async for piece in pieces])


@pytest.mark.parametrize("size", [RANGE + 1, 2 * RANGE, len(BODY)])
async def test_the_ranges_make_the_whole(size: int) -> None:
    server = Server()
    server.objects["one"] = BODY[:size]
    async with serving(server) as store:
        assert await _read(store.stream_nar(_narinfo(size=size))) == BODY[:size]
    assert sorted(server.asked, key=str) == sorted(range(-(-size // RANGE)), key=str)


async def test_a_compressed_nar_comes_in_ranges_too() -> None:
    server = Server()
    server.objects["one"] = packed = zstd.compress(BODY)
    async with serving(server) as store:
        assert await _read(store.stream_nar(_narinfo(size=len(packed), compression="zstd"))) == BODY
    assert None not in server.asked


async def test_a_late_first_range_keeps_its_place() -> None:
    server = Server()
    server.gate[1] = anyio.Event()
    async with serving(server) as store, anyio.create_task_group() as tg:

        async def release() -> None:
            await server.until_asked(4)
            server.gate[1].set()

        tg.start_soon(release)
        assert await _read(store.stream_nar(_narinfo())) == BODY


async def test_a_small_nar_is_one_plain_request() -> None:
    server = Server()
    server.objects["one"] = BODY[:RANGE]
    async with serving(server) as store:
        assert await _read(store.stream_nar(_narinfo(size=RANGE))) == BODY[:RANGE]
    assert server.asked == [None]


async def test_a_server_without_ranges_sends_the_whole_once() -> None:
    server = Server()
    server.knows_ranges = False
    async with serving(server) as store:
        assert await _read(store.stream_nar(_narinfo())) == BODY
    assert server.asked == [None]


@pytest.mark.parametrize("number", [0, 3])
async def test_a_range_that_breaks_off_is_asked_again(number: int) -> None:
    server = Server()
    server.answers[number] = ["cut", web.Response(status=503)] if number else ["cut"]
    async with serving(server) as store:
        assert await _read(store.stream_nar(_narinfo())) == BODY
    assert server.asked.count(number) == (3 if number else 2)


async def test_a_range_that_stays_away_fails_its_nar_alone() -> None:
    """An error in a task of the store's would end the store."""
    server = Server()
    server.answers[3] = [web.Response(status=503) for _ in range(3)]
    async with serving(server) as store:
        with pytest.raises(CacheFault, match="HTTP 503"):
            await _read(store.stream_nar(_narinfo()))
        assert server.asked.count(3) == 3
        assert await _read(store.stream_nar(_narinfo())) == BODY


@pytest.mark.parametrize(
    ("answer", "error", "says"),
    [
        (web.Response(status=200, body=BODY), CacheFault, "stopped to answer in ranges"),
        (web.Response(status=404), NarGone, "does not exist"),
        (web.Response(status=403, text="<Error><Code>AccessDenied</Code></Error>"), CacheFault, "HTTP 403"),
        (web.Response(status=206, headers={"Content-Range": "bytes 0-9/99"}), CacheFault, "not the range"),
        (web.Response(status=206, headers={"Content-Range": "bytes 0-9/*"}), CacheFault, "no use"),
    ],
    ids=["whole", "gone", "refused", "other-range", "no-size"],
)
async def test_a_wrong_answer_to_a_later_range(answer: web.Response, error: type[Exception], says: str) -> None:
    server = Server()
    server.answers[2] = [answer]
    async with serving(server) as store:
        with pytest.raises(error, match=says):
            await _read(store.stream_nar(_narinfo()))
    assert server.asked.count(2) == 1


async def test_a_clock_that_was_wrong_for_one_request_does_not_end_the_nar() -> None:
    server = Server()
    server.answers[2] = [web.Response(status=403, text="<Error><Code>RequestTimeTooSkewed</Code></Error>")]
    async with serving(server) as store:
        assert await _read(store.stream_nar(_narinfo())) == BODY


async def test_an_object_that_changes_under_the_reader_is_a_fault() -> None:
    server = Server()
    server.tags[4] = '"b"'
    async with serving(server) as store:
        with pytest.raises(CacheFault, match="changed while it was read"):
            await _read(store.stream_nar(_narinfo()))


async def test_a_range_that_drips_is_asked_again(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(http_binary_cache, "_SLOW_SECONDS", 0.2)
    server = Server()
    server.gate[2] = anyio.Event()
    async with serving(server) as store, anyio.create_task_group() as tg:

        async def later() -> None:
            async with server.arrived:
                while server.asked.count(2) < 1:
                    await server.arrived.wait()
            server.answers[2] = [_dripping()]
            server.gate[2].set()

        tg.start_soon(later)
        # The limit of the socket would end it too, after a minute.
        with anyio.fail_after(20):
            assert await _read(store.stream_nar(_narinfo())) == BODY
    assert server.asked.count(2) == 2


def _dripping() -> web.Response:
    """The headers of the range, and one byte of it, then nothing for longer than the limit."""

    async def drip() -> AsyncIterator[bytes]:
        yield BODY[2 * RANGE : 2 * RANGE + 1]
        await anyio.sleep_forever()

    total = len(BODY)
    return web.Response(
        status=206,
        body=drip(),
        headers={"Content-Range": f"bytes {2 * RANGE}-{3 * RANGE - 1}/{total}", "ETag": '"a"'},
    )


async def test_a_reader_that_stops_leaves_no_request() -> None:
    server = Server()
    server.held = anyio.Event()
    async with serving(server) as store:
        pieces = store.stream_nar(_narinfo())
        await anext(pieces)
        await server.until_asked(4)
        await pieces.aclose()
        assert store._ranged == 0
        assert store._session is not None
        connector: Any = store._session.connector  # aiohttp types no `_acquired`
        assert not connector._acquired
        server.held.set()
        server.held = None
        assert await _read(store.stream_nar(_narinfo())) == BODY


@pytest.mark.parametrize(("in_flight", "share"), [(6, 3), (2, 2)])
async def test_a_nar_that_nobody_reads_leaves_the_others_their_share(in_flight: int, share: int) -> None:
    """The half of six; and two of two, as a NAR with one range at a time is slower than one request."""
    server = Server()
    server.objects["two"] = BODY
    async with serving(server, in_flight=in_flight) as store:
        idle = store.stream_nar(_narinfo())
        await anext(idle)
        # The first range is with the reader, and as many as the store may have wait for it.
        await server.until_asked(1 + in_flight)
        await anyio.wait_all_tasks_blocked()
        assert server.now == 0
        server.held = anyio.Event()

        async def release() -> None:
            # Its first range is with its reader, and its share waits.
            await server.until_asked(1 + in_flight + 1 + share)
            await anyio.wait_all_tasks_blocked()
            assert server.now == share
            assert server.held is not None
            server.held.set()

        async with anyio.create_task_group() as tg:
            tg.start_soon(release)
            assert await _read(store.stream_nar(_narinfo("two"))) == BODY
        assert len(server.asked) == 1 + in_flight + RANGES
        await idle.aclose()


async def test_no_more_ranges_at_once_than_the_store_may_have() -> None:
    server = Server()
    server.held = anyio.Event()
    async with serving(server, in_flight=5) as store, anyio.create_task_group() as tg:

        async def release() -> None:
            # The reader took the first one, so five later ones wait.
            await server.until_asked(6)
            await anyio.wait_all_tasks_blocked()
            assert server.now == 5
            assert server.held is not None
            server.held.set()

        tg.start_soon(release)
        assert await _read(store.stream_nar(_narinfo())) == BODY
    assert server.most == 5


@pytest.mark.parametrize("compression", ["none", "zstd"])
async def test_a_store_that_closes_says_so_to_its_reader(compression: str) -> None:
    """Never an early end: that would look like a damaged object."""
    server = Server()
    server.objects["one"] = body = BODY if compression == "none" else zstd.compress(BODY)
    server.held = anyio.Event()
    async with serving(server) as store:
        failed: list[Exception] = []

        async def read() -> None:
            try:
                await _read(store.stream_nar(_narinfo(size=len(body), compression=compression)))
            except Exception as error:  # noqa: BLE001 -- the test looks at it
                failed.append(error)

        async with anyio.create_task_group() as tg:
            tg.start_soon(read)
            await server.until_asked(4)
            await store._background.aclose()
        server.held.set()
    assert [str(error) for error in failed] == ["store cache closed before its NAR stream ended"]


@contextlib.asynccontextmanager
async def _bucket(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, objects: dict[str, bytes]
) -> AsyncIterator[S3BinaryCacheStore]:
    with s3_bucket(monkeypatch, tmp_path / "cache-home") as server:
        s3 = botocore.session.get_session().create_client("s3", endpoint_url=server.endpoint, region_name="us-east-1")
        s3.put_object(Bucket="cache", Key="nix-cache-info", Body=b"StoreDir: /nix/store\n")
        for name, body in objects.items():
            s3.put_object(Bucket="cache", Key=f"nar/{name}", Body=body)
        spec = S3BinaryCacheSpec(store_id=StoreId("s3"), bucket="cache", endpoint=server.endpoint)
        async with spec.to_store("s3") as store:
            yield store


async def test_more_nars_than_half_the_threads_all_end(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """Each NAR holds a thread for its restore and one for its codec while it waits for a range, and the range waits for
    its signature. Signatures from the same pool stopped 20 NARs for ever. The server checks each signature.

    `pynixd_store.add.stage_nar` is the restore: a thread that asks the loop for each piece.
    """
    count = 24
    packed = zstd.compress(BODY)
    async with _bucket(monkeypatch, tmp_path, {str(n): packed for n in range(count)}) as store:
        restoring = anyio.CapacityLimiter(count)
        # The codecs and, without a limiter of their own, the signatures: fewer threads than NARs.
        anyio.to_thread.current_default_thread_limiter().total_tokens = count // 2
        done: list[bytes] = []

        async def take(name: str) -> None:
            pieces = store.stream_nar(_narinfo(name, size=len(packed), compression="zstd"))

            def restore() -> bytes:
                out = b""
                while piece := anyio.from_thread.run(anext, pieces, b""):
                    out += piece
                return out

            async with contextlib.aclosing(pieces):
                done.append(await anyio.to_thread.run_sync(restore, limiter=restoring))

        try:
            with anyio.fail_after(60):
                async with anyio.create_task_group() as tg:
                    for n in range(count):
                        tg.start_soon(take, str(n))
        finally:
            anyio.to_thread.current_default_thread_limiter().total_tokens = 40
        assert done == [BODY] * count
