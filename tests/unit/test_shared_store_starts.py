"""A machine that a client names and that says nothing holds up that client alone. nixidae/nixidae#2386.

One lock covered the start of every backend, so a client that named a good cache waited for the start of a silent one
that another client named. ``docs/design/waits.md``, change 6. Real sockets on loopback.
"""

from __future__ import annotations

import base64
import contextlib
from typing import TYPE_CHECKING

import anyio
import asyncssh
import pytest
from structlog.testing import capture_logs

from nix_daemon_protocol.ids import StoreId
from pynixd import Server, store_start
from pynixd.config import PynixdSettings
from pynixd.exceptions import PynixdError
from pynixd.session_builders import SessionBuilderError
from pynixd.store_start import SharedStarts
from pynixd.substituters import ClientSubstituters
from pynixd_store.background import Background
from tests.functional.mock_store import MockStore
from tests.unit.test_connection_limit import _silent_builder

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Sequence

    from pynixd.substituters import Substituter

_INFO = b"StoreDir: /nix/store\nPriority: 40\n"
_ANSWER = b"HTTP/1.1 200 OK\r\nContent-Length: %d\r\nConnection: close\r\n\r\n%s" % (len(_INFO), _INFO)


class _Cache:
    """A cache that takes each connection, and answers ``nix-cache-info`` once *speaks* is set."""

    def __init__(self) -> None:
        self.url = ""
        self.asked = 0
        self.reached = anyio.Event()
        self.speaks = anyio.Event()

    async def _serve(self, stream: anyio.abc.SocketStream) -> None:
        async with stream:
            with contextlib.suppress(anyio.EndOfStream, anyio.BrokenResourceError):
                await stream.receive()
                self.asked += 1
                self.reached.set()
                await self.speaks.wait()
                await stream.send(_ANSWER)

    @contextlib.asynccontextmanager
    async def running(self) -> AsyncIterator[_Cache]:
        listener = await anyio.create_tcp_listener(local_host="127.0.0.1")
        self.url = f"http://127.0.0.1:{listener.extra(anyio.abc.SocketAttribute.local_port)}"
        async with listener, anyio.create_task_group() as tg:
            tg.start_soon(listener.serve, self._serve)
            try:
                yield self
            finally:
                tg.cancel_scope.cancel()


@contextlib.asynccontextmanager
async def _caches() -> AsyncIterator[tuple[_Cache, _Cache, ClientSubstituters]]:
    """A silent cache, one that answers, and the backends of the clients that name them."""
    async with _Cache().running() as silent, _Cache().running() as good:
        good.speaks.set()
        substituters = ClientSubstituters(PynixdSettings())
        async with substituters.running():
            yield silent, good, substituters


class _Client:
    """One client whose query names *urls*."""

    def __init__(self, substituters: ClientSubstituters, urls: Sequence[str]) -> None:
        self._substituters = substituters
        self._urls = urls
        self.scope = anyio.CancelScope()
        self.found: tuple[Substituter, ...] | None = None
        self.error: Exception | None = None

    async def asks(self) -> None:
        with self.scope:
            try:
                self.found = await self._substituters.resolve(self._urls, [])
            except Exception as e:  # noqa: BLE001 -- the test reads it
                self.error = e


async def test_a_silent_cache_holds_up_no_client_that_names_another() -> None:
    async with _caches() as (silent, good, substituters), anyio.create_task_group() as tg:
        tg.start_soon(_Client(substituters, [silent.url]).asks)
        await silent.reached.wait()
        with anyio.fail_after(5):
            [found] = await substituters.resolve([good.url], [])
        assert found.store.reference_key is not None
        tg.cancel_scope.cancel()


async def test_a_client_that_leaves_ends_its_own_wait_alone() -> None:
    """The first client ran the start, so its end was the end of the start for the one behind it."""
    async with _caches() as (silent, _good, substituters), anyio.create_task_group() as tg:
        first, second = _Client(substituters, [silent.url]), _Client(substituters, [silent.url])
        tg.start_soon(first.asks)
        await silent.reached.wait()
        tg.start_soon(second.asks)
        await anyio.wait_all_tasks_blocked()
        first.scope.cancel()
        await anyio.wait_all_tasks_blocked()
        silent.speaks.set()
        with anyio.fail_after(5):
            while second.found is None:  # noqa: ASYNC110 -- the group outlives the client, and no event says it ended
                await anyio.sleep(0.01)
    assert first.found is None
    assert len(second.found or ()) == 1
    assert silent.asked == 1, "the second client dialled again"


async def test_ten_clients_of_a_silent_cache_dial_it_once(monkeypatch: pytest.MonkeyPatch) -> None:
    """Each of them waited a whole limit after the one before it. The outcome of one start is the answer of all."""
    monkeypatch.setattr(store_start, "STORE_START_LIMIT", 0.5)
    async with _caches() as (silent, good, substituters):
        clients = [_Client(substituters, [silent.url, good.url]) for _ in range(10)]
        with capture_logs() as logs, anyio.fail_after(5):
            async with anyio.create_task_group() as tg:
                for client in clients:
                    tg.start_soon(client.asks)
        assert [len(client.found or ()) for client in clients] == [1] * 10, "the good cache still answers"
    assert silent.asked == 1
    [failed] = [entry for entry in logs if entry["event"] == "client_substituter_start_failed"]
    assert (failed["error"], failed["retry_in"]) == ("its start took longer than 0.5 s", 60)


async def test_a_failed_start_counts_when_every_client_has_left(monkeypatch: pytest.MonkeyPatch) -> None:
    """A person who stops a slow command and runs it again waited each time: no start ever reached its limit."""
    monkeypatch.setattr(store_start, "STORE_START_LIMIT", 0.5)
    async with _caches() as (silent, _good, substituters), anyio.create_task_group() as tg:
        client = _Client(substituters, [silent.url])
        tg.start_soon(client.asks)
        await silent.reached.wait()
        [start] = substituters._starts._running.values()
        client.scope.cancel()
        with anyio.fail_after(5):
            await start.done.wait()
        assert await substituters.resolve([silent.url], []) == ()
    assert silent.asked == 1, "the cache cools down, so nobody dials it"


async def test_a_client_that_waits_when_pynixd_stops_gets_an_error() -> None:
    async with _caches() as (silent, _good, substituters), anyio.create_task_group() as tg:
        client = _Client(substituters, [silent.url])
        tg.start_soon(client.asks)
        await silent.reached.wait()
        with anyio.fail_after(5):
            await substituters.close()
            while client.error is None:  # noqa: ASYNC110 -- no event says that the client has its error
                await anyio.sleep(0.01)
    assert isinstance(client.error, PynixdError)


async def test_an_unexpected_error_reaches_each_client_and_not_the_service() -> None:
    """An error in a task of a `Background` ends all its loops, and with them the backends of every client."""
    background = Background("test")
    errors: list[str] = []
    begun, go_on = anyio.Event(), anyio.Event()

    async def breaks() -> None:
        begun.set()
        await go_on.wait()
        raise RuntimeError("a bug")

    async def works() -> int:
        return 7

    async with background.running():
        starts: SharedStarts[str, int | None] = SharedStarts(background.spawn)

        async def client() -> None:
            try:
                await starts.run("a", breaks)
            except RuntimeError as e:
                errors.append(str(e))

        with capture_logs() as logs:
            async with anyio.create_task_group() as tg:
                tg.start_soon(client)
                tg.start_soon(client)
                await begun.wait()
                await anyio.wait_all_tasks_blocked()
                go_on.set()
        assert errors == ["a bug", "a bug"]
        assert [entry["event"] for entry in logs] == ["store_start_raised"], "nobody may be left to report it"
        assert background.open
        assert await starts.run("a", works) == 7


async def test_a_builder_that_logs_in_and_says_nothing_is_refused_at_the_limit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A builder that a client names had no limit for its start as a whole, as a configured one has."""
    monkeypatch.setattr(store_start, "STORE_START_LIMIT", 0.5)
    server = Server(
        stores={StoreId("local"): MockStore("local", feature_matrix={"x86_64-linux": set()})},
        ssh_port=None,
        unix_path=None,
        stall_traceback_seconds=0,
    )
    key = asyncssh.generate_private_key("ssh-ed25519")
    encoded = base64.b64encode(key.export_public_key()).decode()
    closed = anyio.Event()
    async with _silent_builder(closed, key) as port, server:
        builders = server.ctx.session_builders
        assert builders is not None
        line = f"ssh-ng://nix@127.0.0.1:{port}?base64-ssh-public-host-key={encoded} x86_64-linux - 1 1"
        with capture_logs() as logs, anyio.fail_after(20), pytest.raises(SessionBuilderError, match="cannot open"):
            await builders.stores_for(line)
        with anyio.fail_after(5):
            await closed.wait()
    assert [entry["error"] for entry in logs if entry["event"] == "store_start_failed"] == [
        "its start took longer than 0.5 s"
    ]
