"""A new connection to a store has one limit, from the end of the login to the end of Nix's handshake.

nixidae/nixidae#2379, part C of ``docs/design/liveness.md``. A builder that logs in and then answers no command held
each connection for ever: the community Mac builder on 2026-12-28. Real asyncssh and a real Unix socket on loopback.
"""

from __future__ import annotations

import contextlib
import time
from typing import TYPE_CHECKING

import anyio
import asyncssh
import pytest

from nix_daemon_protocol.ids import StoreId
from pynixd.config import ExternalUnixStoreSpec, SSHSubprocessStoreSpec
from pynixd.constants import STORE_START_LIMIT
from pynixd.exceptions import StoreUnreachable
from pynixd.store.external_unix import ExternalUnixStore
from pynixd.store.ssh import SSHSubprocessStore
from pynixd.store_start import start_limit

if TYPE_CHECKING:
    from collections.abc import AsyncIterator
    from pathlib import Path

LIMIT = 0.3
BACKOFF = 1.0


class _Open(asyncssh.SSHServer):
    def begin_auth(self, username: str) -> bool:
        return False


@contextlib.asynccontextmanager
async def _silent_builder(closed: anyio.Event, host_key: asyncssh.SSHKey | None = None) -> AsyncIterator[int]:
    """A builder that logs in, starts the command, and answers nothing; *closed* is set when the client ends it."""

    async def never_answers(process: asyncssh.SSHServerProcess[bytes]) -> None:
        with contextlib.suppress(asyncssh.Error, OSError):
            await process.stdin.read()
        closed.set()

    server = await asyncssh.listen(
        "127.0.0.1",
        0,
        server_factory=_Open,
        process_factory=never_answers,
        encoding=None,
        server_host_keys=[host_key or asyncssh.generate_private_key("ssh-ed25519")],
    )
    try:
        yield server.sockets[0].getsockname()[1]
    finally:
        server.close()
        await server.wait_closed()


@contextlib.asynccontextmanager
async def _ssh_store(port: int) -> AsyncIterator[SSHSubprocessStore]:
    spec = SSHSubprocessStoreSpec.model_validate(
        {
            "store_id": "mac",
            "host": "127.0.0.1",
            "port": port,
            "username": "pynixd",
            "monitor": False,
            "known_hosts": "accept-any",
        }
    )
    store = SSHSubprocessStore(spec)
    store.handshake_limit = LIMIT
    async with store._background.running():
        try:
            yield store
        finally:
            await store.close_ssh()


async def test_a_builder_that_logs_in_and_answers_nothing_fails_at_the_limit() -> None:
    closed = anyio.Event()
    async with _silent_builder(closed) as port, _ssh_store(port) as store:
        transport = await store.ensure_ssh()
        started = time.monotonic()
        with anyio.fail_after(10), pytest.raises(StoreUnreachable, match="handshake"):
            await store.create_conn()
        assert time.monotonic() - started < LIMIT + 2
        with anyio.fail_after(5):
            await closed.wait()
        assert store.conn is transport, "a silent channel closed the SSH connection and every build on it"


@contextlib.asynccontextmanager
async def _held_link(port: int, holding: anyio.Event, let_go: anyio.Event) -> AsyncIterator[int]:
    """A TCP relay to *port* that holds every byte from *holding* until *let_go*: a link that goes silent."""

    async def pump(source: anyio.abc.ByteReceiveStream, sink: anyio.abc.ByteSendStream) -> None:
        with contextlib.suppress(anyio.EndOfStream, anyio.BrokenResourceError, anyio.ClosedResourceError):
            async for chunk in source:
                if holding.is_set():
                    await let_go.wait()
                await sink.send(chunk)

    async def relay(client: anyio.abc.SocketStream) -> None:
        async with client, await anyio.connect_tcp("127.0.0.1", port) as server, anyio.create_task_group() as tg:
            tg.start_soon(pump, client, server)
            await pump(server, client)
            tg.cancel_scope.cancel()

    async def serve() -> None:
        await listener.serve(relay)

    listener = await anyio.create_tcp_listener(local_host="127.0.0.1")
    async with listener, anyio.create_task_group() as tg:
        tg.start_soon(serve)
        yield listener.extra(anyio.abc.SocketAttribute.local_port)
        tg.cancel_scope.cancel()


async def test_a_channel_that_opens_after_the_limit_is_closed() -> None:
    """A channel whose open the limit cut is still opened by the remote's late answer; pynixd closes it, or it holds
    one of ``sshd``'s ten sessions until the transport ends."""
    closed, holding, let_go = anyio.Event(), anyio.Event(), anyio.Event()
    async with (
        _silent_builder(closed) as port,
        _held_link(port, holding, let_go) as relayed,
        _ssh_store(relayed) as store,
    ):
        transport = await store.ensure_ssh()
        holding.set()
        with anyio.fail_after(10), pytest.raises(StoreUnreachable, match="handshake"):
            await store.create_conn()
        let_go.set()
        with anyio.fail_after(5):
            await closed.wait()
        assert store.conn is transport


async def test_the_limit_starts_after_the_login() -> None:
    """The backoff before a dial is outside the limit: a caller that waited for the dial still gets the whole limit."""
    closed = anyio.Event()
    async with _silent_builder(closed) as port, _ssh_store(port) as store:
        store.last_failure, store.backoff = time.monotonic(), BACKOFF
        started = time.monotonic()
        with anyio.fail_after(10), pytest.raises(StoreUnreachable, match="handshake"):
            await store.create_conn()
        assert time.monotonic() - started >= BACKOFF + LIMIT


async def test_a_socket_that_accepts_and_answers_nothing_fails_at_the_limit(tmp_path: Path) -> None:
    socket_path = tmp_path / "daemon.sock"
    held: list[anyio.abc.SocketStream] = []

    async def hold(stream: anyio.abc.SocketStream) -> None:
        held.append(stream)
        await anyio.sleep_forever()

    listener = await anyio.create_unix_listener(socket_path)
    async with listener, anyio.create_task_group() as tg:

        async def serve() -> None:
            await listener.serve(hold)

        tg.start_soon(serve)
        store = ExternalUnixStore(ExternalUnixStoreSpec(store_id=StoreId("cache"), socket_path=socket_path))
        store.handshake_limit = LIMIT
        started = time.monotonic()
        with anyio.fail_after(10), pytest.raises(StoreUnreachable, match="handshake"):
            await store.create_conn()
        assert time.monotonic() - started < LIMIT + 2
        tg.cancel_scope.cancel()


async def test_a_store_start_holds_one_login_and_one_handshake(tmp_path: Path) -> None:
    """The start limit grows by what a store's own login takes beyond the default: a slow builder is not cut at
    120 s and restarted for ever."""

    def builder(**fields: object) -> SSHSubprocessStore:
        spec = {"store_id": "mac", "host": "mac", "known_hosts": "accept-any", "monitor": False, **fields}
        return SSHSubprocessStore(SSHSubprocessStoreSpec.model_validate(spec))

    config = tmp_path / "ssh_config"
    await anyio.Path(config).write_text("Host mac\n  ConnectTimeout 90\n")

    assert await start_limit(builder()) == STORE_START_LIMIT
    assert await start_limit(builder(connect_timeout=100)) == STORE_START_LIMIT + 40
    assert await start_limit(builder(ssh_config=[str(config)])) == STORE_START_LIMIT + 30
    assert await start_limit(builder(ssh_options=["ConnectTimeout 80"])) == STORE_START_LIMIT + 20

    # The dial reports a file that cannot be read, and its start is tried again; here it would end pynixd.
    await anyio.Path(config).write_text("Host mac\n  Port notanumber\n")
    assert await start_limit(builder(ssh_config=[str(config)])) == STORE_START_LIMIT


async def test_a_store_that_closes_while_a_channel_opens_does_not_dial_again(monkeypatch: pytest.MonkeyPatch) -> None:
    closed, holding, let_go = anyio.Event(), anyio.Event(), anyio.Event()
    failures: list[Exception] = []
    async with (
        _silent_builder(closed) as port,
        _held_link(port, holding, let_go) as relayed,
        _ssh_store(relayed) as store,
    ):
        store.handshake_limit = 60.0
        await store.ensure_ssh()
        dials = 0
        dial = store._dial

        async def counted() -> asyncssh.SSHClientConnection:
            nonlocal dials
            dials += 1
            return await dial()

        monkeypatch.setattr(store, "_dial", counted)
        holding.set()

        async def caller() -> None:
            try:
                await store.create_conn()
            except Exception as error:  # noqa: BLE001 -- the test reads it
                failures.append(error)

        with anyio.fail_after(10):
            async with anyio.create_task_group() as tg:
                tg.start_soon(caller)
                await anyio.wait_all_tasks_blocked()
                await store._background.aclose()
        assert [type(error) for error in failures] == [StoreUnreachable]
        assert dials == 0
