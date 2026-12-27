"""The reverse acceptor holds a bounded number of builders that wait for admission.

It took every connection, and a peer that dialled in and never logged in,
or logged in and never answered the registration, held its place forever.
The SSH listener's count (`ssh_startups`) now bounds the acceptor too.
nixidae/security#57.
"""

from __future__ import annotations

from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, cast

import anyio
import asyncssh

from pynixd.config import ReverseAcceptorSettings
from pynixd.reverse_server import start_reverse_acceptor

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

    from anyio.abc import SocketStream, TaskGroup


def _settings(**changes: Any) -> ReverseAcceptorSettings:
    return ReverseAcceptorSettings(enabled=True, host="127.0.0.1", port=0, authorized_builder_keys=None, **changes)


async def _acceptor(tg: TaskGroup, settings: ReverseAcceptorSettings) -> asyncssh.SSHAcceptor:
    def spawn(fn: Callable[[], Awaitable[None]]) -> None:
        async def run() -> None:
            await fn()

        tg.start_soon(run)

    acceptor = await start_reverse_acceptor(
        cast("Any", SimpleNamespace()),
        settings,
        spawn,
        host_key=asyncssh.generate_private_key("ssh-ed25519"),
    )
    assert acceptor is not None
    return acceptor


async def _banner(stream: SocketStream) -> bytes:
    with anyio.fail_after(10):
        return await stream.receive()


async def _closed_within(stream: SocketStream, seconds: float) -> bool:
    """Whether the acceptor closes *stream* within *seconds*. It sends its version and key exchange
    as the connection opens, before it can refuse it, so this reads past them."""
    with anyio.move_on_after(seconds):
        try:
            while True:
                await stream.receive()
        except (anyio.EndOfStream, anyio.BrokenResourceError):
            return True
    return False


async def test_a_dialler_past_the_limit_is_closed() -> None:
    async with anyio.create_task_group() as tg:
        acceptor = await _acceptor(tg, _settings(max_startups=2))
        port = acceptor.get_port()
        try:
            silent = [await anyio.connect_tcp("127.0.0.1", port) for _ in range(2)]
            for stream in silent:
                assert (await _banner(stream)).startswith(b"SSH-2.0-")
            third = await anyio.connect_tcp("127.0.0.1", port)
            assert await _closed_within(third, 10)
            for stream in silent:
                await stream.aclose()
            await anyio.sleep(0.2)
            # Their places are free again.
            fourth = await anyio.connect_tcp("127.0.0.1", port)
            assert not await _closed_within(fourth, 1)
            await fourth.aclose()
        finally:
            acceptor.close()
            await acceptor.wait_closed()
            tg.cancel_scope.cancel()


class _Builder(asyncssh.SSHServer):
    """A builder that lets the acceptor log in and never answers the registration."""

    def begin_auth(self, username: str) -> bool:
        return False


async def _never_answer(_process: asyncssh.SSHServerProcess[bytes]) -> None:
    await anyio.sleep_forever()


async def test_a_builder_that_never_registers_is_dropped() -> None:
    # `login_timeout` bounds the handshake too: at host load 88 the handshake alone took over 1 s, and the drop
    # came as a reset of the dial, before the registration read this test is about (nixidae/nixidae#2239).
    async with anyio.create_task_group() as tg:
        acceptor = await _acceptor(tg, _settings(login_timeout=3))
        try:
            builder = await asyncssh.connect_reverse(
                "127.0.0.1",
                acceptor.get_port(),
                server_factory=_Builder,
                server_host_keys=[asyncssh.generate_private_key("ssh-ed25519")],
                process_factory=_never_answer,
                encoding=None,
                config=None,
            )
            with anyio.fail_after(10):
                await builder.wait_closed()
        finally:
            acceptor.close()
            await acceptor.wait_closed()
            tg.cancel_scope.cancel()


async def test_an_endless_registration_answer_ends_at_its_limit() -> None:
    """The acceptor reads a bounded answer, and closes the connection of a peer that sends more."""
    taken = 0
    chunk = b"x" * 65536

    async def flood(process: asyncssh.SSHServerProcess[bytes]) -> None:
        nonlocal taken
        while True:
            process.stdout.write(chunk)
            await process.stdout.drain()
            taken += len(chunk)

    async with anyio.create_task_group() as tg:
        acceptor = await _acceptor(tg, _settings(login_timeout=5))
        try:
            builder = await asyncssh.connect_reverse(
                "127.0.0.1",
                acceptor.get_port(),
                server_factory=_Builder,
                server_host_keys=[asyncssh.generate_private_key("ssh-ed25519")],
                process_factory=flood,
                encoding=None,
                config=None,
            )
            with anyio.fail_after(20):
                await builder.wait_closed()
        finally:
            acceptor.close()
            await acceptor.wait_closed()
            tg.cancel_scope.cancel()
    # The window of the channel and the buffers of both ends, not what the peer has.
    assert taken < 16 * 1024 * 1024, f"the acceptor took {taken / 2**20:.0f} MiB"
