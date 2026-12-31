"""A channel that closes while it opens is a dropped store, not a crash.

asyncssh reads a channel's reply and its close in one pass over the socket.
The reply wakes the task that opens the channel, the close runs the channel's
cleanup at once, and the task then resumes on a channel with no connection. On
shitbox (2026-12-20) that raised ``AttributeError`` from asyncssh's
``channel.py`` after a session request, and pynixd failed the build as an
internal error instead of retrying it. After an open confirmation the same
race fails ``assert self._conn`` in a forwarding channel, which
:class:`~pynixd.store.ssh.SSHSocketStore` opens. asyncssh raises
:exc:`~asyncssh.ChannelOpenError` there since 2.26.0. nixidae/nixidae#1901.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import asyncssh
import pytest
from asyncssh.channel import SSHChannel, SSHClientChannel
from asyncssh.constants import MSG_CHANNEL_SUCCESS
from asyncssh.packet import SSHPacket

from nix_daemon_protocol.ids import StoreId
from pynixd.config import SSHSubprocessStoreSpec
from pynixd.store.ssh import SSHSubprocessStore

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Awaitable, Callable


class _Open(asyncssh.SSHServer):
    def begin_auth(self, username: str) -> bool:
        del username
        return False

    def unix_connection_requested(self, dest_path: str) -> asyncssh.SSHUNIXSession[bytes]:
        del dest_path
        return asyncssh.SSHUNIXSession()


async def _answer(process: asyncssh.SSHServerProcess[bytes]) -> None:
    process.stdout.write(b"answered\n")
    process.exit(0)


@pytest.fixture
async def store() -> AsyncIterator[SSHSubprocessStore]:
    server = await asyncssh.create_server(
        _Open,
        "127.0.0.1",
        0,
        server_host_keys=[asyncssh.generate_private_key("ssh-ed25519")],
        process_factory=_answer,
        encoding=None,
    )
    port = server.sockets[0].getsockname()[1]
    store = SSHSubprocessStore(
        SSHSubprocessStoreSpec(
            store_id=StoreId("builder"),
            host="127.0.0.1",
            port=port,
            monitor=False,
            known_hosts="accept-any",
        )
    )
    try:
        yield store
    finally:
        await store.close_ssh()
        server.close()
        await server.wait_closed()


def _close_after_the_reply(monkeypatch: pytest.MonkeyPatch) -> None:
    """The next request reply closes its channel's connection before the opening task resumes.

    The same hook as the tests in Lillecarl/asyncssh#1: the reply handler, then the close the connection sends each
    channel.
    """
    handlers = SSHClientChannel._packet_handlers
    real = handlers[MSG_CHANNEL_SUCCESS]
    left = [1]

    def reply(self: SSHClientChannel[bytes], pkttype: int, pktid: int, packet: SSHPacket) -> None:
        real(self, pkttype, pktid, packet)
        if left[0] > 0:
            left[0] -= 1
            self.process_connection_close(None)

    monkeypatch.setattr(SSHClientChannel, "_packet_handlers", {**handlers, MSG_CHANNEL_SUCCESS: reply})


def _close_after_the_open(monkeypatch: pytest.MonkeyPatch) -> None:
    """The next open confirmation closes its channel's connection before the opening task resumes."""
    real = SSHChannel.process_open_confirmation
    left = [1]

    def confirm(
        self: SSHChannel[bytes], send_chan: int, send_window: int, send_pktsize: int, packet: SSHPacket
    ) -> None:
        real(self, send_chan, send_window, send_pktsize, packet)
        if left[0] > 0:
            left[0] -= 1
            self.process_connection_close(None)

    monkeypatch.setattr(SSHChannel, "process_open_confirmation", confirm)


async def _run(conn: asyncssh.SSHClientConnection) -> bytes:
    process: asyncssh.SSHClientProcess[bytes] = await conn.create_process("answer", encoding=None)
    return await process.stdout.read()


async def _tunnel(conn: asyncssh.SSHClientConnection) -> bytes:
    _reader, writer = await conn.open_unix_connection("/socket", encoding=None)
    writer.close()
    return b"answered\n"


_CASES = [
    pytest.param(_close_after_the_reply, _run, id="session-reply"),
    pytest.param(_close_after_the_open, _run, id="session-open"),
    pytest.param(_close_after_the_open, _tunnel, id="unix-forward-open"),
]


@pytest.mark.parametrize(("close", "open_on"), _CASES)
async def test_a_reused_connection_is_replaced_and_the_channel_opens(
    store: SSHSubprocessStore,
    monkeypatch: pytest.MonkeyPatch,
    close: Callable[[pytest.MonkeyPatch], None],
    open_on: Callable[[asyncssh.SSHClientConnection], Awaitable[bytes]],
) -> None:
    first = await store.ensure_ssh()
    close(monkeypatch)

    assert await store.open_channel(open_on) == b"answered\n"

    assert store.conn is not None
    assert store.conn is not first


@pytest.mark.parametrize(("close", "open_on"), _CASES)
async def test_a_fresh_connection_raises_an_ssh_error(
    store: SSHSubprocessStore,
    monkeypatch: pytest.MonkeyPatch,
    close: Callable[[pytest.MonkeyPatch], None],
    open_on: Callable[[asyncssh.SSHClientConnection], Awaitable[bytes]],
) -> None:
    """An ``asyncssh`` error is one the build path retries; an ``AttributeError`` or ``AssertionError`` fails it."""
    close(monkeypatch)

    with pytest.raises(asyncssh.ChannelOpenError, match="SSH connection closed"):
        await store.open_channel(open_on)
