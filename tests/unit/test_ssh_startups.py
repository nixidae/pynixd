"""The SSH listener holds a bounded number of connections that have not authenticated.

asyncssh gives every connection `login_timeout` to authenticate and accepts as many as arrive, so a
peer that opens sockets and never speaks held one each for two minutes. OpenSSH's `MaxStartups`
closes a new connection while too many wait.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import anyio
import asyncssh
import pytest

from nix_daemon_protocol.ids import StoreId
from pynixd.config import PynixdSettings
from pynixd.context import PynixdContext
from pynixd.ssh_server import start_ssh_server
from tests._conftest.ssh_keys import make_ssh_test_keys
from tests.functional.mock_store import MockStore

if TYPE_CHECKING:
    from pathlib import Path


async def _connect(port: int, key: Path) -> asyncssh.SSHClientConnection:
    return await asyncssh.connect(
        "127.0.0.1", port, username="u", client_keys=[key], known_hosts=None, agent_path=None, login_timeout=10
    )


async def _banner(stream: anyio.abc.SocketStream) -> bytes:
    """What the server sends first: its version line."""
    with anyio.fail_after(10):
        return await stream.receive()


async def _closes(stream: anyio.abc.SocketStream) -> bool:
    """Whether the server closes *stream*. asyncssh sends its version and key exchange as the
    connection opens, before the server can refuse it, so this reads past them."""
    with anyio.move_on_after(10):
        try:
            while True:
                await stream.receive()
        except (anyio.EndOfStream, anyio.BrokenResourceError):
            return True
    return False


async def test_a_connection_past_the_limit_is_closed(tmp_path: Path) -> None:
    keys = make_ssh_test_keys(tmp_path)
    ctx = PynixdContext(
        settings=PynixdSettings(),
        _stores={StoreId("local"): MockStore("local", feature_matrix={"x86_64-linux": set()})},
    )
    server = await start_ssh_server(ctx, port=0, user_keys=[keys.user_keys], max_startups=2)
    port = server.get_port()
    try:
        # An authenticated connection does not count.
        async with await _connect(port, keys.user):
            silent = [await anyio.connect_tcp("127.0.0.1", port) for _ in range(2)]
            for stream in silent:
                assert (await _banner(stream)).startswith(b"SSH-2.0-")
            third = await anyio.connect_tcp("127.0.0.1", port)
            assert await _closes(third)
            with pytest.raises((asyncssh.Error, OSError)):
                await _connect(port, keys.user)
            for stream in silent:
                await stream.aclose()
            await anyio.sleep(0.2)
            # Their places are free again.
            async with await _connect(port, keys.user):
                pass
    finally:
        server.close()
        await server.wait_closed()


async def test_many_logins_may_wait_at_once(tmp_path: Path) -> None:
    """asyncssh's own `max_startups` refuses at random from the tenth on, and all from the hundredth on."""
    keys = make_ssh_test_keys(tmp_path)
    ctx = PynixdContext(settings=PynixdSettings(), _stores={StoreId("local"): MockStore("local")})
    server = await start_ssh_server(ctx, port=0, user_keys=[keys.user_keys], max_startups=60)
    try:
        silent = [await anyio.connect_tcp("127.0.0.1", server.get_port()) for _ in range(50)]
        for stream in silent:
            assert (await _banner(stream)).startswith(b"SSH-2.0-")
        for stream in silent:
            await stream.aclose()
    finally:
        server.close()
        await server.wait_closed()


async def test_one_connection_may_hold_more_than_ten_sessions(tmp_path: Path) -> None:
    keys = make_ssh_test_keys(tmp_path)
    ctx = PynixdContext(settings=PynixdSettings(), _stores={StoreId("local"): MockStore("local")})
    server = await start_ssh_server(ctx, port=0, user_keys=[keys.user_keys])
    try:
        async with await _connect(server.get_port(), keys.user) as conn:
            held = [await conn.create_process("nix-daemon --stdio", encoding=None) for _ in range(24)]
            assert len(held) == 24
    finally:
        server.close()
        await server.wait_closed()


@pytest.mark.parametrize(("wrong", "admitted"), [(19, True), (20, False)])
async def test_a_connection_tries_a_bounded_number_of_keys(tmp_path: Path, *, wrong: int, admitted: bool) -> None:
    """OpenSSH's `MaxAuthTries`. Each try reads the key files. nixidae/security#98."""
    keys = make_ssh_test_keys(tmp_path)
    ctx = PynixdContext(
        settings=PynixdSettings(),
        _stores={StoreId("local"): MockStore("local", feature_matrix={"x86_64-linux": set()})},
    )
    others = [asyncssh.generate_private_key("ssh-ed25519") for _ in range(wrong)]
    server = await start_ssh_server(ctx, port=0, user_keys=[keys.user_keys])
    try:
        connecting = asyncssh.connect(
            "127.0.0.1",
            server.get_port(),
            username="u",
            client_keys=[*others, asyncssh.read_private_key(keys.user)],
            known_hosts=None,
            agent_path=None,
            login_timeout=10,
        )
        if admitted:
            async with await connecting:
                pass
        else:
            with pytest.raises(asyncssh.DisconnectError, match="Too many authentication failures"):
                await connecting
    finally:
        server.close()
        await server.wait_closed()
