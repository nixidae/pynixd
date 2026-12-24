# SPDX-License-Identifier: Apache-2.0

"""`_local_peer` fails closed. A connection with no TCP peer address is admitted
as local only when its socket is a Unix-domain socket, never a TCP peer whose
address is unavailable (nixidae/security#72). The unpinned acceptor admits local
peers only (nixidae/security#6), so a fail-open here would let a remote builder
register."""

from __future__ import annotations

import socket
from types import SimpleNamespace
from typing import cast

import anyio
import asyncssh

from pynixd.reverse_server import _local_peer


class _FakeConn:
    """A connection that answers ``get_extra_info`` from a dict, nothing more."""

    def __init__(self, **extra: object) -> None:
        self._extra: dict[str, object] = extra

    def get_extra_info(self, name: str, default: object = None) -> object:
        return self._extra.get(name, default)


def _conn(**extra: object) -> asyncssh.SSHClientConnection:
    return cast("asyncssh.SSHClientConnection", _FakeConn(**extra))


def test_a_peer_without_an_address_is_local_only_over_a_unix_socket() -> None:
    tcp = _conn(peername=None, socket=SimpleNamespace(family=socket.AF_INET))
    assert _local_peer(tcp) is False
    unix = _conn(peername=None, socket=SimpleNamespace(family=socket.AF_UNIX))
    assert _local_peer(unix) is True


def test_a_loopback_tcp_peer_is_local_and_a_routable_one_is_not() -> None:
    assert _local_peer(_conn(peername=("127.0.0.1", 5000))) is True
    assert _local_peer(_conn(peername=("::1", 5000, 0, 0))) is True
    assert _local_peer(_conn(peername=("10.0.0.5", 5000))) is False


class _NoAuth(asyncssh.SSHServer):
    def begin_auth(self, username: str) -> bool:
        return False


async def test_a_real_connection_over_a_unix_socket_is_local() -> None:
    """What asyncssh and the event loop say of a Unix socket, not what this file's fake says."""
    key = asyncssh.generate_private_key("ssh-ed25519")
    ours, theirs = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)

    async def serve() -> None:
        async with asyncssh.run_server(theirs, server_factory=_NoAuth, server_host_keys=[key]) as served:
            await served.wait_closed()

    async with anyio.create_task_group() as group:
        group.start_soon(serve)
        async with asyncssh.connect(
            "acceptor", sock=ours, known_hosts=None, username="builder", client_keys=None, config=None
        ) as conn:
            assert _local_peer(conn) is True
