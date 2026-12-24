# SPDX-License-Identifier: Apache-2.0

"""`_local_peer` fails closed. A connection with no TCP peer address is admitted
as local only when its socket is a Unix-domain socket, never a TCP peer whose
address is unavailable (nixidae/security#72). The unpinned acceptor admits local
peers only (nixidae/security#6), so a fail-open here would let a remote builder
register."""

from __future__ import annotations

import socket
from types import SimpleNamespace
from typing import TYPE_CHECKING, cast

from pynixd.reverse_server import _local_peer

if TYPE_CHECKING:
    import asyncssh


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
