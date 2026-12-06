"""A cancelled `create_connection(sock=...)` leaves its socket detached (nixidae/nixidae#1858).

uvloop 0.22.1 lets libuv close the fd and leaves the number in the Python socket. aiohttp leaves that
socket to the garbage collector, and its finalizer closes whatever holds the number then: the collector's
gc.lock in the functional suite. `nix/uvloop-detach-on-cancel.patch` carries uvloop's fix.
"""

from __future__ import annotations

import asyncio
import socket

import anyio
import uvloop


async def test_a_cancelled_connect_detaches_its_socket() -> None:
    loop = asyncio.get_running_loop()
    assert isinstance(loop, uvloop.Loop)
    with socket.create_server(("127.0.0.1", 0)) as listener:
        sock = socket.create_connection(listener.getsockname())
        with anyio.CancelScope() as scope:
            scope.cancel()
            # The cancel lands at the first suspension, `await waiter`, after libuv took the fd.
            await loop.create_connection(asyncio.Protocol, sock=sock)
        # Unpatched, the socket still holds the closed fd, and `close` would raise EBADF.
        assert sock.fileno() == -1
