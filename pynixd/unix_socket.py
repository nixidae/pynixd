"""Connect to a Unix socket Python would otherwise be unable to reach.

``sockaddr_un.sun_path`` holds 108 bytes on Linux and 104 on darwin, and an
absolute path over that fails ``connect`` with :exc:`OSError`: ``AF_UNIX path too
long``. Nix binds such a path anyway: ``bindConnectProcHelper``
(``src/libutil/unix/unix-domain-socket.cc``) forks a helper that ``chdir``\\ s
into the directory and binds the base name, so the length of the directory
stops mattering. The socket file then exists at the long path, and only the
client side cannot reach it.

On Linux the connect is rerouted through the directory itself: the
directory is opened once with ``O_PATH``, and the base name is addressed as
``/proc/self/fd/<n>/<basename>``, which is short whatever the directory is.
The descriptor is only needed while ``connect`` resolves the path, so it
closes as soon as the connection is made. Any other platform keeps the
refusal, because there is no ``/proc/self/fd`` to reroute through. A base
name over the limit is refused everywhere: even the helper that Nix binds
with cannot bind that. Issue #44.
"""

from __future__ import annotations

import errno
import os
import socket
import sys
from dataclasses import dataclass
from typing import TYPE_CHECKING

import anyio
import anyio.to_thread
from anyio.abc import SocketAttribute, SocketStream

if TYPE_CHECKING:
    from pathlib import Path

_SUN_PATH_MAX = 103 if sys.platform == "darwin" else 107
"""Bytes of a Unix socket path, without the terminating NUL.

``sockaddr_un.sun_path`` is 108 bytes on Linux and 104 on darwin.
:class:`TestTheLimitIsReal` measures both. Issue #44.
"""


def _refusal(socket_path: Path, measured: int) -> RuntimeError:
    """The error for a path no connect can reach, with both numbers in it."""
    return RuntimeError(
        f"The socket path is {measured} bytes and a Unix socket takes {_SUN_PATH_MAX}: "
        f"{socket_path}. Nix binds such a path with a helper that chdirs, so the socket "
        "may exist and still be unreachable from here. Put the store somewhere shorter.",
    )


class PeerGoneError(ConnectionError):
    """The client closed its end before pynixd took the connection."""


@dataclass(frozen=True, slots=True)
class UnixLink:
    """One Unix connection: the stream that reads it, and the socket the writer and the pool's checks use.

    The stream's own :attr:`raw_socket` cannot send or peek: asyncio and uvloop answer
    a transport's socket with a stand-in. :attr:`sock` is the same descriptor, and
    closing the stream closes it too.
    """

    stream: SocketStream
    sock: socket.socket


async def as_link(stream: SocketStream) -> UnixLink:
    """*stream* rebuilt on a loop transport.

    A transport holds one read registration for the life of the socket. anyio's
    raw Unix stream registers and drops the descriptor on every wait, and a
    request-response round trip then measured 40.7k/s against 50.3k/s on
    uvloop (nixidae/nixidae#1145).
    """
    sock = stream.extra(SocketAttribute.raw_socket).dup()
    try:
        await stream.aclose()
        # darwin forgets the peer of an accepted socket once the peer closes:
        # `getpeername` fails with EINVAL, and anyio's check with it. Linux keeps it.
        try:
            sock.getpeername()
        except OSError as ex:
            if ex.errno in (errno.EINVAL, errno.ENOTCONN):
                raise PeerGoneError from ex
            raise
        return await link_socket(sock)
    except BaseException:
        sock.close()
        raise


def let_go(link: UnixLink) -> None:
    """Close this process's side of *link* with no ``shutdown``: another process holds the connection now."""
    link.stream._transport.abort()  # type: ignore[attr-defined]  # anyio's asyncio SocketStream; `aclose` sends EOF


async def link_socket(sock: socket.socket) -> UnixLink:
    """A connected Unix socket as a link; the link owns it from here."""
    return UnixLink(await SocketStream.from_socket(sock), sock)


async def open_unix_connection(socket_path: Path) -> UnixLink:
    """Connect to *socket_path*, rerouting an over-long one on Linux.

    A path within the limit connects directly. A longer one connects
    through ``/proc/self/fd``, as the module docstring says. A base name over
    the limit, or a long path off Linux, raises :exc:`RuntimeError` with the
    numbers rather than failing later with :exc:`OSError`: ``AF_UNIX path too long``.
    """
    if len(os.fsencode(str(socket_path))) <= _SUN_PATH_MAX:
        return await as_link(await anyio.connect_unix(str(socket_path)))
    if len(os.fsencode(socket_path.name)) > _SUN_PATH_MAX:
        raise _refusal(socket_path, len(os.fsencode(str(socket_path))))
    if sys.platform != "linux":
        raise _refusal(socket_path, len(os.fsencode(str(socket_path))))
    # The open resolves the parent path, as a `stat` does: in a thread.
    fd = await anyio.to_thread.run_sync(lambda: os.open(socket_path.parent, os.O_PATH | os.O_CLOEXEC))
    try:
        return await as_link(await anyio.connect_unix(f"/proc/self/fd/{fd}/{socket_path.name}"))
    finally:
        os.close(fd)
