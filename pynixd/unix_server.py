"""
Unix socket server that speaks the nix-daemon protocol.

Accepts connections on a Unix domain socket and spawns a DaemonProxy
for each client. Used for testing (avoids SSH) and local daemon mode.
"""

from __future__ import annotations

import contextlib
import os
import socket
from typing import TYPE_CHECKING

import anyio
import anyio.to_thread
import structlog
from anyio.abc import SocketListener

from nix_daemon_protocol.constants import WORKER_MAGIC_ACCESS_DENIED

from .config import ScheduleMode
from .hangup import wait_for_socket_hangup
from .proxy import DaemonProxy
from .trust import PeerRefusedError, authorise, peer_of
from .unix_socket import PeerGoneError, UnixLink, as_link, let_go, link_socket
from .wire import UnixNixReader, UnixNixWriter

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable
    from pathlib import Path

    from anyio.abc import SocketStream

    from pynixd_store.temp_roots import TempRoots

    from .context import PynixdContext
    from .handover import SessionState
    from .serde.auth import Role

    type Spawn = Callable[..., None]

log = structlog.get_logger(__name__)

SD_LISTEN_FDS_START = 3


def inherited_listener(socket_path: Path) -> socket.socket | None:
    """The socket systemd passed for *socket_path*, if it passed one.

    ``sd_listen_fds(3)``: descriptors from 3 on, for this pid only. A socket
    unit binds the path before pynixd starts, so a client that connects
    early waits in the backlog. Without it, a user's Nix finds no daemon
    and fails on the store it cannot open (#59).
    """
    if os.environ.get("LISTEN_PID") != str(os.getpid()):
        return None
    count = int(os.environ.get("LISTEN_FDS", "0"))
    for fd in range(SD_LISTEN_FDS_START, SD_LISTEN_FDS_START + count):
        sock = socket.socket(fileno=fd)
        if sock.family == socket.AF_UNIX and sock.getsockname() == str(socket_path):
            return sock
        sock.detach()
    return None


class UnixServer:
    """The listener, and the loop that hands each client to the owner's task group.

    Not :meth:`listener.serve`: its own task group cancels every client when the
    listener closes, and shutdown closes the listener first and answers the
    clients after (:meth:`Instance.close`, issue #64).
    """

    def __init__(self, listener: SocketListener, socket_path: Path, *, owns_path: bool) -> None:
        self.listener = listener
        self.socket_path = socket_path
        self.owns_path = owns_path
        self._accepting = anyio.CancelScope()
        self._accept_ended = anyio.Event()
        self._accept_started = False

    def serve(self, spawn: Spawn, handle: Callable[[SocketStream], Awaitable[None]]) -> None:
        self._accept_started = True
        spawn(self._accept_loop, spawn, handle)

    async def _accept_loop(self, spawn: Spawn, handle: Callable[[SocketStream], Awaitable[None]]) -> None:
        try:
            with self._accepting:
                while True:
                    try:
                        stream = await self.listener.accept()
                    except anyio.BrokenResourceError as ex:
                        # EMFILE and the like: asyncio's server waits a second
                        # and accepts again, and so does this one.
                        log.warning("unix_accept_failed", error=str(ex.__cause__ or ex))
                        await anyio.sleep(1)
                        continue
                    spawn(handle, stream)
        finally:
            self._accept_ended.set()

    async def aclose(self) -> None:
        # The accept ends before the socket closes: anyio's listener leaves a
        # waiting accept registered on the closed descriptor otherwise.
        self._accepting.cancel()
        # A start that fails between the bind and the accept loop closes a
        # listener whose loop never ran, and `_accept_ended` never fires.
        if self._accept_started:
            await self._accept_ended.wait()
        await self.listener.aclose()
        # The path is systemd's when it passed the socket: removing it would
        # break the socket unit for the next start.
        if self.owns_path:
            with contextlib.suppress(FileNotFoundError):
                await anyio.Path(self.socket_path).unlink()


async def bind_unix_server(
    socket_path: Path, handed: list[socket.socket] | None = None, *, inherited_owns_path: bool = False
) -> UnixServer:
    """Bind and listen on *socket_path*, accepting nothing yet: a client waits in the backlog.

    *handed* are the sockets a predecessor passed on a hand-over. One bound at *socket_path* is adopted, and
    the path stays whose it was: *inherited_owns_path* says whether the predecessor bound it or systemd did.
    """
    for sock in handed or []:
        if sock.getsockname() == str(socket_path):
            log.info("unix_server_listening", socket_path=socket_path, handed_over=True)
            return UnixServer(await SocketListener.from_socket(sock), socket_path, owns_path=inherited_owns_path)
        sock.close()
    inherited = inherited_listener(socket_path)
    if inherited is not None:
        server = UnixServer(await SocketListener.from_socket(inherited), socket_path, owns_path=False)
        log.info("unix_server_listening", socket_path=socket_path, inherited=True)
    else:
        # `create_unix_listener` removes a stale socket at the path first.
        listener = await anyio.create_unix_listener(socket_path, mode=0o666)
        server = UnixServer(listener, socket_path, owns_path=True)
        log.info("unix_server_listening", socket_path=socket_path)
    return server


async def start_unix_server(
    ctx: PynixdContext,
    socket_path: Path,
    spawn: Spawn,
    schedule_mode: ScheduleMode | None = None,
) -> UnixServer:
    """Listen on *socket_path*, and run each client session through *spawn*."""
    server = await bind_unix_server(socket_path)
    serve_unix_clients(server, ctx, spawn, schedule_mode)
    return server


GREETING_SECONDS = 2.0
"""How long a user that may not connect has to greet, before pynixd refuses it and closes. Nix's client greets at once."""


def serve_unix_clients(
    server: UnixServer,
    ctx: PynixdContext,
    spawn: Spawn,
    schedule_mode: ScheduleMode | None = None,
) -> None:
    """Accept on *server*, and run each client session through *spawn*. ``ctx.trust`` must be set."""

    async def handle_client(accepted: SocketStream) -> None:
        # An error here must not reach the owner's task group: it would end
        # every other session with it.
        try:
            link = await as_link(accepted)
        except PeerGoneError:
            # A probe that connects and closes, as `pynixd-install` waits on darwin.
            log.debug("unix_client_left_before_accept")
            return
        except Exception:
            log.exception("unix_client_accept_failed")
            await accepted.aclose()
            return
        stream, sock = link.stream, link.sock
        try:
            peer = peer_of(sock)
            # A thread, because NSS may answer from the network.
            role, user = await anyio.to_thread.run_sync(authorise, peer, ctx.trust)
        except PeerRefusedError as ex:
            # NIX-DEVIATION (#27): `src/nix/unix/daemon.cc:342` closes the socket, and the client reads
            # end-of-file. pynixd first sends Determinate Nix's `WORKER_MAGIC_ACCESS_DENIED`: a Determinate
            # client then names `allowed-users`, and an upstream one says "protocol mismatch"
            # (`worker-protocol-connection.cc:170`). Reverse it if a client must read end-of-file.
            log.warning("unix_client_refused", pid=peer.pid, uid=peer.uid, reason=str(ex))
            with contextlib.suppress(anyio.BrokenResourceError, anyio.ClosedResourceError, anyio.EndOfStream):
                # After its greeting: a client that still writes to a closed socket reads no refusal, only "Broken pipe".
                with anyio.move_on_after(GREETING_SECONDS):
                    await stream.receive()
                await stream.send(WORKER_MAGIC_ACCESS_DENIED.to_bytes(8, "little"))
            await stream.aclose()
            return
        except Exception:
            log.exception("unix_client_authorise_failed")
            await stream.aclose()
            return
        log.info("unix_client_connected", pid=peer.pid, user=user, role=role.name)
        await run_unix_session(link, ctx, role, user, peer.pid, schedule_mode or ScheduleMode.auto)

    server.serve(spawn, handle_client)


async def run_unix_session(
    link: UnixLink,
    ctx: PynixdContext,
    role: Role,
    user: str | None,
    pid: int | None,
    schedule_mode: ScheduleMode,
    resumed: SessionState | None = None,
    roots: TempRoots | None = None,
) -> None:
    """Serve one Unix client on *link* to its end; *resumed* and *roots* are a predecessor's session."""
    stream, sock = link.stream, link.sock
    fd = sock.fileno()
    proxy: DaemonProxy | None = None
    try:
        proxy = DaemonProxy(
            UnixNixReader(link, identifier="client"),
            UnixNixWriter(link, identifier="client"),
            ctx=ctx,
            role=role,
            username=user or "<unknown>",
            schedule_mode=schedule_mode,
            transport="unix",
            hangup=lambda: wait_for_socket_hangup(fd),
            pid=pid,
            user=user,
        )
        proxy.resumed = resumed
        if roots is not None:
            proxy.adopt_roots(roots)
        await proxy.run()
    except Exception:
        log.exception("unix_proxy_session_failed")
    finally:
        anyio.notify_closing(sock)
        if proxy is not None and proxy.moved:
            # `aclose` sends `shutdown`, which would end the connection the successor serves now.
            let_go(link)
        else:
            await stream.aclose()


def serve_adopted(
    ctx: PynixdContext, spawn: Spawn, state: SessionState, client: socket.socket, roots: TempRoots | None
) -> None:
    """Serve a client a draining predecessor moved here, from its next op. Its role is the peer's, asked again."""

    async def adopted() -> None:
        try:
            link = await link_socket(client)
        except Exception:
            log.exception("unix_adopted_link_failed")
            client.close()
            if roots is not None:
                await roots.close()
            return
        try:
            peer = peer_of(link.sock)
            role, user = await anyio.to_thread.run_sync(authorise, peer, ctx.trust)
        except Exception as ex:  # noqa: BLE001 -- any refusal ends this one session, as at accept
            log.warning("unix_adopted_client_refused", error=str(ex))
            let_go(link)
            if roots is not None:
                await roots.close()
            return
        log.info("unix_client_adopted", pid=peer.pid, user=user, role=role.name)
        await run_unix_session(link, ctx, role, user, peer.pid, ScheduleMode(state.schedule_mode), state, roots)

    spawn(adopted)
