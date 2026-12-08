"""
Local Nix daemon store implementation.
"""

from __future__ import annotations

import os
import sys
from pathlib import Path
from typing import TYPE_CHECKING

import anyio
import structlog

from pynixd_store.store_path import StorePath

from ..config import LocalSocketStoreSpec
from ..connection import Connection
from ..unix_socket import _SUN_PATH_MAX, open_unix_connection
from ..wire import UnixNixReader, UnixNixWriter
from .daemon import DaemonStore
from .local_host import LocalHost
from .managed_daemon import ManagedDaemon

if TYPE_CHECKING:
    from pynixd_store.drv_parser import Derivation


log = structlog.get_logger(__name__)

# `_SUN_PATH_MAX` lives in `..unix_socket`, which owns the length policy:
# the guard below refuses what no connect can reach, and
# `open_unix_connection` reroutes the rest on Linux. `fixtures.py` and the
# length tests import the constant from here, so the name stays.
#
# **Nix binds a longer path and pynixd connects to it through
# `/proc/self/fd`.** Nix forks a helper that `chdir`s into the directory
# and binds the base name (`bindConnectProcHelper` in
# `src/libutil/unix/unix-domain-socket.cc`), so a store under a long path
# gets a working socket. Python has no such helper, and `socket.connect()`
# with the absolute path answers `OSError: AF_UNIX path too long`.
# Measured: a 129 byte path binds through `chdir` and refuses an absolute
# `connect`. Before the reroute, the socket file existed, `ManagedDaemon._probe_socket`
# could not reach it, and pynixd waited the whole budget and then reported
# `(the daemon wrote nothing)` -- which was true of the daemon and said
# nothing about the fault. Issue #44.


def _refuse_a_socket_path_python_cannot_reach(socket_path: Path) -> None:
    """Fail now, with the number, rather than after the start-up budget.

    Checked before the spawn and for the system daemon as well: the limit is
    a property of the path, and both cases connect to one. On Linux a long
    path whose base name fits is reachable through `/proc/self/fd`
    (`open_unix_connection` does that), so only the rest is refused here.
    """
    measured = len(os.fsencode(str(socket_path)))
    if measured <= _SUN_PATH_MAX:
        return
    if sys.platform == "linux" and len(os.fsencode(socket_path.name)) <= _SUN_PATH_MAX:
        return
    raise RuntimeError(
        f"The socket path is {measured} bytes and a Unix socket takes {_SUN_PATH_MAX}: "
        f"{socket_path}. Nix binds such a path with a helper that chdirs, so the socket "
        "may exist and still be unreachable from here. Put the store somewhere shorter.",
    )


class LocalStore(LocalHost, DaemonStore):
    """Connects to a local nix-daemon via Unix socket.

    Manages a private daemon subprocess for isolated store paths. The root
    store instead connects to the host's system daemon: its store database is
    protected and cannot safely be served by an unprivileged private daemon.
    A managed socket is placed at
    ``<store_path>/<socket_path>`` and the daemon is told about it via
    NIX_DAEMON_SOCKET_PATH.

    If the configured socket_path is relative (the default), it is
    resolved relative to store_path. Absolute socket_paths are used as-is.
    """

    def __init__(self, spec: LocalSocketStoreSpec) -> None:
        """Configure local daemon paths, socket management, and monitor."""
        super().__init__(spec)

        socket_path = spec.socket_path or Path("pynixd-nix")
        if socket_path.is_absolute():
            self.socket_path = socket_path
        elif not self.managed:
            self.socket_path = Path("/nix/var/nix/daemon-socket/socket")
        else:
            # A relative path is a name under the `daemon-socket` directory
            # of the state of this store. The old default joined
            # `nix/var/nix/daemon-socket/pynixd-nix` to the store root, which
            # gives the same path for a chroot store and the wrong one for a
            # relocated store.
            self.socket_path = self.layout.socket_path(socket_path.name)

        #: The private daemon pynixd runs for a managed store; the machine's own daemon is never pynixd's.
        self.daemon: ManagedDaemon | None = (
            ManagedDaemon(self, self.socket_path, self._background) if self.managed else None
        )

    async def start(self, sync_paths: bool = True) -> None:
        """Spawn managed daemon and initialize the store."""
        try:
            await super().start(sync_paths=sync_paths)
        except BaseException:
            # **A daemon spawned here has no other owner until `start` ends.**
            # `Server.__aenter__` calls this, so a raise means `__aexit__`
            # never runs and `close()` never reaps what `ensure_daemon` left.
            # Measured in CI: `probe()` raised on a daemon that refused it,
            # 149 fixtures failed at setup, and one leftover `nix` kept pytest
            # from exiting for six hours after it had printed its summary.
            # Issue #47.
            await self._kill_daemon()
            raise

    async def _prepare(self) -> None:
        """What `start` needs before the shared part: here, a daemon to talk to."""
        await self.ensure_daemon()

    @property
    def _features_from_config(self) -> bool:
        """True for the machine's own daemon: a managed one is probed."""
        return not self.managed

    async def ensure_daemon(self) -> None:
        """Ensure a daemon is reachable: the managed one, started once, or the machine's own socket."""
        _refuse_a_socket_path_python_cannot_reach(self.socket_path)
        if self.daemon is None:
            if not await anyio.Path(self.socket_path).exists():
                raise RuntimeError(f"System Nix daemon socket does not exist: {self.socket_path}")
            return
        await self.daemon.start()

    async def create_conn(self) -> Connection:
        """Connect to the (managed or system) Nix daemon via Unix socket."""
        await self.ensure_daemon()
        conn_id = f"{self.store_id}-{self.conn_counter}"
        log.debug(
            "connecting_daemon_socket",
            socket_path=str(self.socket_path),
            conn_id=conn_id,
        )
        link = await open_unix_connection(self.socket_path)
        conn = Connection(
            UnixNixReader(link, identifier=conn_id),
            UnixNixWriter(link, identifier=conn_id),
            conn_id,
            store_path=self.store_path,
            store_id=self.store_id,
        )
        await conn.connect()
        return conn

    async def _read_derivation_without_file(self, drv_store_path: StorePath | str) -> Derivation | None:
        return await DaemonStore.read_derivation(self, drv_store_path)

    async def close(self) -> None:
        """Close stores, stop monitor and terminate managed daemon if any."""
        await super().close()
        if self.monitor:
            self.monitor.stop()
        await self._kill_daemon()

    async def _kill_daemon(self) -> None:
        """Stop the managed daemon (`ManagedDaemon.stop`); the machine's own is never pynixd's to stop."""
        if self.daemon is not None:
            await self.daemon.stop()
