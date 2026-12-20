"""A relay: the client of a Nix daemon that pynixd does not run, over its Unix socket."""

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
# `connect`. Before the reroute, the socket file existed, a daemon's start-up probe
# could not reach it, and pynixd waited the whole budget and then reported
# `(the daemon wrote nothing)` -- which was true of the daemon and said
# nothing about the fault. Issue #44.


def _refuse_a_socket_path_python_cannot_reach(socket_path: Path) -> None:
    """Fail now, with the number, rather than after the start-up budget.

    The limit is a property of the path. On Linux a long
    path whose base name fits is reachable through ``/proc/self/fd``
    (:func:`open_unix_connection` does that), so only the rest is refused here.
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
    """Connects to a Nix daemon that pynixd does not run, via its Unix socket.

    An absolute :attr:`socket_path` names the daemon's socket. A relative one names
    the machine's daemon, which the spec allows only for the store at ``/``.
    """

    def __init__(self, spec: LocalSocketStoreSpec) -> None:
        """Configure local daemon paths, socket management, and monitor."""
        super().__init__(spec)

        socket_path = spec.socket_path or Path("pynixd-nix")
        self.socket_path = socket_path if socket_path.is_absolute() else Path("/nix/var/nix/daemon-socket/socket")

    async def _prepare(self) -> None:
        """What :meth:`start` needs before the shared part: a daemon to talk to."""
        await self.ensure_daemon()

    @property
    def _features_from_config(self) -> bool:
        """True: the daemon builds what its nix.conf says, and pynixd probes no daemon it does not run."""
        return True

    async def ensure_daemon(self) -> None:
        """Refuse a daemon socket that is not there, or that no connect can reach."""
        _refuse_a_socket_path_python_cannot_reach(self.socket_path)
        if not await anyio.Path(self.socket_path).exists():
            raise RuntimeError(f"Nix daemon socket does not exist: {self.socket_path}")

    async def create_conn(self) -> Connection:
        """Connect to the Nix daemon via its Unix socket."""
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
        """Close the connections and stop the monitor. The daemon is not pynixd's to stop."""
        await super().close()
        if self.monitor:
            self.monitor.stop()
