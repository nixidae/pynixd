"""A plain Nix daemon over a test store: the reference pynixd's answers are compared with.

The client talks to the daemon's own socket, with no pynixd between them. A
store pynixd serves plans and substitutes with its own goals whatever store it
serves (`DaemonProxy.execute`), so a pass-through store would compare pynixd
with itself everywhere but the build.

The test starts the daemon, not pynixd: pynixd serves its own stores with no
daemon, and relays only a daemon it did not start (`managed = false`).
"""

from __future__ import annotations

import contextlib
from enum import StrEnum
from typing import TYPE_CHECKING

from nix_daemon_protocol.ids import StoreId
from pynixd import Server
from pynixd.store.local_daemon import LocalStore
from pynixd.store.no_daemon import NoDaemonStore
from pynixd_store.background import Background
from tests._conftest.managed_daemon import ManagedDaemon

if TYPE_CHECKING:
    from collections.abc import AsyncIterator
    from pathlib import Path

    from pynixd.config import LocalSocketStoreSpec

SOCKET_NAME = "reference-nix"
LOCAL = StoreId("local")


@contextlib.asynccontextmanager
async def nix_daemon(spec: LocalSocketStoreSpec, socket: Path | None = None) -> AsyncIterator[Path]:
    """Run a Nix daemon over the store of *spec* on *socket*, or one in the store's state, until the block ends.

    The daemon reads the store's layout, nix.conf and extra arguments from *spec*, as pynixd's builder does.
    The caller names the store: `?root=` for a chroot store, nothing for a `NIX_STORE_DIR` one.
    """
    # A Nix daemon reads SQLite whatever the lane, so the lane's `postgres` goes.
    host = NoDaemonStore(
        spec.model_copy(
            update={"daemon": False, "use_db": True, "pynixd_writes": True, "op_routes": {}, "postgres": None}
        )
    )
    background = Background(f"reference daemon {spec.store_id}")
    daemon = ManagedDaemon(host, socket or host.layout.socket_path(SOCKET_NAME), background)
    async with background.running():
        try:
            await daemon.start()
            yield daemon.socket_path
        finally:
            await daemon.stop()


class Side(StrEnum):
    """Who answers the client in a comparison: pynixd, or the reference Nix daemon."""

    pynixd = "pynixd"
    daemon = "daemon"


@contextlib.asynccontextmanager
async def serve(side: Side, spec: LocalSocketStoreSpec, socket: Path) -> AsyncIterator[None]:
    """The store of *spec* on *socket*: pynixd's store on the `pynixd` side, a plain Nix daemon's on the other."""
    if side is Side.daemon:
        async with nix_daemon(spec, socket):
            yield
        return
    async with Server(stores={LOCAL: spec.to_store(LOCAL)}, unix_path=socket, ssh_port=None, http_port=None):
        yield


@contextlib.asynccontextmanager
async def relayed_daemon(spec: LocalSocketStoreSpec) -> AsyncIterator[LocalSocketStoreSpec]:
    """A Nix daemon over the store of *spec*, and the spec of a store pynixd relays to it: the machine's shape.

    pynixd reads no database of a daemon it did not start, and sends it every operation (`managed = false`).
    """
    async with nix_daemon(spec) as socket:
        yield spec.model_copy(
            update={
                "managed": False,
                "daemon": True,
                "use_db": False,
                "pynixd_writes": None,
                "socket_path": socket,
                "op_routes": {},
                "postgres": None,
            }
        )


@contextlib.asynccontextmanager
async def daemon_client(spec: LocalSocketStoreSpec) -> AsyncIterator[LocalStore]:
    """A worker-protocol client of a plain Nix daemon over the store of *spec*: the reference, asked directly."""
    async with relayed_daemon(spec) as relay, LocalStore(relay) as client:
        yield client
