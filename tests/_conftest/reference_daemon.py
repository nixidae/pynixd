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
from typing import TYPE_CHECKING

from pynixd.store.managed_daemon import ManagedDaemon
from pynixd.store.no_daemon import NoDaemonStore
from pynixd_store.background import Background

if TYPE_CHECKING:
    from collections.abc import AsyncIterator
    from pathlib import Path

    from pynixd.config import LocalSocketStoreSpec

SOCKET_NAME = "reference-nix"


@contextlib.asynccontextmanager
async def nix_daemon(spec: LocalSocketStoreSpec, socket: Path | None = None) -> AsyncIterator[Path]:
    """Run a Nix daemon over the store of *spec* on *socket*, or one in the store's state, until the block ends.

    The daemon reads the store's layout, nix.conf and extra arguments from *spec*, as pynixd's builder does.
    The caller names the store: `?root=` for a chroot store, nothing for a `NIX_STORE_DIR` one.
    """
    host = NoDaemonStore(
        spec.model_copy(update={"daemon": False, "use_db": True, "pynixd_writes": True, "op_routes": {}})
    )
    background = Background(f"reference daemon {spec.store_id}")
    daemon = ManagedDaemon(host, socket or host.layout.socket_path(SOCKET_NAME), background)
    async with background.running():
        try:
            await daemon.start()
            yield daemon.socket_path
        finally:
            await daemon.stop()
