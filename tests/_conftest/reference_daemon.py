"""A plain Nix daemon over a test store: the reference pynixd's answers are compared with.

The client talks to the daemon's own socket, with no pynixd between them. A
store pynixd serves plans and substitutes with its own goals whatever store it
serves (`DaemonProxy.execute`), so a pass-through store would compare pynixd
with itself everywhere but the build.
"""

from __future__ import annotations

import contextlib
from pathlib import Path
from typing import TYPE_CHECKING

from pynixd.store.local_daemon import LocalStore

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

    from pynixd.config import LocalSocketStoreSpec


@contextlib.asynccontextmanager
async def nix_daemon(spec: LocalSocketStoreSpec) -> AsyncIterator[Path]:
    """Run a Nix daemon over the store of *spec* until the block ends; its socket.

    The caller names the store: `?root=` for a chroot store, nothing for a `NIX_STORE_DIR` one.
    """
    async with LocalStore(spec.model_copy(update={"daemon": True, "use_db": False, "op_routes": {}})) as store:
        yield Path(store.socket_path)
