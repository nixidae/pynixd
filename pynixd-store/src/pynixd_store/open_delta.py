"""A delta held open between its query and its files: the path's tree with its ``.links`` hits linked
(``docs/design/delta-transfer.md``).

The tree lives in a locked temporary directory of the store, which the collector skips, and its hard links pin each
hit. It takes no path lock and writes no row: a peer that never sends the files blocks no other add of the path. The
add that takes it (:class:`~pynixd_store.payload.Delta`) moves the tree into its own stage, under the path's lock.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING

import anyio
import anyio.to_thread

from .add import TempDir
from .manifest import link_hits

if TYPE_CHECKING:
    from pathlib import Path

    from nix_daemon_protocol.valid_path_info import ValidPathInfo

    from .manifest import Manifest, Pending


@dataclass(slots=True)
class OpenDelta:
    """*info*'s tree in *temp*, with the files *pending* still lacks. :meth:`close` removes what is left."""

    info: ValidPathInfo
    temp: TempDir
    pending: Pending
    _closed: bool = field(default=False, init=False)

    @property
    def tree(self) -> Path:
        return self.temp.path / "x"

    async def close(self) -> None:
        """Remove the temporary directory, and with it each pin the add did not take. Once; shielded."""
        if self._closed:
            return
        self._closed = True
        with anyio.CancelScope(shield=True):
            await anyio.to_thread.run_sync(self.temp.remove)


async def open_delta(real_store_dir: Path, links_dir: Path | None, info: ValidPathInfo, found: Manifest) -> OpenDelta:
    """*found*'s tree in a new temporary directory of *real_store_dir*, each file *links_dir* holds linked."""
    temp = await anyio.to_thread.run_sync(TempDir.create, real_store_dir)
    try:
        pending = await anyio.to_thread.run_sync(link_hits, temp.path / "x", found, links_dir)
    except BaseException:
        with anyio.CancelScope(shield=True):
            await anyio.to_thread.run_sync(temp.remove)
        raise
    return OpenDelta(info, temp, pending)
