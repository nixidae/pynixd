"""The ``background`` sync of a store's new paths: register at once, ``syncfs`` in steps (nixidae/nixidae#1080).

docs/design/background-sync.md. A step reads the largest ``ValidPaths.id``, runs ``syncfs`` on the store's file
system, and then calls every row up to that id durable: one ``syncfs`` covers the writes of every process on the file
system, and each path's files are written before the statement that gives its row an id. Until the first step has
ended, each path still syncs on its own, so no row of an earlier run is taken as covered.

The start check by id, and a mark that outlives the process, come next. Until then the start after a crash checks by
time: the heartbeat says when the last step that ended began, which misses a copied path with an old
``registrationTime``.
"""

from __future__ import annotations

import time
from dataclasses import dataclass
from typing import TYPE_CHECKING, Literal

import anyio.to_thread
import structlog

from .gc import sync_filesystem

if TYPE_CHECKING:
    from pathlib import Path

    from .nix_tables import NixTables

log = structlog.get_logger(__name__)


@dataclass(frozen=True, slots=True)
class SyncState:
    """How a store syncs its new paths now, for ``pynixd state``."""

    configured: Literal["path", "background"]
    failed: bool = False
    """A ``syncfs`` failed: each path syncs on its own until the next start checks the store."""
    steps: BackgroundSync | None = None


class BackgroundSync:
    """The steps of one process, and how far they reached."""

    def __init__(self, nix: NixTables, store_dir: Path) -> None:
        self._nix = nix
        self._store_dir = store_dir
        self.mark: int | None = None
        """The largest id a step covered; ``None`` before the first step ended."""
        self.finished: float | None = None
        """When the last step that ended had started, before it read the largest id."""
        self.synced: float | None = None
        """When the last ``syncfs`` that ended had started."""
        self.sync_seconds: float | None = None
        """How long the last ``syncfs`` that ended took."""

    @property
    def covers(self) -> bool:
        """Whether a new path may skip its own sync: a step has ended, so the next ones take it."""
        return self.mark is not None

    async def step(self) -> None:
        """Read the largest id, ``syncfs``, and move the mark there. A failure raises and leaves the mark as it was."""
        started = time.time()
        newest = await self._nix.newest_valid_path_id()
        if self.mark is not None and newest <= self.mark:
            self.finished = started
            return
        began = time.monotonic()
        # A hung `syncfs` keeps its thread; a caller's deadline still ends the step, and the mark stays.
        await anyio.to_thread.run_sync(sync_filesystem, self._store_dir, abandon_on_cancel=True)
        self.synced = started
        self.sync_seconds = time.monotonic() - began
        self.mark = newest if self.mark is None else max(self.mark, newest)
        self.finished = started
        log.debug("background_sync_step", mark=self.mark, seconds=round(self.sync_seconds, 3))

    async def flush(self) -> None:
        """``syncfs`` with no read of the database, for a stop: the server closes the store's database first.

        The mark does not move: nothing read the largest id before this ``syncfs``.
        """
        started = time.time()
        began = time.monotonic()
        await anyio.to_thread.run_sync(sync_filesystem, self._store_dir, abandon_on_cancel=True)
        self.synced = started
        self.sync_seconds = time.monotonic() - began
        self.finished = started
