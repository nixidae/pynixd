"""The steps that sync a store's new paths and empty ``PynixdUnsynced``: docs/design/unsynced-paths.md.

A registration writes a row for each path whose files may not be on the disk yet. A step reads the newest row, runs
``syncfs`` on the store's file system, and deletes the rows up to that one: each path's files are written before its row,
so the ``syncfs`` covers them, whichever process wrote them. The mode ``background`` lets each new path skip its own sync.
The mode ``path`` has steps too, for the files that another program put in the store.
"""

from __future__ import annotations

import os
import threading
import time
from dataclasses import dataclass
from typing import TYPE_CHECKING, Final, Literal

import anyio
import anyio.to_thread
import structlog

from .database import DatabaseError
from .gc import sync_filesystem_of

if TYPE_CHECKING:
    from pathlib import Path

    from .unsynced_tables import UnsyncedTables

log = structlog.get_logger(__name__)

STEP_SECONDS: Final = 60


@dataclass(frozen=True, slots=True)
class SyncState:
    """How a store syncs its new paths now, for ``pynixd state``."""

    configured: Literal["path", "background"]
    steps: BackgroundSync | None = None


class _ClosedError(Exception):
    """The store closed between the begin of a step and its ``syncfs``: nothing was synced, and nothing is lost."""


class BackgroundSync:
    """The steps of one process.

    A failed ``syncfs`` ends them for the life of the process, and the barrier in the table ends those of each other
    process: Linux marks the pages of a failed write back clean, so the next ``syncfs`` succeeds with the data lost.
    """

    def __init__(self, unsynced: UnsyncedTables, store_dir: Path, *, background: bool) -> None:
        """Open the store directory. It blocks, and comes before the first write of the process.

        Linux tells of a failed write once to each descriptor that is open, and only once to all that open later. The
        collector's ``syncfs`` would take the error of a descriptor that each step opens anew.
        """
        self._unsynced = unsynced
        self._store_dir = store_dir
        self._background = background
        self._fd = os.open(store_dir, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
        self._stepping = anyio.Lock()
        # Of the thread, which a cancelled step leaves behind: its error must still reach the next step.
        self._syncing = threading.Lock()
        self._error: OSError | None = None
        self._closed = False
        self._barrier_due = False
        self.failed = False
        """A ``syncfs`` failed, or the store directory is not mounted: each path syncs on its own until a start checks."""
        self.waiting: int | None = None
        """The rows after the last step; ``None`` before the first."""
        self.finished: float | None = None
        """When the last step that ended had started."""
        self.synced: float | None = None
        """When the last ``syncfs`` that ended had started."""
        self.sync_seconds: float | None = None
        """How long the last ``syncfs`` that ended took."""

    @property
    def covers(self) -> bool:
        """Whether a new path may skip its own sync."""
        return self._background and not self.failed and self._unsynced.usable

    async def step(self, *, always: bool = False) -> bool:
        """Sync the files of each row that is there now, and delete those rows. Whether that went well.

        Nothing raises: the rows stay instead. With *always* it syncs without a row too, for the paths of an older
        pynixd, which writes none.
        """
        async with self._stepping:
            if self._closed:
                # It waited behind the last step.
                return False
            started = time.time()
            try:
                done = await self._step(started, always=always)
                if self._unsynced.usable:
                    self.waiting = await self._unsynced.count()
            except DatabaseError:
                log.warning("background_sync_step_skipped", store_dir=str(self._store_dir), exc_info=True)
                return False
            self.finished = started
            return done

    async def _step(self, started: float, *, always: bool) -> bool:
        if not self._unsynced.usable:
            return not always or await self._sync(started)
        if self.failed:
            if self._barrier_due:
                await self._block()
            return False
        if await self._unsynced.blocked():
            self.failed = True
            log.error("background_sync_blocked", store_dir=str(self._store_dir))
            return False
        newest = await self._unsynced.newest()
        if newest is None and not always:
            return True
        if not await self._sync(started):
            return False
        if newest is not None:
            await self._unsynced.synced(newest)
        log.debug("background_sync_step", newest=newest, seconds=self.sync_seconds)
        return True

    async def _sync(self, started: float) -> bool:
        began = time.monotonic()
        try:
            # A hung `syncfs` keeps its thread; a caller's deadline still ends the step, and the rows stay.
            await anyio.to_thread.run_sync(self._syncfs, abandon_on_cancel=True)
        except OSError:
            log.exception("background_sync_failed", store_dir=str(self._store_dir))
            await self.fail()
            return False
        except _ClosedError:
            return False
        self.synced = started
        self.sync_seconds = time.monotonic() - began
        return True

    async def fail(self) -> None:
        """No more steps here, and the barrier for those of other processes. A step tries again when the write fails."""
        self.failed = True
        self._barrier_due = True
        await self._block()

    async def _block(self) -> None:
        if self._unsynced.usable:
            await self._unsynced.block()
        self._barrier_due = False

    def _syncfs(self) -> None:
        try:
            self._syncfs_alone()
        finally:
            self._close_if_last()

    def _syncfs_alone(self) -> None:
        with self._syncing:
            if self._closed:
                raise _ClosedError
            if self._error is None:
                try:
                    sync_filesystem_of(self._fd, self._store_dir)
                except OSError as error:
                    self._error = error
            if self._error is not None:
                raise OSError(self._error.errno, self._error.strerror, str(self._store_dir))

    def close(self) -> None:
        """No more steps. A ``syncfs`` that still runs closes the directory when it ends: the number would go to another
        file before that."""
        self._closed = True
        self._close_if_last()

    def _close_if_last(self) -> None:
        # Both sides call it with the lock free, so one of them always gets it.
        if self._closed and self._syncing.acquire(blocking=False):
            try:
                fd, self._fd = self._fd, -1
                if fd >= 0:
                    os.close(fd)
            finally:
                self._syncing.release()
