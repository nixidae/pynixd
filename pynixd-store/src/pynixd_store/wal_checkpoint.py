"""Copy a full WAL into its SQLite database, so that no client's COMMIT does it.

SQLite's automatic checkpoint runs inside the COMMIT that takes the WAL over its limit. That writer and its client waited
1.2 s for it on dynhetz, and up to 20 s on a busy disk. :class:`WalCheckpointer` does the same work on a connection that
nobody waits for (nixidae/nixidae#2364).

A copy alone does not end the growth: SQLite writes at the start of the file again only when every page is copied and no
reader uses the WAL. Beside steady writers that moment never comes by itself, so the last step, ``RESTART``, makes it: it
keeps writers out, copies the few pages that are left, and waits a moment for the readers.
"""

from __future__ import annotations

import contextlib
import os
import sqlite3
import threading
import time
from enum import Enum, auto
from typing import TYPE_CHECKING, Final, NamedTuple

import aiosqlite
import anyio
import anyio.to_thread
import structlog

from .database import DatabaseError

if TYPE_CHECKING:
    from pathlib import Path

    from .db_slots import DatabaseSlots

log = structlog.get_logger(__name__)

__all__ = ["FALLBACK_PAGES", "NOOP_SINCE", "WalCheckpointer", "WalState"]

NOOP_SINCE: Final = (3, 51, 3)
"""``wal_checkpoint(NOOP)`` came with 3.51.0. An older SQLite takes the unknown word for PASSIVE, and copies at each look.
3.51.3 repairs a race that can corrupt a database: a checkpoint that begins just after a complete one, while a writer
starts the WAL again. Several copies in a row come near to it."""

FALLBACK_PAGES: Final = 400_000
"""A writer's own limit while the checkpointer works, for one that falls behind."""

POLL_S: Final = 5.0
"""SQLite does not say when the WAL is full. dynhetz fills 2 MB of the 160 in a second."""
_BLOCKED_PAUSE_S: Final = 15.0
"""After a reader that did not end: each new try keeps writers out for :data:`_LOCK_MS`."""
_ROUNDS: Final = 3
"""Copies before the last step. Writers add pages while one runs, each time fewer."""
_LAST_PAGES: Final = 1_000
"""What the last step may still copy with the write lock held. More is left only beside a reader of an old state."""
_LOCK_MS: Final = 100
"""How long the last step waits for a writer, and then for a reader."""
_QUEUE_S: Final = 5.0
"""How long the last step waits for its turn among the writers of this process."""
_REPORT_EVERY_S: Final = 600.0
_REPORTED_SIZE: Final = 3
"""A WAL of this many times its limit gets a warning."""


class WalState(Enum):
    """What one look at the WAL found, or left behind."""

    ABSENT = auto()
    """The database has another journal mode. That is Nix's choice (``use-sqlite-wal``)."""
    NOT_FULL = auto()
    STARTED_AGAIN = auto()
    """The next writer begins at the start of the file."""
    BLOCKED = auto()
    """A reader or a writer stayed for longer than :data:`_LOCK_MS`."""
    TAKEN = auto()
    """Another connection makes a checkpoint now."""


class _Answer(NamedTuple):
    busy: bool
    pages: int
    """What the WAL holds; -1 without one, and when another checkpoint runs."""
    copied: int


async def _checkpoint(conn: aiosqlite.Connection, mode: str) -> _Answer:
    async with conn.execute(f"PRAGMA wal_checkpoint({mode})") as cursor:
        row = await cursor.fetchone()
    return _Answer(True, -1, -1) if row is None else _Answer(bool(row[0]), int(row[1]), int(row[2]))


_SYNCED_FILES: Final[dict[tuple[int, int], int]] = {}
"""The descriptor of each database file that :func:`_sync` opened, by device and inode. **Never close one**: that drops every
POSIX lock of this process on the file. Another process then takes itself for the last connection, and deletes the WAL.
So a database that is deleted keeps its disk space until this process ends."""
_SYNCED_FILES_LOCK: Final = threading.Lock()


def _sync(db_path: Path) -> None:
    """Bring what the copies wrote to the disk.

    SQLite does it itself only after a copy during which nobody wrote. Beside steady writers that is the last step alone:
    it synced 160 MB with the write lock held, 0.35 to 0.47 s on a quiet disk.
    """
    with _SYNCED_FILES_LOCK:
        found = db_path.stat()
        file = _SYNCED_FILES.get((found.st_dev, found.st_ino))
        if file is None:
            file = os.open(db_path, os.O_RDONLY | os.O_CLOEXEC)
            opened = os.fstat(file)
            _SYNCED_FILES[opened.st_dev, opened.st_ino] = file
    os.fsync(file)


FORGET_INTERRUPT: Final = "SELECT 1"
"""What a connection runs between ``interrupt`` and ``close``. The last close of a database copies the WAL and removes it, but
not while the connection still counts as interrupted. Only a new statement ends that, and only when no cursor of an older
one is open. A WAL that stays hides the last paths from a store opened as ``immutable``, which reads none."""


class WalCheckpointer:
    """Looks at the WAL of *db_path* every :data:`POLL_S`, and copies it when it holds *full_pages*."""

    def __init__(self, db_path: Path, *, full_pages: int, synchronous: str | None, writers: DatabaseSlots) -> None:
        self.db_path = db_path
        self._writers = writers
        self.full_pages = full_pages
        self.synchronous = synchronous
        self.works = False
        """Whether the last look went well, so that writers may leave the WAL to this object."""
        self._next_report = 0.0
        self._next_failure = 0.0

    async def run(self) -> None:
        """Look for ever. A failure is logged, and the next look has a new connection."""
        try:
            while True:
                try:
                    await self._look_while_open()
                except (sqlite3.Error, OSError) as error:
                    self.works = False
                    self._say_that_it_failed(error)
                await anyio.sleep(POLL_S)
        finally:
            self.works = False

    async def _look_while_open(self) -> None:
        conn = await aiosqlite.connect(f"file:{self.db_path}?mode=rw", uri=True, isolation_level=None)
        try:
            await conn.execute(f"PRAGMA busy_timeout = {_LOCK_MS}")
            if self.synchronous is not None:
                await conn.execute(f"PRAGMA synchronous = {self.synchronous}")
            while True:
                pause = POLL_S
                try:
                    state = await self.look(conn)
                except OSError as error:
                    # The connection stays. Linux tells a failed write once to each descriptor that is open at the time, and
                    # SQLite must hear of it before it lets a writer start the WAL again.
                    self.works = False
                    self._say_that_it_failed(error)
                else:
                    self.works = state is not WalState.ABSENT
                    if state is WalState.BLOCKED:
                        pause = _BLOCKED_PAUSE_S
                await anyio.sleep(pause)
        finally:
            with anyio.CancelScope(shield=True):
                await conn.interrupt()
                with contextlib.suppress(sqlite3.Error):
                    # The thread holds the cursor of a cut call until the next call answers. There is nothing to roll back.
                    await conn.rollback()
                    await conn.execute(FORGET_INTERRUPT)
                await conn.close()

    async def look(self, conn: aiosqlite.Connection) -> WalState:
        """Copy the WAL when it is full, and make the next writer start it again."""
        # A read, because a connection learns only so that another one changed the journal mode.
        async with conn.execute("SELECT 1 FROM sqlite_master LIMIT 1") as cursor:
            await cursor.fetchone()
        found = await _checkpoint(conn, "NOOP")
        if found.pages < 0:
            return WalState.ABSENT
        if found.pages < self.full_pages:
            return WalState.NOT_FULL
        for _ in range(_ROUNDS):
            found = await _checkpoint(conn, "PASSIVE")
            if found.pages < 0:
                return WalState.TAKEN
            if self.synchronous != "OFF":
                # Left alone by a cancelled caller: the sync of a busy disk can take seconds, and does no harm.
                await anyio.to_thread.run_sync(_sync, self.db_path, abandon_on_cancel=True)
        # Not NOOP: it also counts what writers added during the last sync, so a slow disk looked like an old reader.
        found = await _checkpoint(conn, "PASSIVE")
        if found.pages - found.copied <= _LAST_PAGES and not await self._restart_is_busy(conn):
            return WalState.STARTED_AGAIN
        self._say_that_it_grows(found)
        return WalState.BLOCKED

    async def _restart_is_busy(self, conn: aiosqlite.Connection) -> bool:
        try:
            # As one of pynixd's writers: they wait for it in their queue, and it does not lose the lock to them.
            writer = await self._writers.acquire(time.monotonic() + _QUEUE_S)
        except DatabaseError:
            return True
        try:
            return (await _checkpoint(conn, "RESTART")).busy
        finally:
            self._writers.release(writer)

    def _say_that_it_grows(self, found: _Answer) -> None:
        now = time.monotonic()
        if found.pages < _REPORTED_SIZE * self.full_pages or now < self._next_report:
            return
        self._next_report = now + _REPORT_EVERY_S
        log.warning(
            "db_wal_grows",
            db_path=str(self.db_path),
            pages=found.pages,
            copied=found.copied,
            detail="a reader or a writer of the store database does not end, so SQLite cannot start its log again",
        )

    def _say_that_it_failed(self, error: sqlite3.Error | OSError) -> None:
        # Without a WAL any writer keeps a reader out, and the next look tries again.
        locked = getattr(error, "sqlite_errorcode", 0) & 0xFF == sqlite3.SQLITE_BUSY
        now = time.monotonic()
        if locked or now < self._next_failure:
            log.debug("db_checkpoint_loop_failed", db_path=str(self.db_path), exc_info=error)
            return
        self._next_failure = now + _REPORT_EVERY_S
        log.warning("db_checkpoint_loop_failed", db_path=str(self.db_path), exc_info=error)
