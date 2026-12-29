"""Who holds the write lock of an SQLite database.

SQLite says "database is locked" and never by whom. pynixd records each of its own write transactions here, so a
long one gets a warning with its name, and a writer that waited in vain can name what it waited for. A holder in
another process, such as a Nix command, is read from ``/proc/locks``.
"""

from __future__ import annotations

import os
import sys
import time
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Final

import structlog

if TYPE_CHECKING:
    from collections.abc import Iterator

log = structlog.get_logger(__name__)

__all__ = ["LONG_HOLD_S", "caller", "holding", "report_timeout"]

LONG_HOLD_S: Final = 1.0
"""A transaction that holds the lock for longer gets a warning."""

_WAL_WRITE_LOCK: Final = 120
"""The byte of the ``-shm`` file that a WAL writer locks (``WAL_WRITE_LOCK`` in SQLite's ``wal.c``)."""

_PROC_LOCKS: Final = Path("/proc/locks")


@dataclass(slots=True, eq=False)
class _Hold:
    name: str
    since: float
    committing: float | None = None
    """When the commit began. It can end after the lock is free: a commit that fills the WAL also checkpoints it."""


def caller() -> str:
    """The qualified name of the function that called the caller of this one."""
    return sys._getframe(2).f_code.co_qualname


#: The write transaction pynixd has open on each database. SQLite admits one writer, so one slot is enough.
_HOLDS: dict[Path, _Hold] = {}


@contextmanager
def holding(db_path: Path, name: str) -> Iterator[_Hold]:
    """The block holds the write lock of *db_path*, for the operation *name*."""
    hold = _HOLDS[db_path] = _Hold(name, time.monotonic())
    try:
        yield hold
    finally:
        # The commit has freed the lock, so the next writer may have the slot already.
        if _HOLDS.get(db_path) is hold:
            _HOLDS.pop(db_path, None)
        ended = time.monotonic()
        if ended - hold.since >= LONG_HOLD_S:
            log.warning(
                "db_write_lock_held",
                holder=name,
                held_s=round(ended - hold.since, 2),
                commit_s=None if hold.committing is None else round(ended - hold.committing, 2),
                db_path=str(db_path),
            )


def report_timeout(db_path: Path, name: str, waited: float) -> str:
    """Warn that *name* did not get the write lock of *db_path* in *waited* seconds, and answer who has it."""
    hold = _HOLDS.get(db_path)
    if hold is not None:
        holder, held = hold.name, round(time.monotonic() - hold.since, 2)
    else:
        holder, held = _unrecorded_holder(db_path), None
    log.warning(
        "db_write_lock_timeout",
        writer=name,
        waited_s=round(waited, 2),
        holder=holder,
        held_s=held,
        db_path=str(db_path),
    )
    return holder


def _unrecorded_holder(db_path: Path) -> str:
    pid = _locking_pid(Path(f"{db_path}-shm"))
    if pid is None:
        return "outside pynixd"
    if pid == os.getpid():
        return "pynixd, in a checkpoint or a migration"
    try:
        command = Path(f"/proc/{pid}/comm").read_text().strip()
    except OSError:
        command = "unknown"
    return f"outside pynixd: pid {pid} ({command})"


def _locking_pid(shm: Path) -> int | None:
    """The process that holds the write lock in *shm*, or ``None`` where the kernel does not say.

    Only a ``stat`` of *shm*: to open and close it would drop every POSIX lock this process has on it, SQLite's too.
    """
    try:
        inode = str(shm.stat().st_ino)
        lines = _PROC_LOCKS.read_text().splitlines()
    except OSError:
        return None
    for line in lines:
        # `1: POSIX  ADVISORY  WRITE 4242 00:2c:1498752430 120 120`; a waiter's line has `->` after the number.
        match line.split():
            case [_, "POSIX", _, "WRITE", pid, place, first, last] if place.rsplit(":", 1)[-1] == inode:
                if int(first) <= _WAL_WRITE_LOCK and (last == "EOF" or int(last) >= _WAL_WRITE_LOCK):
                    return int(pid)
            case _:
                pass
    return None
