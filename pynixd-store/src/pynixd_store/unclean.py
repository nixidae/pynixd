"""Whether the store's last run ended cleanly, and which paths a run that did not may have left damaged.

Only a machine that stops (power, watchdog, kernel panic) loses data the kernel had not written; a process that
dies does not. So a run that ended by a crash of pynixd alone costs one check and finds nothing.

While pynixd runs, :data:`MARKER` in the state directory holds the time of its last heartbeat. A clean stop removes it.
A marker found at start says the machine may have stopped with writes in flight: the paths registered after the
last heartbeat, less :data:`WRITEBACK_MARGIN`, are hashed again (nixidae/nixidae#1699).
"""

from __future__ import annotations

import contextlib
import os
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pathlib import Path

MARKER = "pynixd-running"
HEARTBEAT_SECONDS = 60
# Linux writes a dirty page back within about 35 s (`dirty_expire_centisecs` 30 s, then the 5 s writeback interval);
# twice that again covers a slow disk. A path older than this was on the disk before the last heartbeat.
WRITEBACK_MARGIN = 120


def last_heartbeat(state_dir: Path) -> int | None:
    """The last heartbeat of a run that did not stop cleanly, or ``None`` after a clean stop."""
    try:
        text = (state_dir / MARKER).read_text()
    except FileNotFoundError:
        return None
    try:
        return int(text.strip())
    except ValueError:
        # A marker cut short by the crash itself: its run's start is unknown, so the whole store is in question.
        return 0


def beat(state_dir: Path, now: int) -> None:
    """Make the marker say *now*, durably: a crash leaves the old time or the new, never a torn file."""
    # One file per process: during a hand-over two processes beat, and a shared name would let one truncate the
    # file the other renames.
    temporary = state_dir / f".{MARKER}.{os.getpid()}.tmp"
    fd = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_TRUNC | os.O_CLOEXEC, 0o644)
    try:
        os.write(fd, f"{now}\n".encode())
        os.fsync(fd)
    finally:
        os.close(fd)
    os.rename(temporary, state_dir / MARKER)
    _sync_dir(state_dir)


def clear(state_dir: Path) -> None:
    """A clean stop: the next start checks nothing."""
    with contextlib.suppress(FileNotFoundError):
        os.unlink(state_dir / MARKER)
    _sync_dir(state_dir)


def _sync_dir(directory: Path) -> None:
    fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)
