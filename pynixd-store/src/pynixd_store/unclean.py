"""Whether the store's last run ended cleanly, and which paths a run that did not may have left damaged.

Only a machine that stops (power, watchdog, kernel panic) loses data the kernel had not written; a process that
dies does not. So a run that ended by a crash of pynixd alone costs one check and finds nothing.

Each pynixd on the store keeps a :class:`Marker` with the time of its last heartbeat, and a clean stop removes it.
A marker found at start that no process holds says the machine may have stopped with writes in flight: the paths
registered after the last heartbeat, less :data:`WRITEBACK_MARGIN`, are hashed again (nixidae/nixidae#1699).

Several pynixd may write one store (nixidae/nixidae#2310). A lock says whether a marker's process lives, not its pid:
the kernel frees a lock when the process ends, and a pid comes back after a reboot.
"""

from __future__ import annotations

import contextlib
import fcntl
import os
import secrets
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import TYPE_CHECKING, Final

import anyio
import anyio.to_thread
import structlog

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Callable, Collection
    from pathlib import Path

log = structlog.get_logger(__name__)

MARKERS: Final = "pynixd-running.d"
SINGLE_MARKER: Final = "pynixd-running"
"""The one marker, with no lock, of a pynixd older than nixidae/nixidae#2311. An upgrade finds it."""
HEARTBEAT_SECONDS: Final = 60
# Linux writes a dirty page back within about 35 s (`dirty_expire_centisecs` 30 s, then the 5 s writeback interval);
# twice that again covers a slow disk. A path older than this was on the disk before the last heartbeat.
WRITEBACK_MARGIN: Final = 120

_CHECK_LOCK: Final = ".check"
_LOCK_SUFFIX: Final = ".lock"
_TEMPORARY_SUFFIX: Final = ".tmp"
_CHECK_RETRY_SECONDS: Final = 0.1


@dataclass(frozen=True, slots=True)
class Found:
    """The markers of the other runs on a store."""

    live: bool
    """A pynixd that runs holds one. The machine has not stopped since it started, so no write is lost."""
    last: int | None
    """The newest heartbeat of the runs that did not stop cleanly; ``None`` for no such run.

    The newest, because each heartbeat proves that the machine still ran: what an older one covers was written back."""
    dead: tuple[Path, ...]
    """The files of those runs, for :func:`remove`."""


class Marker:
    """This process's marker, and the lock that says the process lives. Every method blocks."""

    def __init__(self, state_dir: Path) -> None:
        """Take the lock. Call it inside :func:`checking`, so no other process sees the file before it is locked."""
        self._dir = _markers_dir(state_dir)
        self._single = state_dir / SINGLE_MARKER
        self._name = f"{os.getpid()}-{secrets.token_hex(4)}"
        self._lock_path = self._dir / f"{self._name}{_LOCK_SUFFIX}"
        self._lock = os.open(self._lock_path, os.O_RDWR | os.O_CREAT | os.O_EXCL | os.O_CLOEXEC, 0o600)
        fcntl.flock(self._lock, fcntl.LOCK_EX | fcntl.LOCK_NB)

    def beat(self, now: int) -> None:
        """Make the marker say *now*, durably: a crash leaves the old time or the new, never a torn file."""
        temporary = self._dir / f".{self._name}{_TEMPORARY_SUFFIX}"
        fd = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_TRUNC | os.O_CLOEXEC, 0o644)
        try:
            os.write(fd, f"{now}\n".encode())
            os.fsync(fd)
        finally:
            os.close(fd)
        os.rename(temporary, self._dir / self._name)
        _sync_dir(self._dir)

    def clear(self) -> None:
        """A clean stop: the next start checks nothing for this run. The marker of another process stays."""
        # The single marker too: an older pynixd that handed over to this one left it.
        # The lock goes last: a marker with no lock reads as a crash.
        remove((self._single, self._dir / self._name, self._lock_path))
        os.close(self._lock)


@asynccontextmanager
async def checking(state_dir: Path, waits: Callable[[], None] = lambda: None) -> AsyncIterator[None]:
    """One process at a time reads the markers, checks the store and makes its own marker.

    Without it, a pynixd that starts while another still checks after a crash finds that one live, and serves paths
    that nobody has checked yet. *waits* is called at each try that finds another process there.
    """
    fd = await anyio.to_thread.run_sync(_open_check_lock, state_dir)
    try:
        waited = False
        # Polled: `flock` has no wait that a task can cancel.
        while not await anyio.to_thread.run_sync(_try_lock, fd):
            if not waited:
                waited = True
                log.info("unclean_stop_check_waits", state_dir=str(state_dir))
            waits()
            await anyio.sleep(_CHECK_RETRY_SECONDS)
        yield
    finally:
        with anyio.CancelScope(shield=True):
            await anyio.to_thread.run_sync(os.close, fd)


def find(state_dir: Path) -> Found:
    """The markers of the other runs. Call it inside :func:`checking`."""
    directory = _markers_dir(state_dir)
    runs: dict[str, list[Path]] = {}
    for name in os.listdir(directory):
        if name != _CHECK_LOCK:
            run = name.removeprefix(".").removesuffix(_TEMPORARY_SUFFIX).removesuffix(_LOCK_SUFFIX)
            runs.setdefault(run, []).append(directory / name)
    live = False
    dead: list[Path] = []
    markers: list[Path] = []
    for run, files in runs.items():
        if _held(directory / f"{run}{_LOCK_SUFFIX}"):
            live = True
            continue
        dead += files
        markers += [file for file in files if file.name == run]
    single = state_dir / SINGLE_MARKER
    if single.exists():
        dead.append(single)
        markers.append(single)
    return Found(live, max(map(_read, markers), default=None), tuple(dead))


def remove(files: Collection[Path]) -> None:
    """Unlink *files* in their order, durably."""
    for file in files:
        with contextlib.suppress(FileNotFoundError):
            os.unlink(file)
    for directory in {file.parent for file in files}:
        _sync_dir(directory)


def _read(marker: Path) -> int:
    try:
        return int(marker.read_text().strip())
    except ValueError:
        # A marker cut short by the crash itself: its run's start is unknown, so the whole store is in question.
        return 0


def _held(lock: Path) -> bool:
    try:
        fd = os.open(lock, os.O_RDWR | os.O_CLOEXEC)
    except FileNotFoundError:
        return False
    try:
        return not _try_lock(fd)
    finally:
        os.close(fd)


def _try_lock(fd: int) -> bool:
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        return False
    return True


def _open_check_lock(state_dir: Path) -> int:
    return os.open(_markers_dir(state_dir) / _CHECK_LOCK, os.O_RDWR | os.O_CREAT | os.O_CLOEXEC, 0o600)


def _markers_dir(state_dir: Path) -> Path:
    directory = state_dir / MARKERS
    if not directory.is_dir():
        directory.mkdir(exist_ok=True)
        _sync_dir(state_dir)
    return directory


def _sync_dir(directory: Path) -> None:
    fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)
