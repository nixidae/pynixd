"""Path locks that every process on one store database sees (nixidae/nixidae#2154, docs/design/bucket-path-locks.md).

During a hand-over two pynixd processes write one bucket store. :class:`~pynixd_store.path_locks.PathLocks` serializes
the work on a path inside one process; a :class:`SharedLocks` serializes it across processes. The store database's
backend makes one (:meth:`Backend.shared_locks <pynixd_store.database.Backend.shared_locks>`), as the database is the
one thing both processes share. This module holds the SQLite one; :mod:`pynixd_store.postgres_locks` the PostgreSQL one.
"""

from __future__ import annotations

import errno
import fcntl
import hashlib
import os
import struct
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, Final, Protocol

import anyio

from .database import DatabaseError

if TYPE_CHECKING:
    from collections.abc import AsyncIterator
    from contextlib import AbstractAsyncContextManager
    from pathlib import Path

    from .background import Background

FILE_RETRY_SECONDS: Final = 0.05
"""How often a :class:`FileSharedLocks` waiter tries again: ``fcntl`` has no wait that a task can cancel."""

_BYTES: Final = 1 << 31

#: ``struct flock`` on Linux: ``short l_type, l_whence; off_t l_start, l_len; pid_t l_pid``, 32 bytes with padding.
#: An OFD lock needs ``l_pid`` 0.
_FLOCK: Final = struct.Struct("hhqqi4x")

OFD_LOCKS: Final = hasattr(fcntl, "F_OFD_SETLK")
"""Whether this platform has open file description locks. Without them a SQLite store has no shared lock."""


class SharedLocks(Protocol):
    """A lock per key that every process on one database sees. A key is a store path or an object URL."""

    def hold(self, key: str) -> AbstractAsyncContextManager[None]:
        """*key*'s lock for the body. The caller holds *key*'s lock in its own process first."""
        ...

    async def holds(self, key: str) -> bool:
        """Whether this process still holds *key*'s lock. Asked just before a write that the lock must cover."""
        ...

    def start(self, background: Background) -> None:
        """Start what the locks need to run, in the loops of the store that owns them."""
        ...

    async def close(self) -> None:
        """Let go of every lock, and of the connection or file that holds them. A later hold is refused."""
        ...


def byte_of(key: str) -> int:
    """The byte of the lock file that stands for *key*. Two keys can share one: :class:`FileSharedLocks` counts them."""
    return int.from_bytes(hashlib.blake2b(key.encode(), digest_size=4).digest()) % _BYTES


class FileSharedLocks:
    """OFD byte-range locks on one file beside ``db.sqlite``: one byte per key.

    The kernel frees an OFD lock when the last descriptor of its open file closes, so a process that dies holds
    nothing. A lock belongs to the open file, not to the task: a second key on a held byte gets it at once, and an
    unlock frees the byte for every key on it. So the process counts the holders of each byte and unlocks at zero.
    Two keys on one byte then take turns across processes, and run at once inside one, where the caller's own
    :class:`~pynixd_store.path_locks.PathLocks` keeps each key to one task.
    """

    def __init__(self, path: Path) -> None:
        self.path = path
        self._fd: int | None = None
        self._held: dict[int, int] = {}
        # Checked after each wait and at each release: a closed descriptor's number goes to the next open file.
        self._closed = False
        # Each call on the descriptor runs in a worker thread, under this lock, and so does the close: a thread never
        # uses a number that a close freed. The loop makes no file call (the loop audit's gate).
        self._fd_lock = anyio.Lock()

    def _refuse_closed(self) -> None:
        if self._closed:
            raise DatabaseError("the shared path locks are closed")

    async def _file(self) -> int:
        async with self._fd_lock:
            self._refuse_closed()
            fd = self._fd
            if fd is None:
                # Shielded: a cancel after the thread opened the file would lose the descriptor.
                with anyio.CancelScope(shield=True):
                    opened: int = await anyio.to_thread.run_sync(
                        lambda: os.open(self.path, os.O_RDWR | os.O_CREAT | os.O_CLOEXEC, 0o600)
                    )
                self._fd = fd = opened
            return fd

    async def _set(self, fd: int, offset: int, kind: int) -> bool:
        """:meth:`_lock` in a worker thread; ``False`` once closed, without a call."""
        async with self._fd_lock:
            if self._closed:
                return False
            return await anyio.to_thread.run_sync(self._lock, fd, offset, kind)

    @staticmethod
    def _lock(fd: int, offset: int, kind: int) -> bool:
        try:
            fcntl.fcntl(fd, fcntl.F_OFD_SETLK, _FLOCK.pack(kind, os.SEEK_SET, offset, 1, 0))
        except OSError as ex:
            if ex.errno in (errno.EAGAIN, errno.EACCES):
                return False
            raise
        return True

    @asynccontextmanager
    async def hold(self, key: str) -> AsyncIterator[None]:
        offset = byte_of(key)
        fd = await self._file()
        while not self._held.get(offset) and not await self._set(fd, offset, fcntl.F_WRLCK):
            self._refuse_closed()
            await anyio.sleep(FILE_RETRY_SECONDS)
            self._refuse_closed()
        self._held[offset] = self._held.get(offset, 0) + 1
        try:
            yield
        finally:
            # A closed file freed every lock of it, and :meth:`close` forgot the counts.
            if not self._closed:
                self._held[offset] -= 1
                if not self._held[offset]:
                    del self._held[offset]
                    with anyio.CancelScope(shield=True):
                        await self._set(fd, offset, fcntl.F_UNLCK)

    async def holds(self, key: str) -> bool:
        """Only :meth:`close` loses a lock: the kernel keeps it while the file is open."""
        return not self._closed and byte_of(key) in self._held

    def start(self, background: Background) -> None:
        """Nothing: the kernel keeps the locks."""
        del background

    async def close(self) -> None:
        self._closed = True
        self._held.clear()
        with anyio.CancelScope(shield=True):
            async with self._fd_lock:
                fd, self._fd = self._fd, None
                if fd is not None:
                    await anyio.to_thread.run_sync(os.close, fd)
