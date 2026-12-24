"""Path locks for a store with no files on disk to ``flock`` (nixidae/nixidae#1843).

``add.PathLock`` locks ``<path>.lock`` with ``flock``, which every Nix on the machine honours. A store kept in a bucket
has no such file. A lock in the process queues its own tasks; during a hand-over a second process writes the same
bucket, so :attr:`PathLocks.shared` then adds a lock that the store database gives (:mod:`pynixd_store.shared_locks`).
"""

from __future__ import annotations

from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from typing import TYPE_CHECKING

import anyio

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

    from .shared_locks import SharedLocks


@dataclass(slots=True)
class _Held:
    lock: anyio.Lock = field(default_factory=anyio.Lock)
    users: int = 0


class PathLocks:
    """One lock per store path, made when a task first asks for it and dropped when the last one lets go."""

    def __init__(self) -> None:
        self._held: dict[str, _Held] = {}
        #: The lock other processes see, taken after this process's own and let go before it; ``None`` for none.
        self.shared: SharedLocks | None = None

    @asynccontextmanager
    async def hold(self, path: str) -> AsyncIterator[None]:
        """*path*'s lock, for the body of the ``async with``."""
        held = self._held.setdefault(path, _Held())
        held.users += 1
        try:
            async with held.lock:
                if self.shared is None:
                    yield
                else:
                    async with self.shared.hold(path):
                        yield
        finally:
            held.users -= 1
            if not held.users:
                del self._held[path]

    async def holds(self, path: str) -> bool:
        """Whether this process still holds *path*'s shared lock; always with none to lose."""
        return self.shared is None or await self.shared.holds(path)

    def __contains__(self, path: str) -> bool:
        """Whether a task of this process holds *path* or waits for it."""
        return path in self._held

    def __len__(self) -> int:
        """How many paths a task holds or waits for."""
        return len(self._held)
