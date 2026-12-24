"""Path locks held in this process, for a store with no files on disk to ``flock`` (nixidae/nixidae#1843).

``add.PathLock`` locks ``<path>.lock`` with ``flock``, which every Nix on the machine honours. A store kept in a bucket
has no such file. With one writer per bucket, the writer's own process is the only one that adds, so a lock in
the process is enough. A second writer needs a lock in the database instead.
"""

from __future__ import annotations

from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from typing import TYPE_CHECKING

import anyio

if TYPE_CHECKING:
    from collections.abc import AsyncIterator


@dataclass(slots=True)
class _Held:
    lock: anyio.Lock = field(default_factory=anyio.Lock)
    users: int = 0


class PathLocks:
    """One lock per store path, made when a task first asks for it and dropped when the last one lets go."""

    def __init__(self) -> None:
        self._held: dict[str, _Held] = {}

    @asynccontextmanager
    async def hold(self, path: str) -> AsyncIterator[None]:
        """*path*'s lock, for the body of the ``async with``."""
        held = self._held.setdefault(path, _Held())
        held.users += 1
        try:
            async with held.lock:
                yield
        finally:
            held.users -= 1
            if not held.users:
                del self._held[path]

    def __contains__(self, path: str) -> bool:
        """Whether a task holds *path* or waits for it."""
        return path in self._held

    def __len__(self) -> int:
        """How many paths a task holds or waits for."""
        return len(self._held)
