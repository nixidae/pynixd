"""What the cold tier's bucket answered it does not have, until :class:`~pynixd.cold_tier.LossWatch` corrects the record."""

from __future__ import annotations

import time
from dataclasses import dataclass, field

import anyio


@dataclass(slots=True)
class Losses:
    """One batch of answers."""

    hash_parts: dict[str, int] = field(default_factory=dict)
    """The hash part of each path asked for and missing, and when the bucket said so."""
    forgotten: set[str] = field(default_factory=set)
    """Paths whose rows are gone already: only their upload is left to queue."""

    def __bool__(self) -> bool:
        return bool(self.hash_parts or self.forgotten)


class LossLog:
    """Collects misses with no I/O: most are of paths the tier never held, on the way of every substitution."""

    def __init__(self) -> None:
        self._losses = Losses()
        self._some = anyio.Event()

    def missing(self, hash_part: str) -> None:
        self._losses.hash_parts[hash_part] = int(time.time())
        self._some.set()

    def forgot(self, paths: set[str]) -> None:
        if paths:
            self._losses.forgotten |= paths
            self._some.set()

    def restore(self, losses: Losses) -> None:
        """Put back a batch that could not be handled."""
        self._losses.hash_parts = losses.hash_parts | self._losses.hash_parts
        self.forgot(losses.forgotten)
        if self._losses:
            self._some.set()

    async def take(self) -> Losses:
        """Everything since the last call; waits for the first."""
        await self._some.wait()
        self._some = anyio.Event()
        losses, self._losses = self._losses, Losses()
        return losses
