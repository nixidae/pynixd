"""The store paths a source does not have, remembered for a while as Nix remembers them."""

from __future__ import annotations

import collections
import time
from typing import TYPE_CHECKING, Final

if TYPE_CHECKING:
    from collections.abc import Callable

NEGATIVE_TTL: Final = 3600.0
"""Nix's `narinfo-cache-negative-ttl`."""

NEGATIVE_CAPACITY: Final = 65536
"""Any process can look up any name, so the table has a bound; the oldest miss goes first."""


class Misses:
    """Names a lookup found absent, each for *ttl* seconds of *clock*."""

    def __init__(
        self,
        ttl: float = NEGATIVE_TTL,
        capacity: int = NEGATIVE_CAPACITY,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.ttl = ttl
        self._capacity = capacity
        self._clock = clock
        self._until: collections.OrderedDict[str, float] = collections.OrderedDict()

    def add(self, name: str) -> None:
        if self.ttl <= 0:
            return
        self._until.pop(name, None)
        self._until[name] = self._clock() + self.ttl
        while len(self._until) > self._capacity:
            self._until.popitem(last=False)

    def __contains__(self, name: str) -> bool:
        until = self._until.get(name)
        if until is None:
            return False
        if self._clock() < until:
            return True
        del self._until[name]
        return False

    def __len__(self) -> int:
        return len(self._until)
