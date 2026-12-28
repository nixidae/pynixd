"""A memo bounded by bytes and by idle time, that joins concurrent misses. nixidae/nixidae#1761.

Loop-only, :meth:`Memo.peek` alone excepted: every method runs on the event loop and holds no ``await`` between
reading and writing its tables, so it takes no lock. A worker thread may
compute a value, but only its caller on the loop inserts it.

Not :class:`cachetools.TTLCache`: its expiry is fixed when an entry is inserted, and
here a hit resets it, so a closure in steady use never expires.
"""

from __future__ import annotations

import time
from collections import OrderedDict
from dataclasses import dataclass, field
from enum import Enum
from typing import TYPE_CHECKING, Final, NamedTuple

import anyio
import msgspec

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

YOUNG_SECONDS: Final = 600.0
"""An entry evicted for room before it is this old counts as thrash: the bound is below the working set."""


@dataclass(slots=True)
class MemoStats:
    hits: int = 0
    misses: int = 0
    joined: int = 0
    """Misses that waited for another caller's computation instead of computing."""
    evictions: int = 0
    """Entries removed for room."""
    young_evictions: int = 0
    expirations: int = 0
    """Entries removed because nothing used them for the idle lifetime."""
    filled: int = 0
    """Entries that :meth:`Memo.fill` added, which no lookup missed first."""
    entries: int = 0
    bytes: int = 0


class _Entry[T](msgspec.Struct, gc=False):
    """One kept value, which Python's memory collector does not visit.

    A full collection stops the process for about 0.3 µs per object it visits, and this memo held 129,406 entries
    on dynhetz after 26 minutes (nixidae/nixidae#2169). With ``gc=False``, a value that refers back to its memo is
    never freed.
    """

    value: T
    size: int
    inserted: float
    used: float


class Found[T](NamedTuple):
    """An answer, and whether it is *proved*: true for ever, so a memo may keep it."""

    value: T
    proved: bool


class _Ending(Enum):
    ANSWERED = "answered"
    ABANDONED = "abandoned"
    """The owner was cancelled or failed: a waiter computes again."""


@dataclass(slots=True)
class _Flight[T]:
    done: anyio.Event = field(default_factory=anyio.Event)
    ending: _Ending = _Ending.ABANDONED
    found: Found[T] | None = None


class Memo[T]:
    """Values by key, least recently used first out, each gone after *idle_seconds* without a hit."""

    def __init__(
        self,
        *,
        max_bytes: int,
        idle_seconds: float,
        sizeof: Callable[[T], int],
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.max_bytes = max_bytes
        self.idle_seconds = idle_seconds
        self._sizeof = sizeof
        self._clock = clock
        self._entries: OrderedDict[str, _Entry[T]] = OrderedDict()
        self._flights: dict[str, _Flight[T]] = {}
        self.stats = MemoStats()

    def configure(self, *, max_bytes: int, idle_seconds: float) -> None:
        self.max_bytes = max_bytes
        self.idle_seconds = idle_seconds
        self._make_room(0)
        self.sweep()

    def get(self, key: str) -> T | None:
        entry = self._entries.get(key)
        now = self._clock()
        if entry is not None and now - entry.used >= self.idle_seconds:
            self._remove(key, entry)
            self.stats.expirations += 1
            entry = None
        if entry is None:
            self.stats.misses += 1
            return None
        entry.used = now
        self._entries.move_to_end(key)
        self.stats.hits += 1
        return entry.value

    def peek(self, key: str) -> T | None:
        """The kept value, with no count and no use of it noted. Any thread may ask: it reads the table once."""
        entry = self._entries.get(key)
        return None if entry is None or self._clock() - entry.used >= self.idle_seconds else entry.value

    def fill(self, key: str, value: T) -> None:
        """:meth:`put` of a value computed on a worker thread, unless a newer one arrived meanwhile."""
        if self.peek(key) is None:
            self.put(key, value)
            self.stats.filled += 1

    def put(self, key: str, value: T) -> None:
        size = self._sizeof(value)
        old = self._entries.get(key)
        if old is not None:
            self._remove(key, old)
        if size > self.max_bytes:
            return
        self.sweep()
        self._make_room(size)
        now = self._clock()
        self._entries[key] = _Entry(value, size, now, now)
        self.stats.entries += 1
        self.stats.bytes += size

    def forget(self, key: str) -> None:
        entry = self._entries.get(key)
        if entry is not None:
            self._remove(key, entry)

    def sweep(self) -> int:
        """Remove every entry idle past the lifetime; the count removed. The oldest use is first, so this stops early."""
        cutoff = self._clock() - self.idle_seconds
        removed = 0
        while self._entries:
            key, entry = next(iter(self._entries.items()))
            if entry.used > cutoff:
                break
            self._remove(key, entry)
            removed += 1
        self.stats.expirations += removed
        return removed

    async def get_or_compute(self, key: str, compute: Callable[[], Awaitable[T | None]]) -> T | None:
        """The kept value, else *compute*'s, computed once however many callers miss at once.

        ``None`` is shared with the callers waiting then, and not kept. A cancelled or failed owner keeps nothing and
        wakes its waiters, and one of them computes again: no waiter hangs, and none inherits the owner's
        cancellation or error.
        """

        async def proved() -> Found[T] | None:
            value = await compute()
            return None if value is None else Found(value, proved=True)

        found = await self.get_or_find(key, proved)
        return None if found is None else found.value

    async def get_or_find(self, key: str, compute: Callable[[], Awaitable[Found[T] | None]]) -> Found[T] | None:
        """:meth:`get_or_compute`, which keeps a proved answer alone. The callers waiting then share one that is not."""
        while True:
            value = self.get(key)
            if value is not None:
                return Found(value, proved=True)
            flight = self._flights.get(key)
            if flight is None:
                return await self._own(key, compute)
            await flight.done.wait()
            if flight.ending is _Ending.ANSWERED:
                self.stats.joined += 1
                return flight.found

    async def _own(self, key: str, compute: Callable[[], Awaitable[Found[T] | None]]) -> Found[T] | None:
        flight: _Flight[T] = _Flight()
        self._flights[key] = flight
        try:
            found = await compute()
            if found is not None and found.proved:
                self.put(key, found.value)
            flight.found = found
            flight.ending = _Ending.ANSWERED
            return found
        finally:
            del self._flights[key]
            flight.done.set()

    def _make_room(self, size: int) -> None:
        now = self._clock()
        while self._entries and self.stats.bytes + size > self.max_bytes:
            key, entry = next(iter(self._entries.items()))
            self._remove(key, entry)
            self.stats.evictions += 1
            if now - entry.inserted < YOUNG_SECONDS:
                self.stats.young_evictions += 1

    def _remove(self, key: str, entry: _Entry[T]) -> None:
        del self._entries[key]
        self.stats.entries -= 1
        self.stats.bytes -= entry.size
