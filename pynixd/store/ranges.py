"""One large object read in ranges, many at once, and given to its reader in order (``docs/design/ranged-downloads.md``)."""

from __future__ import annotations

import time
from collections import deque
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Final

import anyio

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

RANGE_BYTES: Final = 8 * 1024 * 1024
LEAST_RANGES: Final = 2
"""One on its way while the reader has the other: with one, each range would add its delay to the whole."""


@dataclass(slots=True, eq=False)
class _Range:
    at: int
    size: int
    done: anyio.Event = field(default_factory=anyio.Event)
    pieces: deque[bytes] | None = None
    """``None`` after :attr:`done`: it failed with :attr:`error`, or its task was cancelled."""
    error: Exception | None = None


class RangedObject:
    """*total* bytes, of which *fetch* gives those at a place, whole. :meth:`run` fetches, and :meth:`read` reads.

    *share* says how many ranges may be on their way or wait for the reader. It is asked again after each range.
    """

    def __init__(
        self, fetch: Callable[[int, int], Awaitable[deque[bytes]]], total: int, share: Callable[[], int], owner: str
    ) -> None:
        self.total = total
        self.ended = anyio.Event()
        """:meth:`run` ended, and no request of it is left."""
        self.slowest = 0.0
        """The seconds of the slowest range, with its attempts."""
        self._fetch = fetch
        self._share = share
        self._owner = owner
        self._next = 0
        self._window: deque[_Range] = deque()
        self._new: deque[_Range] = deque()
        self._wake = anyio.Event()
        self._taken: deque[bytes] = deque()
        self._rest = memoryview(b"")
        self._fill()

    def _fill(self) -> None:
        while self._next < self.total and len(self._window) < max(LEAST_RANGES, self._share()):
            wanted = _Range(self._next, min(RANGE_BYTES, self.total - self._next))
            self._next += wanted.size
            self._window.append(wanted)
            self._new.append(wanted)
        self._wake.set()

    async def run(self) -> None:
        """Fetch until cancelled. Nothing raises: an error of a range waits for the reader."""
        try:
            async with anyio.create_task_group() as tg:
                while True:
                    while self._new:
                        tg.start_soon(self._get, self._new.popleft())
                    self._wake = anyio.Event()
                    await self._wake.wait()
        finally:
            self.ended.set()
            for wanted in self._window:
                wanted.done.set()

    async def _get(self, wanted: _Range) -> None:
        started = time.monotonic()
        try:
            wanted.pieces = await self._fetch(wanted.at, wanted.size)
        except Exception as error:  # noqa: BLE001 -- the reader raises it; here it would end the owner of the task
            wanted.error = error
        finally:
            self.slowest = max(self.slowest, time.monotonic() - started)
            wanted.done.set()

    async def read(self, size: int) -> bytes:
        """At most *size* bytes, and none only at the end of the object."""
        while not self._rest:
            if self._taken:
                self._rest = memoryview(self._taken.popleft())
            elif self._window or self._next < self.total:
                self._taken = await self._first()
            else:
                return b""
        out = bytes(self._rest[:size])
        self._rest = self._rest[size:]
        return out

    async def _first(self) -> deque[bytes]:
        if self._window:
            wanted = self._window[0]
            if not self.ended.is_set():
                await wanted.done.wait()
            if wanted.error is not None:
                raise wanted.error
            if wanted.pieces is not None:
                self._window.popleft()
                self._fill()
                return wanted.pieces
        raise RuntimeError(f"{self._owner} closed before its NAR stream ended")
