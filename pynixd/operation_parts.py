"""What each operation, root goal and build phase waited for (``docs/design/slow-operations.md``).

:mod:`pynixd_store.parts` tells of each wait once, when it is over. :class:`PartsObserver` counts the uses of the database, and
gives the part to the :class:`Parts` that is open in the caller's context. A part that none takes, of a background loop for
example, is a trace of its own when it is slow.
"""

from __future__ import annotations

import contextlib
import heapq
import itertools
import sys
import time
from collections import defaultdict
from typing import TYPE_CHECKING, Final, NamedTuple

from anyio._backends._asyncio import CapacityLimiter, _default_thread_limiter

from pynixd_store.background import task_name
from pynixd_store.parts import Kind, Part, tell, timed

from . import metrics
from .tracing import OPEN_PARTS

if TYPE_CHECKING:
    from collections.abc import Iterator
    from types import FrameType

    from .tracing import AttributeValue, Tracing

__all__ = [
    "Parts",
    "PartsObserver",
    "Shown",
    "TimedLimiter",
    "current",
    "opened",
    "time_the_worker_threads",
]

ANYIO_CALL: Final = "run_sync_in_worker_thread"
SHOWN_SECONDS: Final = 0.025
"""A shorter part is only in the sums."""
MOST_SHOWN: Final = 20
"""How many parts one span shows, the longest. A build of a large graph has thousands."""


class Shown(NamedTuple):
    """One part as a child span."""

    name: str
    started_ns: int
    ended_ns: int
    attributes: dict[str, AttributeValue]
    error: str | None


class Parts:
    """The parts of one span: the sums of all, and the longest. *traceparent* names the span to another machine."""

    __slots__ = ("_ended", "_longest", "_parent", "_spent", "_traceparent", "_uses")

    _order = itertools.count()

    def __init__(self, parent: Parts | None = None, traceparent: str = "") -> None:
        self._parent = parent
        self._traceparent = traceparent
        self._spent: defaultdict[Kind, float] = defaultdict(float)
        self._uses = 0
        self._longest: list[tuple[float, int, int, Part]] = []
        self._ended = False

    def take(self, part: Part) -> bool:
        """Add *part* here and to the parent. ``False`` when both have ended: a shared task can outlive its operation."""
        taken = self._parent is not None and self._parent.take(part)
        if self._ended:
            return taken
        for kind, seconds in part.spent.items():
            self._spent[kind] += seconds
        self._uses += part.db is not None
        if part.seconds >= SHOWN_SECONDS:
            # The counter decides between two of the same length: a part has no order.
            entry = (part.seconds, next(self._order), time.time_ns(), part)
            if len(self._longest) < MOST_SHOWN:
                heapq.heappush(self._longest, entry)
            else:
                heapq.heappushpop(self._longest, entry)
        return True

    @property
    def traceparent(self) -> str:
        """Of this span while it is open, else of the parent."""
        if self._traceparent and not self._ended:
            return self._traceparent
        return self._parent.traceparent if self._parent is not None else ""

    def sums(self) -> dict[str, AttributeValue]:
        """The attributes of the span. Parts can overlap, so a sum can be longer than the span."""
        sums: dict[str, AttributeValue] = {
            f"pynixd.parts.{kind}_ms": ms for kind, seconds in self._spent.items() if (ms := _ms(seconds))
        }
        if self._uses:
            sums["pynixd.parts.db_uses"] = self._uses
        return sums

    def end(self) -> list[Shown]:
        """Take no more parts. The longest, the first to end before the others."""
        self._ended = True
        longest, self._longest = self._longest, []
        return [shown(part, ended_ns) for _, _, ended_ns, part in sorted(longest, key=lambda entry: entry[2])]


def current() -> Parts | None:
    return OPEN_PARTS.get()


@contextlib.contextmanager
def opened(parts: Parts) -> Iterator[Parts]:
    """The waits of the body, and of the tasks it starts, are parts of *parts*."""
    token = OPEN_PARTS.set(parts)
    try:
        yield parts
    finally:
        OPEN_PARTS.reset(token)


def _ms(seconds: float) -> float:
    return round(seconds * 1000, 2)


def shown(part: Part, ended_ns: int) -> Shown:
    attributes: dict[str, AttributeValue] = {
        f"pynixd.parts.{kind}_ms": ms for kind, seconds in part.spent.items() if (ms := _ms(seconds))
    }
    if part.behind is not None:
        attributes["pynixd.parts.behind"] = part.behind
    name = part.name if part.db is None else f"db {part.name}"
    return Shown(name, ended_ns - int(part.seconds * 1e9), ended_ns, attributes, part.error)


class PartsObserver:
    """What :func:`pynixd_store.parts.observe` takes."""

    def __init__(self, tracing: Tracing, slow_seconds: float) -> None:
        self._tracing = tracing
        self._slow_seconds = slow_seconds

    def __call__(self, part: Part) -> None:
        if part.db is not None:
            metrics.count_db_use(part, part.db)
        into = OPEN_PARTS.get()
        if (into is not None and into.take(part)) or part.seconds < max(self._slow_seconds, SHOWN_SECONDS):
            return
        if Kind.IN_THREAD in part.spent:
            return  # work of a loop, such as the watch of the roots that sits in its thread, and no wait
        name, started_ns, ended_ns, attributes, error = shown(part, time.time_ns())
        if error is not None:
            attributes["pynixd.parts.error"] = error
        self._tracing.span(name, started_ns, ended_ns, attributes)


class TimedLimiter(CapacityLimiter):
    """A limiter that tells of each wait for a place, as a part of *kind*.

    A subclass of the backend's own class: :class:`anyio.CapacityLimiter` makes an object of that one, whatever
    subclass of it is asked for.
    """

    __slots__ = ("_kind",)

    def __new__(cls, total_tokens: float, kind: Kind) -> TimedLimiter:  # noqa: ARG004 -- the base takes one argument
        return object.__new__(cls)

    def __init__(self, total_tokens: float, kind: Kind) -> None:
        super().__init__(total_tokens)
        self._kind = kind

    async def acquire_on_behalf_of(self, borrower: object) -> None:
        if self.available_tokens > 0:
            await super().acquire_on_behalf_of(borrower)
            return
        with timed(self._kind.replace("_", " "), self._kind):
            await super().acquire_on_behalf_of(borrower)


class ThreadLimiter(TimedLimiter):
    """The pool of the worker threads. It also tells how long each call had its thread."""

    __slots__ = ("_since",)

    def __init__(self, total_tokens: float) -> None:
        super().__init__(total_tokens, Kind.WORKER_THREAD)
        self._since: dict[object, float] = {}

    def __new__(cls, total_tokens: float) -> ThreadLimiter:  # noqa: ARG004 -- the base takes one argument
        return object.__new__(cls)

    async def acquire_on_behalf_of(self, borrower: object) -> None:
        await super().acquire_on_behalf_of(borrower)
        self._since[borrower] = time.monotonic()

    def release_on_behalf_of(self, borrower: object) -> None:
        super().release_on_behalf_of(borrower)
        since = self._since.pop(borrower, None)
        if since is not None:
            took = time.monotonic() - since
            name = _called() if took >= SHOWN_SECONDS else "thread"
            tell(Part(name, took, {Kind.IN_THREAD: took}))


def _called() -> str:
    """The function that the worker thread ran, from the frame of anyio that gives the thread back."""
    frame: FrameType | None = sys._getframe(1)
    while frame is not None:
        if frame.f_code.co_name == ANYIO_CALL and callable(func := frame.f_locals.get("func")):
            return f"thread {task_name(func)}"
        frame = frame.f_back
    return "thread"


def time_the_worker_threads() -> None:
    """Give this event loop's pool of worker threads a :class:`ThreadLimiter`. A call that runs keeps the old one."""
    # `anyio.to_thread` can read the default limiter, and has no way to set it.
    now = _default_thread_limiter.get(None)
    if not isinstance(now, ThreadLimiter):
        _default_thread_limiter.set(ThreadLimiter(40 if now is None else now.total_tokens))
