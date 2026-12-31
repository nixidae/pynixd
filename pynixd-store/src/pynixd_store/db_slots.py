"""Who uses the connection slots of an SQLite database while others wait for one.

Every client session, goal and pass of pynixd shares a few connections, so a caller that finds them all taken queues
behind work that has nothing to do with it (nixidae/nixidae#2281). The wait alone says nothing of the cause: the slots may
be gone to one long holder or to ten thousand short reads. So a full pool begins an *episode*, which ends when nobody
waits, and an episode with a long wait gets a warning that says what each caller took of the slots.
"""

from __future__ import annotations

import asyncio
import sys
import time
from dataclasses import dataclass, field
from enum import Enum, auto
from pathlib import Path
from types import CoroutineType
from typing import TYPE_CHECKING, Any, Final, NamedTuple

import anyio
import structlog

from .database import DatabaseBusy, DatabaseError

if TYPE_CHECKING:
    from collections.abc import Iterable, Iterator
    from types import CodeType, FrameType

log = structlog.get_logger(__name__)

__all__ = ["LONG_WAITS_S", "LONG_WAIT_S", "REPORT_EVERY_S", "Checkout", "DatabaseSlots", "running_query"]

LONG_WAIT_S: Final = 1.0
"""An episode in which a caller waited for longer gets a warning."""

LONG_WAITS_S: Final = 10.0
"""So does one whose waits come to more than this together: a hundred callers that wait 0.1 s each."""

REPORT_EVERY_S: Final = 10.0
"""An episode that does not end gets a warning this often. So does a slot that is held for longer, also when nobody waits."""

_USERS_IN_REPORT: Final = 8

_TIMER_EARLY_S: Final = 0.005
"""uvloop rounds its clock to a millisecond, so a timer can fire that much too early."""

_HERE: Final = Path(__file__).parent


class _Layer(Enum):
    """What a function on the stack is to a checkout."""

    PLUMBING = auto()
    """The pool and what every query passes."""
    STORE = auto()
    """The store: what is read or written."""
    CALLER = auto()
    """Above the store: who wants it."""
    LOOP = auto()
    """The event loop and its primitives. Below a function of pynixd, nothing there belongs to the checkout."""


_PLUMBING_FILES: Final = frozenset({_HERE / "sqlite_db.py", Path(__file__)})
_DATABASE_FILES: Final = frozenset({_HERE / "local_store_db.py", _HERE / "instance_db.py"})
_DATABASE_PLUMBING: Final = frozenset({"connection", "fetchone", "fetchall", "run_write"})
"""What passes a query on in :data:`_DATABASE_FILES`; the other functions there are queries."""


def _layer_of(code: CodeType) -> _Layer:
    path = Path(code.co_filename)
    if path.name == "contextlib.py" or path in _PLUMBING_FILES:
        return _Layer.PLUMBING
    if path in _DATABASE_FILES and code.co_name in _DATABASE_PLUMBING:
        return _Layer.PLUMBING
    packages = path.parts[:-1]
    if "aiosqlite" in packages:
        return _Layer.PLUMBING
    if "asyncio" in packages or "anyio" in packages:
        return _Layer.LOOP
    # The daemon's own store classes and the wire requests hand a read down, whoever asked for it.
    if path.is_relative_to(_HERE) or packages[-2:] == ("pynixd", "store") or "nix_daemon_protocol" in packages:
        return _Layer.STORE
    return _Layer.CALLER


_LAYERS: Final[dict[int, tuple[_Layer, CodeType]]] = {}
"""By ``id``, because a code object computes its hash from its whole bytecode at each lookup.

The code object in the value keeps its ``id`` from going to another one.
"""


class _Asker(NamedTuple):
    """The function that reads or writes, and the first one above the store."""

    query: str
    caller: str

    def __str__(self) -> str:
        return self.query if self.query == self.caller else f"{self.query} for {self.caller}"


def _asker_of(codes: Iterable[CodeType]) -> _Asker:
    """Who asked, from the functions on a task's stack, the innermost first.

    Work that the store does on its own has its outermost function as the caller.
    """
    query: CodeType | None = None
    outermost: CodeType | None = None
    for code in codes:
        known = _LAYERS.get(id(code))
        if known is None:
            known = _LAYERS[id(code)] = (_layer_of(code), code)
        layer = known[0]
        if layer is _Layer.STORE:
            outermost = code
            if query is None:
                query = code
        elif layer is _Layer.CALLER:
            outermost = code
            break
        elif layer is _Layer.LOOP and outermost is not None:
            # Without a function yet, this is what a suspended task waits in.
            break
    if outermost is None:
        return _Asker("unknown", "unknown")
    return _Asker((query or outermost).co_qualname, outermost.co_qualname)


def _running_codes() -> Iterator[CodeType]:
    """The stack of the task that runs now: the frame of an awaited coroutine has the frame that awaits it behind it."""
    frame: FrameType | None = sys._getframe(1)
    while frame is not None:
        yield frame.f_code
        frame = frame.f_back


def running_query() -> str:
    """The function that reads or writes now."""
    return _asker_of(_running_codes()).query


def _suspended_codes(task: asyncio.Task[Any]) -> list[CodeType]:
    """The stack of a task that waits, which no frame links: each coroutine names what it awaits.

    It ends at an asynchronous generator, which does not say what it awaits.
    """
    codes: list[CodeType] = []
    awaited: object = task.get_coro()
    while isinstance(awaited, CoroutineType):
        codes.append(awaited.cr_code)
        awaited = awaited.cr_await
    codes.reverse()
    return codes


@dataclass(slots=True, eq=False)
class Checkout:
    """One caller's place in :class:`DatabaseSlots`, from the time it asks until it gives the slot back."""

    task: asyncio.Task[Any] | None
    since: float
    """When it asked for a slot, and from then on when it got one."""
    asker: _Asker | None = None
    """``None`` until something needs it: a walk of the stack makes an object of each frame, 10 µs a read."""
    write: str | None = None
    """The name of the write it is for; the stack has the function that began it."""

    def asked_by(self) -> _Asker:
        if self.asker is None:
            elsewhere = self.task if self.task is not asyncio.current_task() else None
            asker = _asker_of(_running_codes() if elsewhere is None else _suspended_codes(elsewhere))
            self.asker = asker if self.write is None else asker._replace(query=self.write)
        return self.asker


@dataclass(slots=True)
class _Use:
    checkouts: int = 0
    held_s: float = 0.0


@dataclass(slots=True)
class _Episode:
    """The time from the first caller that found no slot until nobody waits, or until a report."""

    began: float
    most_waiting: int = 0
    waits: int = 0
    waited_s: float = 0.0
    longest_s: float = 0.0
    longest_waiter: _Asker | None = None
    uses: dict[_Asker, _Use] = field(default_factory=dict)

    def used(self, checkout: Checkout, now: float) -> None:
        use = self.uses.setdefault(checkout.asked_by(), _Use())
        use.checkouts += 1
        use.held_s += now - max(checkout.since, self.began)

    def waited(self, checkout: Checkout, now: float) -> None:
        self.waits += 1
        waited = now - checkout.since
        self.waited_s += waited
        if waited >= self.longest_s:
            self.longest_s = waited
            self.longest_waiter = checkout.asked_by()


class DatabaseSlots:
    """The *size* connection slots of the database at *db_path*, handed out in the order they were asked for."""

    def __init__(self, db_path: Path, size: int) -> None:
        self.size = size
        self.waits = 0
        """How many checkouts found no free slot."""
        self.waited_s = 0.0
        """What those waited, together."""
        self._db_path = db_path
        # Without `fast_acquire`, anyio gives up a turn of the event loop for a slot that is free.
        self._semaphore = anyio.Semaphore(size, fast_acquire=True)
        self._held: set[Checkout] = set()
        #: Who waits now, the oldest first.
        self._queue: dict[Checkout, None] = {}
        self._episode: _Episode | None = None
        self._next_report: asyncio.TimerHandle | None = None
        self._next_look: asyncio.TimerHandle | None = None
        """At the holders. One timer for all uses: one for each would cost every read."""
        self._closed = False
        self._emptied: anyio.Event | None = None
        """Somebody waits in :meth:`idle`."""

    def close(self) -> None:
        """Whoever waits for a slot, or asks for one from now on, gets :exc:`DatabaseError`. The holders keep theirs."""
        if self._closed:
            return
        self._closed = True
        # A slot for each that waits, and not a cancellation: that could hide a `Task.cancel()` of the same moment.
        for _ in self._queue:
            self._semaphore.release()
        self._wake()

    def refuse_when_closed(self) -> None:
        if self._closed:
            raise DatabaseError(f"{self._db_path} is closed")

    @property
    def closed(self) -> bool:
        return self._closed

    @property
    def in_use(self) -> int:
        return len(self._held)

    @property
    def waiting(self) -> int:
        return len(self._queue)

    def longest_wait_s(self) -> float:
        """How long the caller that waits the longest has waited until now."""
        oldest = next(iter(self._queue), None)
        return 0.0 if oldest is None else time.monotonic() - oldest.since

    def holders(self) -> list[tuple[str, float]]:
        """Who has a slot, and for how many seconds, the longest first."""
        now = time.monotonic()
        held = sorted(self._held, key=lambda checkout: checkout.since)
        return [(str(checkout.asked_by()), now - checkout.since) for checkout in held]

    def holds(self, task: asyncio.Task[Any] | None) -> bool:
        """Whether *task* has a slot, so that it would wait for itself when it asked for one more."""
        return any(checkout.task is task for checkout in self._held)

    async def acquire(self, until: float | None = None, write: str | None = None) -> Checkout:
        """Wait for a slot, for the write of that name or for a read. The caller gives it back with :meth:`release`.

        At *until*, on the clock of :func:`time.monotonic`, the wait ends in a :exc:`DatabaseBusy` that names the holders.
        Not a context manager: a second one around each read costs more than all the rest here.
        """
        self.refuse_when_closed()
        checkout = Checkout(asyncio.current_task(), time.monotonic(), write=write)
        if self._semaphore.value:
            await self._semaphore.acquire()
        else:
            await self._wait(checkout, until)
        self._held.add(checkout)
        if self._next_look is None:
            self._look_at_the_holders_in(REPORT_EVERY_S)
        return checkout

    def release(self, checkout: Checkout) -> None:
        self._semaphore.release()
        self._held.discard(checkout)
        self._wake()
        if self._episode is not None:
            self._episode.used(checkout, time.monotonic())

    async def idle(self, until: float) -> None:
        """Wait until nobody has a slot and nobody waits for one; until *until* or :meth:`close` at most.

        It takes nothing, so a caller that is cancelled here has nothing to give back.
        """
        while not self._closed and (self._held or self._queue):
            left = until - time.monotonic()
            if left <= 0:
                return
            if self._emptied is None:
                self._emptied = anyio.Event()
            with anyio.move_on_after(left):
                await self._emptied.wait()

    def _wake(self) -> None:
        """Can come too early, when the one who left the queue has its slot now: :meth:`idle` looks again."""
        if self._emptied is not None and (self._closed or not (self._held or self._queue)):
            self._emptied.set()
            self._emptied = None

    async def _wait(self, checkout: Checkout, until: float | None) -> None:
        self._enqueue(checkout)
        try:
            if until is None:
                await self._semaphore.acquire()
            else:
                await self._acquire_until(until)
        except BaseException:
            self._dequeue(checkout, time.monotonic())
            raise
        now = time.monotonic()
        try:
            self._dequeue(checkout, now)
            self.refuse_when_closed()
        except BaseException:
            # The report writes a log line, and a slot must outlive a log that fails.
            self._semaphore.release()
            raise
        checkout.since = now

    async def _acquire_until(self, until: float) -> None:
        asked = time.monotonic()
        try:
            with anyio.fail_after(max(until - asked, 0.0)):
                await self._semaphore.acquire()
        except TimeoutError:
            self.refuse_when_closed()
            holders = ", ".join(f"{who} ({held_s:.1f} s)" for who, held_s in self.holders())
            waited = time.monotonic() - asked
            raise DatabaseBusy(f"no slot of {self._db_path} came free in {waited:.1f} s; held by {holders}") from None

    def _enqueue(self, checkout: Checkout) -> None:
        self._queue[checkout] = None
        if self._episode is None:
            self._episode = _Episode(checkout.since)
            self._arm()
        self._episode.most_waiting = max(self._episode.most_waiting, len(self._queue))

    def _dequeue(self, checkout: Checkout, now: float) -> None:
        """*checkout* waits no longer: it has its slot, or it gave up."""
        del self._queue[checkout]
        # One that gives up hands its slot back inside `anyio`, and never comes to `release`.
        self._wake()
        self.waits += 1
        self.waited_s += now - checkout.since
        episode = self._episode
        if episode is None:
            return
        episode.waited(checkout, now)
        if not self._queue:
            self._episode = None
            if self._next_report is not None:
                self._next_report.cancel()
                self._next_report = None
            self._report(episode, now, over=True)

    def _arm(self) -> None:
        # A timer and not a task: this object has no owner with a task group. A check when a caller comes or goes is not
        # enough, because holders that never finish let nobody go, and then nothing names them.
        self._next_report = asyncio.get_running_loop().call_later(REPORT_EVERY_S, self._report_so_far)

    def _report_so_far(self) -> None:
        episode = self._episode
        if episode is None:
            return
        now = time.monotonic()
        self._episode = _Episode(now, most_waiting=len(self._queue))
        self._arm()
        for checkout in self._queue:
            episode.waited(checkout, now)
        self._report(episode, now, over=False)

    def _look_at_the_holders_in(self, seconds: float) -> None:
        self._next_look = asyncio.get_running_loop().call_later(seconds, self._look_at_the_holders)

    def _look_at_the_holders(self) -> None:
        """Name who has had a slot for long. It goes on after :meth:`close`, which waits for them."""
        self._next_look = None
        if not self._held:
            return
        now = time.monotonic()
        left = [checkout.since + REPORT_EVERY_S - now for checkout in self._held]
        not_yet = [seconds for seconds in left if seconds > _TIMER_EARLY_S]
        # Before the log line, which can fail.
        self._look_at_the_holders_in(min([REPORT_EVERY_S, *not_yet]))
        if len(not_yet) == len(left):
            return
        long = self.holders()[: len(left) - len(not_yet)]
        log.warning(
            "db_slots_held",
            holders=[{"who": who, "held_s": round(held_s, 2)} for who, held_s in long[:_USERS_IN_REPORT]],
            held=len(self._held),
            slots=self.size,
            waiting=len(self._queue),
            db_path=str(self._db_path),
        )

    def _report(self, episode: _Episode, now: float, *, over: bool) -> None:
        if episode.longest_s < LONG_WAIT_S and episode.waited_s < LONG_WAITS_S:
            return
        for checkout in self._held:
            episode.used(checkout, now)
        largest = sorted(episode.uses.items(), key=lambda item: item[1].held_s, reverse=True)
        log.warning(
            "db_slots_waited_for",
            longest_wait_s=round(episode.longest_s, 2),
            longest_waiter=str(episode.longest_waiter),
            waits=episode.waits,
            waited_s=round(episode.waited_s, 2),
            most_waiting=episode.most_waiting,
            episode_s=round(now - episode.began, 2),
            over=over,
            slots=self.size,
            held_s=round(sum(use.held_s for use in episode.uses.values()), 2),
            users=[
                {"who": str(asker), "checkouts": use.checkouts, "held_s": round(use.held_s, 2)}
                for asker, use in largest[:_USERS_IN_REPORT]
            ],
            db_path=str(self._db_path),
        )
