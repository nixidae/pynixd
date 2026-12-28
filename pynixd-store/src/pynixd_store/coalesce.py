"""One read at a time that answers everyone who asked before it began.

A build with a large graph starts a goal per node, and each asks the database about one path. As a query each, 1464 of
them queued for eight connections, and a client's own read behind them took 6.5 s (nixidae/nixidae#2281).
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from typing import TYPE_CHECKING

import anyio

from .background import task_name
from .parts import Kind, Part, tell

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Mapping

__all__ = ["CoalescedReads"]


@dataclass(slots=True, eq=False)
class _Ask[K, V]:
    key: K
    turn: anyio.Event = field(default_factory=anyio.Event)
    """Set when the ask has its answer, or when it is this one's turn to read for all that wait."""
    answered: bool = False
    left: bool = False
    """Its caller was cancelled, maybe while a read for it ran. A turn that went to it would end every later lookup."""
    answer: V | None = None
    error: Exception | None = None


class CoalescedReads[K, V]:
    """Lookups of one key each, over *read*, which answers many keys at once and leaves out what it does not find.

    A lookup never joins a read that has begun, so its answer is never older than its question: a caller that roots a
    path and then asks whether it is valid depends on that order. No task of its own: the first that waits reads for
    the others, and hands the turn on when it ends or is cancelled.
    """

    def __init__(self, read: Callable[[list[K]], Awaitable[Mapping[K, V]]]) -> None:
        self._read = read
        self._name = task_name(read)
        self._waiting: list[_Ask[K, V]] = []
        self._reading = False

    async def get(self, key: K) -> V | None:
        """What *read* answers for *key*, or ``None``. An error of the read reaches everyone it was for."""
        ask = _Ask[K, V](key)
        self._waiting.append(ask)
        if self._reading:
            asked = time.monotonic()
            try:
                await ask.turn.wait()
            except BaseException as error:
                ask.left = True
                if ask in self._waiting:
                    self._waiting.remove(ask)
                    if ask.turn.is_set():
                        self._hand_on()
                self._tell(asked, type(error).__name__)
                raise
            self._tell(asked)
        if not ask.answered:
            await self._read_for_all(ask)
        if ask.error is not None:
            raise ask.error
        return ask.answer

    def _tell(self, asked: float, error: str | None = None) -> None:
        waited = time.monotonic() - asked
        tell(Part(self._name, waited, {Kind.SHARED_READ: waited}, error=error))

    async def _read_for_all(self, reader: _Ask[K, V]) -> None:
        self._reading = True
        asks, self._waiting = self._waiting, []
        try:
            found = await self._read(list(dict.fromkeys(ask.key for ask in asks)))
        except Exception as error:  # noqa: BLE001 -- each caller raises it
            for ask in asks:
                ask.error = error
        except BaseException:
            # Only this caller was cancelled. The others keep their places, before whoever came since.
            self._waiting = [ask for ask in asks if ask is not reader and not ask.left] + self._waiting
            self._hand_on()
            raise
        else:
            for ask in asks:
                ask.answer = found.get(ask.key)
        for ask in asks:
            ask.answered = True
            ask.turn.set()
        self._hand_on()

    def _hand_on(self) -> None:
        self._reading = bool(self._waiting)
        if self._waiting:
            self._waiting[0].turn.set()
