"""Writes that nobody waits for: they run while no other write of the store runs or waits (nixidae/nixidae#2497).

The use of a path (:mod:`path_use`) is worth a write, and not the time of a client that registers a path.
"""

from __future__ import annotations

import time
from collections import deque
from typing import TYPE_CHECKING, Final, NamedTuple

import anyio
import structlog

from .database import DatabaseBusy, DatabaseError

if TYPE_CHECKING:
    from .database import Params
    from .local_store_db import LocalStoreDB

log = structlog.get_logger(__name__)

__all__ = ["ASIDE_S", "MOST", "SoonWrites"]

ASIDE_S: Final = 5.0
"""How long a statement lets the other writes go first, from the time it was put in: a store that never rests writes it too."""
MOST: Final = 1_000
"""The statements that wait at most. One more is dropped."""
_AGAIN_S: Final = 1.0
"""Between two tries, when somebody else has the database for longer than a write waits for it."""
_LOG_EVERY_S: Final = 60.0


class _Statement(NamedTuple):
    name: str
    sql: str
    params: Params
    aside_until: float
    """From then on it waits as any other write."""


class SoonWrites:
    """The statements of :meth:`LocalStoreDB.execute_soon <pynixd_store.local_store_db.LocalStoreDB.execute_soon>`, in
    their order, each in a transaction of its own.

    One task runs them, one at a time, so an ordinary write waits for one of them at most.
    """

    def __init__(self, db: LocalStoreDB) -> None:
        self._db = db
        self._queue: deque[_Statement] = deque()
        self._put = anyio.Event()
        self._emptied = anyio.Event()
        self._log_from = 0.0
        self.dropped = 0
        """The statements that the database refused, and those that found the queue full."""

    @property
    def waiting(self) -> int:
        return len(self._queue)

    def put(self, name: str, sql: str, params: Params) -> None:
        if len(self._queue) >= MOST:
            self._drop(name, f"{MOST} statements wait")
            return
        if not self._queue:
            self._emptied = anyio.Event()
        self._queue.append(_Statement(name, sql, params, time.monotonic() + ASIDE_S))
        self._put.set()

    async def empty(self) -> None:
        """Wait until each statement has run or was dropped. It does not make them faster."""
        if self._queue:
            await self._emptied.wait()

    async def run(self) -> None:
        """The loop of the store."""
        while True:
            while self._queue:
                # A database that is a server has many writers, and no turn to wait for.
                if (writers := self._db.queues.get("write")) is not None:
                    await writers.idle(self._queue[0].aside_until)
                try:
                    await self._write_first()
                except DatabaseBusy:
                    # Nothing else can write either, and the log names who has the lock.
                    await anyio.sleep(_AGAIN_S)
            self._put = anyio.Event()
            await self._put.wait()

    async def drain(self, until: float) -> None:
        """Run all of them in the caller's task, as ordinary writes. For the close: :meth:`run` must not run beside it.

        :exc:`DatabaseBusy` at *until*, on the clock of :func:`time.monotonic`: what is left stays.
        """
        while self._queue:
            await self._write_first(until)

    async def _write_first(self, until: float | None = None) -> None:
        first = self._queue[0]

        def leaves(_changed: int = 0) -> None:
            # On PostgreSQL the connection can fail after the COMMIT, when the statement has left already.
            if self._queue and self._queue[0] is first:
                self._queue.popleft()
                if not self._queue:
                    self._emptied.set()

        try:
            # It leaves in `committed`: a `Task.cancel()` during the write raises after the COMMIT, and `drain` must not run it
            # a second time. On PostgreSQL such a cancellation can hide the COMMIT, and it does run twice.
            await self._db.run_write(
                first.name, lambda session: session.execute(first.sql, first.params), until, leaves
            )
        except DatabaseBusy:
            raise
        except DatabaseError as error:
            if self._queue and self._queue[0] is first:
                self._drop(first.name, str(error))
                leaves()

    def _drop(self, name: str, error: str) -> None:
        self.dropped += 1
        now = time.monotonic()
        if now >= self._log_from:
            self._log_from = now + _LOG_EVERY_S
            log.warning("db_soon_dropped", writer=name, error=error, dropped=self.dropped)
