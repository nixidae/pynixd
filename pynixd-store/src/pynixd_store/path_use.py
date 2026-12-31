"""When each path was last used, for the garbage collector (nixidae/nixidae#205, nixidae/nixidae#2497).

:meth:`PathUse.mark` collects in memory what clients and builds name. Each second, or at the thousandth path, a round reads
what those paths need, and puts a statement for each hundred rows on
:meth:`LocalStoreDB.execute_soon <pynixd_store.local_store_db.LocalStoreDB.execute_soon>`.

The times go to a table of pynixd's own. ``ValidPaths.registrationTime`` is read, never written: Nix writes it once at the
registration, and ``nix path-info`` and ``nix-collect-garbage --delete-older-than`` read it as the age of the entry.
"""

from __future__ import annotations

import time
from itertools import batched
from typing import TYPE_CHECKING, Final, Literal

import anyio
import structlog

from .database import DatabaseBusy, DatabaseError
from .soon_writes import MOST

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Iterable

    from .database import Row, Session
    from .local_store_db import LocalStoreDB
    from .store_path import StorePath

log = structlog.get_logger(__name__)

__all__ = ["TOUCH_RESOLUTION_S", "MarkKind", "PathUse"]

TOUCH_RESOLUTION_S: Final = 300
"""How old the time of a used path may get before a round writes it again (:attr:`PathUse.touch_resolution_s`).

A client that builds names the same closure all the time. With a write for each, dynhetz wrote each page of the table
32 times in 25 s: 70 to 90 % of all it wrote to the database."""

_EVERY_S: Final = 1.0
"""From the first used path to its round, and at least from one round to the next. Each round changes pages all over the
table, so more of them write more: 3,000 old paths a second, with a round for each thousand, wrote 126 MB in 15 s."""
_MANY: Final = 1_000
"""So many used paths do not wait for the second, when no round was in the last one."""
_ROWS: Final = 100
"""The rows of one statement. It has the write lock for some milliseconds."""
_OUTDATED_CHUNK: Final = 5_000
"""The paths a round asks about at once."""
_REST: Final = 10
"""The rest after a round, in times of its reads: they take a tenth of one thread at most.

The closure of a system is 4,260 paths, and its read takes 50 to 60 ms on dynhetz."""
_REST_AT_MOST_S: Final = 60.0
"""A read from a cold disk takes seconds, and a collection trusts the times (:mod:`asked` holds a path for 15 minutes)."""
_AFTER_FAILURE_S: Final = 30.0
_LAST_TRIES: Final = 3
_LAST_RETRY_S: Final = 1.0
"""Between the tries of a close, after which no round comes: a server that starts again ends each connection once."""

MarkKind = Literal["runtime", "build"]
"""What a used path brings with it.

``runtime`` is a path that a client names: what it refers to, but nothing behind a derivation, so a derivation that is
copied around does not refresh what it needs to build. ``build`` is a decided build, its derivation and its inputs: all
that they refer to. Both write the same column.
"""


class PathUse:
    """The used paths of a store, until the time of their use is in the table."""

    def __init__(self, db: LocalStoreDB) -> None:
        self._db = db
        self.touch_resolution_s = TOUCH_RESOLUTION_S
        """A round leaves a time that is at most this old. The store lowers it for a short ``gc_max_age``."""
        self.pending: dict[MarkKind, set[str]] = {"runtime": set(), "build": set()}
        """The paths that were named, not what they need: a burst of queries costs an insert into a set for each.

        Texts, because the store and the wire have a class ``StorePath`` each."""
        self._in_round: dict[MarkKind, set[str]] = {}
        self._first = anyio.Event()
        self._first_at = 0.0
        self._many = anyio.Event()

    @property
    def waiting(self) -> int:
        """The paths whose time is not in the table, those of a round that runs included."""
        return sum(map(len, [*self.pending.values(), *self._in_round.values()]))

    def mark(self, paths: Iterable[StorePath | str], kind: MarkKind) -> None:
        """Something used each of *paths* just now."""
        self.pending[kind].update(str(path) for path in paths)
        self._ring()

    def _ring(self) -> None:
        if pending := sum(map(len, self.pending.values())):
            if not self._first.is_set():
                self._first_at = time.monotonic()
                self._first.set()
            if pending >= _MANY:
                self._many.set()

    async def run(self) -> None:
        """The loop of the store. With no used path it has no timer and no work."""
        while True:
            await self._first.wait()
            with anyio.move_on_after(max(self._first_at + _EVERY_S - time.monotonic(), 0.0)):
                await self._many.wait()
            self._first, self._many = anyio.Event(), anyio.Event()
            read_s = await self._round(self._db.soon.empty)
            self._ring()
            rest = _AFTER_FAILURE_S if read_s is None else max(_EVERY_S, min(_REST * read_s, _REST_AT_MOST_S))
            await anyio.sleep(rest)

    async def write(self, until: float) -> None:
        """Write all that is pending now, in the caller's task. For the close: no loop of the store may run beside it.

        No write waits after *until*, on the clock of :func:`time.monotonic`. What is not written then stays.
        """
        soon = self._db.soon

        async def drain() -> None:
            await soon.drain(until)

        try:
            await drain()
        except DatabaseBusy:
            log.warning("path_use_not_written", exc_info=True)
            return
        for _ in range(_LAST_TRIES):
            if await self._round(drain) is not None or time.monotonic() + _LAST_RETRY_S >= until:
                return
            await anyio.sleep(_LAST_RETRY_S)

    async def _round(self, out: Callable[[], Awaitable[None]]) -> float | None:
        """Write what is pending, and wait for it with *out*.

        The seconds of its reads, or ``None`` when something was not written. Then all of its paths are pending again: a
        dependency with an old time would take each path above it along, and the next round writes only what is too old.
        """
        if not any(self.pending.values()):
            return 0.0
        # Out of the sets at the start: a path that becomes valid after the reads, and is used again, has its next round.
        seeds = self._in_round = self.pending
        self.pending = {"runtime": set(), "build": set()}
        read_s = None
        try:
            read_s = await self._write_times(seeds, out)
        finally:
            self._in_round = {}
            if read_s is None:
                for kind, paths in seeds.items():
                    self.pending[kind] |= paths
        return read_s

    async def _write_times(self, seeds: dict[MarkKind, set[str]], out: Callable[[], Awaitable[None]]) -> float | None:
        db, sql = self._db, self._db.sql
        dropped = db.soon.dropped
        try:
            async with db.connection() as session:
                began = time.monotonic()
                rows = await self._outdated(session, seeds)
                read_s = time.monotonic() - began
            # In the order of the table, so one statement changes few pages and no other changes them again. By path, which
            # is random there, five minutes on dynhetz wrote 5,784 pages, not 3,143.
            rows.sort(key=lambda row: (row[1] is None, row[1] or 0, row[0]))
            for statements in batched(batched(rows, _ROWS, strict=False), MOST, strict=False):
                for chunk in statements:
                    paths = sql.codec.path_set([str(row[0]) for row in chunk])
                    db.execute_soon(sql.path_access.touch, (paths,), name="PathUse")
                await out()
        except DatabaseError:
            log.warning("path_use_not_written", exc_info=True)
            return None
        if db.soon.dropped != dropped:
            return None
        log.debug(
            "path_use_written",
            runtime=len(seeds["runtime"]),
            build=len(seeds["build"]),
            rows=len(rows),
            read_ms=round(read_s * 1000, 1),
        )
        return read_s

    async def _outdated(self, session: Session, seeds: dict[MarkKind, set[str]]) -> list[Row]:
        """Each path that *seeds* bring, and whose time is too old, with its place in the table."""
        sql = self._db.sql
        walks: dict[MarkKind, str] = {
            "runtime": sql.path_access.runtime_closure,
            "build": sql.path_access.build_closure,
        }
        used: set[str] = set()
        for kind, paths in seeds.items():
            if paths:
                used.update(
                    str(row[0]) for row in await session.fetchall(walks[kind], (sql.codec.path_set(sorted(paths)),))
                )
        rows: list[Row] = []
        for asked in batched(sorted(used), _OUTDATED_CHUNK, strict=False):
            rows += await session.fetchall(
                sql.path_access.outdated, (sql.codec.path_set(asked), self.touch_resolution_s)
            )
        return rows
