"""The proved hashes of derivations in the store database: ``PynixdDrvHash``. docs/design/derivation-hash-table.md.

A row is true for ever, so nothing depends on when it is written: a registration notes the paths, and the flush loop of
:class:`LocalStoreDB <pynixd_store.local_store_db.LocalStoreDB>` writes them in small transactions. A row that is missing
costs a parse, and so does each error of the database here.

NIX-DEVIATION (#27): Nix keeps these hashes in memory for one connection (`derivation/masked.cc:18`), and then reads each
input again, so it finds one whose file is damaged. pynixd keeps them for as long as the path is valid, and answers for the
text that the path stands for. The build that needs the damaged file fails. A system with 16,894 derivations below it takes
1 ms, not 7 s. To reverse it: a walk of all files that is no slower than one add of a client.
"""

from __future__ import annotations

import json
import time
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
from itertools import batched, islice
from typing import TYPE_CHECKING, Any, Final, NamedTuple

import anyio
import structlog

from . import drv_hash
from .database import DatabaseError

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable, Iterator, Sequence

    from .database import Row, SyncSession
    from .drv_hash import KeptHashes
    from .local_store_db import LocalStoreDB

log = structlog.get_logger(__name__)

_ASKED: Final = 2_000
"""The paths that one read asks about, with no lock held."""
_WRITTEN: Final = 200
"""The rows of one transaction: 1.5 ms with the write lock."""
ROUND_S: Final = 1.0
"""One round of writes starts no transaction after this, so that the last-used times of the next round do not wait long."""
CLOSING_S: Final = 10.0
"""The same for the round of a clean stop, which writes what is left of a large closure."""
_MOST_PENDING: Final = 100_000
"""Twice the largest closure seen. What is left out is written after a later add above it."""
QUESTION_S: Final = 5.0
"""A question that the database does not answer in this time is dropped. The largest one took 1.2 ms."""
_PAUSE_S: Final = 60.0
"""After a question that failed, so that each add of an outage does not wait :data:`QUESTION_S` for itself."""


class Stored(NamedTuple):
    """One row: what the two memos of :mod:`drv_hash` hold of a derivation."""

    hashes: KeptHashes
    deferred: bool


@dataclass(slots=True)
class DrvHashTableStats:
    read: int = 0
    missing: int = 0
    """The paths asked for that had no row."""
    written: int = 0
    failed: int = 0
    """The rounds of writes and the questions that the database refused."""


STATS: Final = DrvHashTableStats()
"""Of all tables of the process, as the memos are."""


class DrvHashTable:
    def __init__(self, db: LocalStoreDB) -> None:
        self._db: LocalStoreDB = db
        self._pending: dict[str, None] = {}
        """In the order of the walks, inputs first. Nix gave out the ids in much the same order, so one transaction changes
        few pages of the table."""
        self._asks_again = 0.0

    @property
    def _writes(self) -> bool:
        return self._reads and not self._db.read_only

    @property
    def _reads(self) -> bool:
        return self._db.active and self._db.schema.usable

    # --- The write ---

    def note(self, paths: Iterable[str]) -> None:
        """Write the rows of *paths* later, from what the memos hold then. Only valid paths get one."""
        if self._writes:
            self._pending.update(dict.fromkeys(islice(paths, max(0, _MOST_PENDING - len(self._pending)))))

    def _done(self, paths: Iterable[str]) -> None:
        for path in paths:
            self._pending.pop(path, None)

    @property
    def pending(self) -> int:
        return len(self._pending)

    async def write(self, seconds: float = ROUND_S, until: float | None = None) -> None:
        """The rows of the noted paths that lack one, in small transactions. No statement starts after *seconds*, but one.

        *until* as in :meth:`Backend.transaction <pynixd_store.database.Backend.transaction>`.
        """
        if not self._pending or not self._writes:
            return
        sql = self._db.sql
        over = time.monotonic() + seconds
        try:
            while self._pending:
                asked = list(islice(self._pending, _ASKED))
                missing = await self._db.fetchall(
                    sql.drv_hash.missing, {"version": drv_hash.VERSION, "paths": sql.codec.path_set(asked)}
                )
                self._done(set(asked).difference(str(path) for _number, path in missing))
                for chunk in batched(missing, _WRITTEN, strict=False):
                    values = [row for number, path in chunk if (row := _row(int(number), str(path))) is not None]
                    if values:
                        async with self._db.transaction("DrvHashTable.write", until) as session:
                            await session.executemany(session.sql.drv_hash.write, values)
                        STATS.written += len(values)
                    self._done(str(path) for _number, path in chunk)
                    if time.monotonic() >= over:
                        return
                if time.monotonic() >= over:
                    return
        except DatabaseError:
            # A path left the set only with its row, or because it gets none. The next round tries again.
            STATS.failed += 1
            log.warning("drv_hash_rows_not_written", pending=len(self._pending), exc_info=True)

    # --- The read ---

    @property
    def asks(self) -> bool:
        return self._reads and time.monotonic() >= self._asks_again

    async def ask(self, paths: Sequence[str]) -> dict[str, Stored]:
        """The rows of *paths*, on a connection of the pool. Any error, and :data:`QUESTION_S`, end in none."""
        if not paths or not self.asks:
            return {}
        try:
            async with self._db.connection() as session:
                # Not around the wait for the connection: a full pool is no failure of the database.
                with anyio.fail_after(QUESTION_S):
                    return self._stored(paths, await session.fetchall(session.sql.drv_hash.find, self._question(paths)))
        except (DatabaseError, TimeoutError) as error:
            self._failed(error)
            return {}

    @contextmanager
    def asking(self) -> Iterator[Callable[[Sequence[str]], dict[str, Stored]]]:
        """:meth:`ask` for a worker thread: a connection of its own, from the first question to the end of the block."""
        session: SyncSession | None = None
        with ExitStack() as stack:

            def ask(paths: Sequence[str]) -> dict[str, Stored]:
                nonlocal session
                if not paths or not self.asks:
                    return {}
                try:
                    if session is None:
                        session = stack.enter_context(self._db.sync_session(answers_within_s=QUESTION_S))
                    return self._stored(paths, session.fetchall(session.sql.drv_hash.find, self._question(paths)))
                except DatabaseError as error:
                    self._failed(error)
                    return {}

            yield ask

    def _question(self, paths: Sequence[str]) -> dict[str, object]:
        return {"version": drv_hash.VERSION, "paths": self._db.sql.codec.path_set(paths)}

    def _stored(self, paths: Sequence[str], rows: list[Row]) -> dict[str, Stored]:
        found: dict[str, Stored] = {}
        for path, deferred, digest, outputs in rows:
            text = bytes(digest).hex()
            try:
                names = json.loads(outputs)
            except ValueError:
                continue
            if not names or not isinstance(names, list) or not all(isinstance(name, str) for name in names):
                continue  # a damaged row
            found[str(path)] = Stored(tuple(part for name in names for part in (name, text)), bool(deferred))
        STATS.read += len(found)
        STATS.missing += len(paths) - len(found)
        return found

    def _failed(self, error: Exception) -> None:
        self._asks_again = time.monotonic() + _PAUSE_S
        STATS.failed += 1
        log.warning("drv_hash_table_failed", error=repr(error), no_questions_for_s=_PAUSE_S)


def _row(number: int, path: str) -> dict[str, Any] | None:  # Any: one value of each column's type
    hashes, deferred = drv_hash.HASHES.peek(path), drv_hash.DEFERRED.peek(path)
    if hashes is None or deferred is None or (digest := _one_digest(hashes)) is None:
        return None
    return {
        "id": number,
        "version": drv_hash.VERSION,
        "deferred": deferred,
        "hash": digest,
        "outputs": json.dumps(hashes[::2]),  # ASCII, so the database takes each name that a `.drv` can hold
    }


def _one_digest(hashes: KeptHashes) -> bytes | None:
    """The hash that all outputs have; ``None`` for two fixed outputs, which registration refuses."""
    digests = set(hashes[1::2])
    return bytes.fromhex(digests.pop()) if len(digests) == 1 else None
