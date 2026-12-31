"""The ``.links`` entry of each inode, in the store database: ``PynixdLink``. nixidae/nixidae#1937.

An index the collector reads in place of a listing of ``.links``. Every failure here is a missing row, never an
error of the operation that wrote or read it: the collector lists ``.links`` for each inode it finds no row for.
One case differs: the registration of a new path writes its rows itself (:meth:`LinkTables.beside`), and fails
with them.
"""

from __future__ import annotations

from functools import partial
from operator import itemgetter
from typing import TYPE_CHECKING, Final

import structlog
from anyio.to_thread import run_sync

from .database import DatabaseError
from .utils import NIX32_CHARS, nix32_decode, nix32_encode

if TYPE_CHECKING:
    from collections.abc import Callable, Collection, Iterable

    from .database import Row, Session, SyncSession
    from .local_store_db import LocalStoreDB

log = structlog.get_logger(__name__)

_TRANSACTION_ROWS = 1_000
"""Rows per transaction. Each is one place in the queue of the writers, and a collection frees hundreds of thousands of
entries: the others get in between."""

_LOOP_ROWS = 1_000
"""The rows a call converts on the event loop, a few milliseconds. More go to a thread: a collection on dynhetz stalled
the loop 3 s in each conversion (nixidae/nixidae#2151)."""

_LISTING_ENTRIES: Final = 10_000
"""The entries of a listing that :meth:`LinkTables.record_all` holds and asks the database about at once."""

_NAME_LEN = 52
"""A SHA-256 in Nix32: the name of every entry :mod:`optimise` makes."""
_NIX32 = frozenset(NIX32_CHARS)


def _digest(name: str) -> bytes | None:
    if len(name) != _NAME_LEN or not _NIX32.issuperset(name):
        return None
    try:
        return nix32_decode(name)
    except ValueError:
        return None


def _rows(links: Iterable[tuple[int, str]]) -> list[dict[str, object]]:
    """The rows of *links*. A name no optimiser made gets none: only the listing finds that entry.

    By inode: two transactions of PostgreSQL that lock the same rows in another order would end one another."""
    ordered = sorted(links, key=itemgetter(0))
    return [{"inode": inode, "digest": digest} for inode, name in ordered if (digest := _digest(name)) is not None]


def _names(rows: Iterable[Row]) -> dict[int, str]:
    return {int(inode): nix32_encode(bytes(digest)) for inode, digest in rows}


async def _converted[T](count: int, convert: Callable[[], T]) -> T:
    """*convert*'s answer over *count* rows, from a thread past :data:`_LOOP_ROWS`."""
    return convert() if count <= _LOOP_ROWS else await run_sync(convert)


async def _record(session: Session, *, rows: list[dict[str, object]]) -> None:
    await session.executemany(session.sql.links.record, rows)


async def _forget(session: Session, *, rows: list[dict[str, object]]) -> None:
    await session.executemany(session.sql.links.forget, rows)


class LinkTables:
    def __init__(self, db: LocalStoreDB) -> None:
        self._db = db

    @property
    def usable(self) -> bool:
        db = self._db
        return db.active and not db.read_only and db.schema.usable

    async def record(self, links: Collection[tuple[int, str]]) -> None:
        """Each ``(inode, name)`` of an entry a placement created."""
        if not links or not self.usable:
            return
        await self._write(await _converted(len(links), partial(_rows, links)))

    async def beside(self, links: Collection[tuple[int, str]]) -> list[dict[str, object]]:
        """The rows of *links* for the registration of their path, which then waits for the turn to write once.

        It takes a thousand of them. This writes what is more, before it.
        """
        if not links or not self.usable:
            return []
        rows = await _converted(len(links), partial(_rows, links))
        await self._write(rows[:-_TRANSACTION_ROWS])
        return rows[-_TRANSACTION_ROWS:]

    async def _write(self, rows: list[dict[str, object]]) -> None:
        try:
            for start in range(0, len(rows), _TRANSACTION_ROWS):
                await self._db.run_write(
                    "LinkTables.record", partial(_record, rows=rows[start : start + _TRANSACTION_ROWS])
                )
        except DatabaseError:
            log.warning("links_not_recorded", count=len(rows), exc_info=True)

    async def named(self, inodes: Collection[int]) -> dict[int, str]:
        """The entry name of each of *inodes* that has a row."""
        if not inodes or not self.usable:
            return {}
        try:
            sql = self._db.sql
            # Before the connection: nobody who has one waits for anything else.
            bound = await _converted(len(inodes), lambda: sql.codec.integers(sorted(inodes)))
            async with self._db.connection() as session:
                rows = await session.fetchall(session.sql.links.named, {"inodes": bound})
        except DatabaseError:
            log.warning("links_not_read", count=len(inodes), exc_info=True)
            return {}
        return await _converted(len(rows), partial(_names, rows))

    async def forget(self, links: Collection[tuple[int, str]]) -> None:
        """The rows of entries that are gone, or that another inode holds now."""
        if not links or not self.usable:
            return
        rows = await _converted(len(links), partial(_rows, links))
        try:
            for start in range(0, len(rows), _TRANSACTION_ROWS):
                await self._db.run_write(
                    "LinkTables.forget", partial(_forget, rows=rows[start : start + _TRANSACTION_ROWS])
                )
        except DatabaseError:
            log.warning("links_not_forgotten", count=len(links), exc_info=True)

    async def count(self) -> int | None:
        if not self.usable:
            return None
        try:
            async with self._db.connection() as session:
                row = await session.fetchone(session.sql.links.count)
        except DatabaseError:
            log.warning("links_not_counted", exc_info=True)
            return None
        return None if row is None else int(row[0])

    def record_all(self, links: Iterable[tuple[int, str]]) -> None:
        """From a worker thread, a row for each ``(inode, name)`` of a whole listing that has none.

        It asks first and converts only what is missing. On dynhetz 25 of 3.4 million entries had no row, and a pass
        that decoded and wrote them all took 3 minutes, with 28 full collections by Python's memory collector
        (nixidae/nixidae#2169). One dict holds a part of the listing, because the collector counts containers, and an
        object per entry would start it. A row that names an old entry of its inode stays: the reader drops it.
        """
        if not self.usable:
            return
        try:
            with self._db.sync_session(write=True) as session:
                names: dict[int, str] = {}
                for inode, name in links:
                    names[inode] = name
                    if len(names) == _LISTING_ENTRIES:
                        _record_missing(session, names)
                        names = {}
                if names:
                    _record_missing(session, names)
        except DatabaseError:
            log.warning("links_not_backfilled", exc_info=True)


def _record_missing(session: SyncSession, names: dict[int, str]) -> None:
    missing = session.fetchall(session.sql.links.unrecorded, {"inodes": session.sql.codec.integers(names)})
    if rows := _rows((inode, names[inode]) for (inode,) in missing):
        with session.transaction("links_record_all"):
            session.executemany(session.sql.links.record, rows)
