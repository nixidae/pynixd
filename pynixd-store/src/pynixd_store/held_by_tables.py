"""The paths a cold tier or a stable substituter holds, in the store database: ``PynixdHeldBy``. nixidae/nixidae#1417.

A store is named by its key (:attr:`Store.held_key`), not its id: the id is local configuration, and the
key names the bucket or cache the answer came from.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Final

if TYPE_CHECKING:
    from collections.abc import Collection

    from .database import Session
    from .local_store_db import LocalStoreDB


UNVOUCHED: Final = "unvouched"
"""A key that names no store: its rows are the paths that pynixd does not answer for, which a build outside the sandbox
made. The cold tier signs none of them. No covering set holds the key, so no row of it lets a path be deleted.
nixidae/nixidae#2360."""


class HeldByTables:
    """A read takes a connection and no transaction: a transaction takes SQLite's write lock, and :meth:`uncovered` can
    read every valid path."""

    def __init__(self, db: LocalStoreDB) -> None:
        self._db = db

    async def record(self, store: str, paths: Collection[str], at: int) -> None:
        if not paths:
            return

        async def write(session: Session) -> None:
            bound = session.sql.codec.path_set(sorted(paths))
            await session.execute(session.sql.held_by.record, {"store": store, "paths": bound, "at": at})

        await self._db.run_write("HeldByTables.record", write)

    async def forget(self, store: str, paths: Collection[str]) -> None:
        if not paths:
            return

        async def write(session: Session) -> None:
            bound = session.sql.codec.path_set(sorted(paths))
            await session.execute(session.sql.held_by.forget, {"store": store, "paths": bound})

        await self._db.run_write("HeldByTables.forget", write)

    async def recorded_of_hashes(self, store: str, bases: Collection[str], before: int) -> set[str]:
        """The paths *store* holds by the record whose store path starts with one of *bases*, recorded before *before*.

        A base is a store path cut after its hash part.
        """
        if not bases:
            return set()
        async with self._db.connection() as session:
            rows = await session.fetchall(
                session.sql.held_by.recorded_of_hashes,
                {"store": store, "bases": session.sql.codec.path_set(sorted(bases)), "before": before},
            )
        return {str(row[0]) for row in rows}

    async def held(self, stores: Collection[str], paths: Collection[str]) -> set[str]:
        """The paths of *paths* that any of *stores* holds."""
        if not stores or not paths:
            return set()
        async with self._db.connection() as session:
            codec = session.sql.codec
            rows = await session.fetchall(
                session.sql.held_by.held,
                {"paths": codec.path_set(sorted(paths)), "stores": codec.path_set(sorted(stores))},
            )
        return {str(row[0]) for row in rows}

    async def uncovered(self, stores: Collection[str], after: int = 0) -> list[tuple[int, str]]:
        """``(id, path)`` of each valid path above row *after* that none of *stores* holds, oldest first."""
        async with self._db.connection() as session:
            rows = await session.fetchall(
                session.sql.held_by.uncovered,
                {"after": after, "stores": session.sql.codec.path_set(sorted(stores))},
            )
        return [(int(row[0]), str(row[1])) for row in rows]

    async def uncovered_of(self, stores: Collection[str], paths: Collection[str]) -> list[str]:
        """The valid paths of *paths* that none of *stores* holds, oldest first."""
        if not paths:
            return []
        async with self._db.connection() as session:
            codec = session.sql.codec
            rows = await session.fetchall(
                session.sql.held_by.uncovered_of,
                {"paths": codec.path_set(sorted(paths)), "stores": codec.path_set(sorted(stores))},
            )
        return [str(row[0]) for row in rows]

    async def newest_row(self) -> int:
        """The id of the path registered last, or 0."""
        async with self._db.connection() as session:
            row = await session.fetchone(session.sql.held_by.newest_row)
        return 0 if row is None or row[0] is None else int(row[0])
