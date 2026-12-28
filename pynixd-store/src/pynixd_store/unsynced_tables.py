"""The valid paths whose files may not be on the disk yet: ``PynixdUnsynced``. docs/design/unsynced-paths.md.

A registration writes the rows in its own transaction (:meth:`NixTables.register_valid_paths
<pynixd_store.nix_tables.NixTables.register_valid_paths>`). :mod:`background_sync` deletes them after a ``syncfs``.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Final

if TYPE_CHECKING:
    from .local_store_db import LocalStoreDB


_BATCH: Final = 500


class UnsyncedTables:
    def __init__(self, db: LocalStoreDB) -> None:
        self._db = db

    @property
    def usable(self) -> bool:
        """``False`` after a schema step that failed, as on a full disk: the store then serves without the table."""
        db = self._db
        return db.active and not db.read_only and db.schema.usable

    async def newest(self) -> int | None:
        """The number of the newest row, for :meth:`synced`; ``None`` for no row."""
        row = await self._db.fetchone(self._db.sql.unsynced.newest)
        return None if row is None or row[0] is None else int(row[0])

    async def paths(self, since: int | None = None) -> list[str]:
        """The valid paths with a row, and those registered at or after *since* (Unix seconds); the newest first."""
        if not self.usable:
            return []
        sql = self._db.sql.unsynced
        rows = await (
            self._db.fetchall(sql.paths) if since is None else self._db.fetchall(sql.paths_since, {"since": since})
        )
        return [str(row[0]) for row in rows]

    async def count(self) -> int:
        row = await self._db.fetchone(self._db.sql.unsynced.count)
        return 0 if row is None else int(row[0])

    async def synced(self, newest: int) -> None:
        """Delete the rows up to *newest*, which :meth:`newest` answered before the ``syncfs`` that covers them.

        In small transactions: SQLite has one writer, so one large delete would hold up each registration behind it.
        """
        deleted = _BATCH
        while deleted == _BATCH:
            async with self._db.transaction() as session:
                deleted = await session.execute(session.sql.unsynced.synced, {"seq": newest, "limit": _BATCH})

    async def blocked(self) -> bool:
        """Whether no step may delete a row: files were lost, or could not be checked, until a start that is alone."""
        return await self._db.fetchone(self._db.sql.unsynced.blocked) is not None

    async def block(self) -> None:
        async with self._db.transaction() as session:
            await session.execute(session.sql.unsynced.block)

    async def unblock(self) -> None:
        async with self._db.transaction() as session:
            await session.execute(session.sql.unsynced.unblock)
