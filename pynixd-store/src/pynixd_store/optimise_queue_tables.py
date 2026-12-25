"""The valid paths the deferred optimise pass has still to link: ``PynixdOptimiseQueue``.

A registration writes the rows in its own transaction (:meth:`NixTables.register_valid_paths
<pynixd_store.nix_tables.NixTables.register_valid_paths>`). :mod:`deferred_optimise` reads and deletes them.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Collection

    from .local_store_db import LocalStoreDB


class OptimiseQueueTables:
    def __init__(self, db: LocalStoreDB) -> None:
        self._db = db

    @property
    def usable(self) -> bool:
        db = self._db
        return db.active and not db.read_only and db.schema.usable

    async def pending(self, limit: int = 1000) -> list[str]:
        """The queued paths, oldest first."""
        async with self._db.connection() as session:
            rows = await session.fetchall(session.sql.optimise_queue.pending, {"limit": limit})
        return [str(row[0]) for row in rows]

    async def done(self, paths: Collection[str]) -> None:
        if not paths:
            return
        async with self._db.transaction() as session:
            await session.executemany(session.sql.optimise_queue.done, [{"path": path} for path in paths])
