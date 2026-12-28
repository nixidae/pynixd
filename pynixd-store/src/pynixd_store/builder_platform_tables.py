"""The systems and features each dialling builder registered: ``PynixdBuilderPlatform``.

docs/design/builder-platforms.md. In a store database a write goes through :meth:`LocalStoreDB.transaction`, so the
lease fence covers it: a standby writes nothing.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Mapping, Set

    from .records_db import RecordsDB


class BuilderPlatformTables:
    def __init__(self, db: RecordsDB) -> None:
        self._db = db

    async def record(self, store: str, matrix: Mapping[str, Set[str]], seen_ms: int) -> None:
        """Replace the row of each system of *matrix* for *store*."""
        if not matrix:
            return
        async with self._db.transaction() as session:
            for system, features in sorted(matrix.items()):
                await session.execute(
                    session.sql.builder_platform.record,
                    {"store": store, "system": system, "features": " ".join(sorted(features)), "seen": seen_ms},
                )

    async def seen(self, store: str, seen_ms: int) -> None:
        """*store* is still connected."""
        async with self._db.transaction() as session:
            await session.execute(session.sql.builder_platform.seen, {"store": store, "seen": seen_ms})

    async def recent(self, since_ms: int) -> dict[str, set[str]]:
        """The union of the features of each system seen at or after *since_ms*."""
        async with self._db.connection() as session:
            rows = await session.fetchall(session.sql.builder_platform.recent, {"since": since_ms})
        matrix: dict[str, set[str]] = {}
        for system, features in rows:
            matrix.setdefault(str(system), set()).update(str(features).split())
        return matrix

    async def forget(self, before_ms: int) -> None:
        """Delete the rows last seen before *before_ms*."""
        async with self._db.transaction() as session:
            await session.execute(session.sql.builder_platform.forget, {"before": before_ms})
