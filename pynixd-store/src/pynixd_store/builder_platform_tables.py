"""The systems and features each dialling builder registered: ``PynixdBuilderPlatform``.

docs/design/builder-platforms.md. In a store database each write is a transaction, so the lease fence covers it: a
standby writes nothing.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Final

if TYPE_CHECKING:
    from collections.abc import Mapping, Set

    from .records_db import RecordsDB


NO_NODE: Final = ""
"""The node column of a builder that names none. ``NULL`` is a row of a pynixd before the column, which
:meth:`BuilderPlatformTables.recent` skips: such a row cannot say whether its builder was a pod that another of its
node replaced, and a build would wait for it until ``remember_platforms`` passes (seven days by default)."""


@dataclass(slots=True)
class RememberedBuilder:
    matrix: dict[str, set[str]]
    """Each system, and its features."""
    node: str | None
    """The node the builder registered from; ``None`` for none, and for a row of a pynixd that kept no node."""


class BuilderPlatformTables:
    def __init__(self, db: RecordsDB) -> None:
        self._db = db

    async def record(self, store: str, matrix: Mapping[str, Set[str]], seen_ms: int, node: str | None = None) -> None:
        """Replace the row of each system of *matrix* for *store*, which registered from *node*."""
        if not matrix:
            return
        await self._db.executemany(
            self._db.sql.builder_platform.record,
            [
                {
                    "store": store,
                    "system": system,
                    "features": " ".join(sorted(features)),
                    "node": node or NO_NODE,
                    "seen": seen_ms,
                }
                for system, features in sorted(matrix.items())
            ],
        )

    async def seen(self, store: str, seen_ms: int) -> None:
        """*store* is still connected."""
        await self._db.execute(self._db.sql.builder_platform.seen, {"store": store, "seen": seen_ms})

    async def recent(self, since_ms: int) -> dict[str, RememberedBuilder]:
        """Each builder of the rows seen at or after *since_ms* that name a node or :data:`NO_NODE`, by store id, the one
        seen last at the end; the node of its row seen last."""
        async with self._db.connection() as session:
            rows = await session.fetchall(session.sql.builder_platform.recent, {"since": since_ms})
        builders: dict[str, RememberedBuilder] = {}
        for store, system, features, node in rows:
            builder = builders.pop(str(store), None) or RememberedBuilder({}, None)
            builder.matrix[str(system)] = set(str(features).split())
            builder.node = None if node == NO_NODE else str(node)
            builders[str(store)] = builder
        return builders

    async def forget(self, before_ms: int) -> None:
        """Delete the rows last seen before *before_ms*."""
        await self._db.execute(self._db.sql.builder_platform.forget, {"before": before_ms})
