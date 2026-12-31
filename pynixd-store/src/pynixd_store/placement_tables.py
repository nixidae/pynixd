"""The two tables of an older pynixd's placement trace: ``PynixdPlacementDecision`` and ``PynixdPlacementCandidate``.

This pynixd sends its decisions to a trace collector (``pynixd/placement_trace.py``), and only deletes the rows that
are there. A schema step that an older pynixd cannot read drops the tables: ``docs/design/placement-spans.md``.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from .database import Session
    from .records_db import RecordsDB


class PlacementTables:
    def __init__(self, db: RecordsDB) -> None:
        self._db = db

    async def sweep_chunk(self, cutoff_ms: int, chunk: int) -> int:
        """Delete the oldest decisions before *cutoff_ms*, at most *chunk*, with their candidates; answer how many."""
        async with self._db.connection() as reader:
            row = await reader.fetchone(reader.sql.placement.sweep_chunk_end, (chunk, cutoff_ms))
        if row is None or row[0] is None:
            return 0
        end, count = int(row[0]), int(row[1])

        async def write(session: Session) -> None:
            await session.execute(session.sql.placement.sweep_candidates, (end,))
            await session.execute(session.sql.placement.sweep_decisions, (end,))

        await self._db.run_write("PlacementTables.sweep_chunk", write)
        return count
