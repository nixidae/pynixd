"""pynixd's placement trace tables in the store database: ``PynixdPlacementDecision`` and ``PynixdPlacementCandidate``.

The scheduler's trace (``pynixd/placement_trace.py``) builds the rows; this
module holds the transactions, and ``sql/placement.py`` the statements. A caller
never holds a connection.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Final, Protocol

if TYPE_CHECKING:
    from collections.abc import Sequence

    from .database import Session
    from .records_db import RecordsDB


WRITES_AT_ONCE: Final = 50
"""How many rows of the trace one transaction writes. The other writers of the store take turns between two."""


class Decision(Protocol):
    """A decision the trace holds: the write sets its row id, and an observation reads it."""

    row_id: int | None


@dataclass(frozen=True, slots=True)
class DecisionWrite:
    """One decision row, and its candidate rows without their leading ``decisionId``."""

    decision: Decision
    row: tuple[object, ...]
    candidates: list[tuple[object, ...]]


@dataclass(frozen=True, slots=True)
class ObservationWrite:
    """The link of a decision to the observation of its build; nothing when the decision has no row."""

    decision: Decision
    observation_id: int


def _set_row_ids(inserted: list[tuple[Decision, int]]) -> None:
    for decision, row_id in inserted:
        decision.row_id = row_id


class PlacementTables:
    def __init__(self, db: RecordsDB) -> None:
        self._db = db

    async def write(self, writes: Sequence[DecisionWrite | ObservationWrite]) -> int:
        """Write *writes* in order, :data:`WRITES_AT_ONCE` in a transaction; answer the decisions written.

        A decision gets its row id when its transaction is committed. A refused transaction raises
        :exc:`DatabaseError`. The ones before it stay, and nothing after it is written.
        """
        return sum(
            [
                await self._write(writes[start : start + WRITES_AT_ONCE])
                for start in range(0, len(writes), WRITES_AT_ONCE)
            ]
        )

    async def _write(self, writes: Sequence[DecisionWrite | ObservationWrite]) -> int:
        async def write(session: Session) -> list[tuple[Decision, int]]:
            inserted: list[tuple[Decision, int]] = []
            here: dict[int, int] = {}
            candidates: list[tuple[object, ...]] = []
            for item in writes:
                if isinstance(item, ObservationWrite):
                    row_id = here.get(id(item.decision), item.decision.row_id)
                    if row_id is not None:
                        await session.execute(session.sql.placement.set_observation, (item.observation_id, row_id))
                    continue
                row_id = here[id(item.decision)] = await session.insert(session.sql.placement.insert_decision, item.row)
                inserted.append((item.decision, row_id))
                candidates += [(row_id, *candidate) for candidate in item.candidates]
            await session.executemany(session.sql.placement.insert_candidate, candidates)
            return inserted

        return len(await self._db.run_write("PlacementTables.write", write, committed=_set_row_ids))

    async def sweep_chunk(self, cutoff_ms: int, chunk: int) -> int:
        """Delete the oldest decisions before *cutoff_ms*, at most *chunk*, with their candidates; answer how many."""

        async def write(session: Session) -> int:
            row = await session.fetchone(session.sql.placement.sweep_chunk_end, (chunk, cutoff_ms))
            if row is None or row[0] is None:
                return 0
            end, count = int(row[0]), int(row[1])
            await session.execute(session.sql.placement.sweep_candidates, (end,))
            await session.execute(session.sql.placement.sweep_decisions, (end,))
            return count

        return await self._db.run_write("PlacementTables.sweep_chunk", write)
