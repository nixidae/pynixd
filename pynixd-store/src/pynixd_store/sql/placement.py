"""The statements over an older pynixd's placement trace: ``PynixdPlacementDecision`` and ``PynixdPlacementCandidate``."""

from __future__ import annotations

from dataclasses import dataclass

from ..db_migrations import PLACEMENT_CANDIDATE_TABLE, PLACEMENT_DECISION_TABLE


@dataclass(frozen=True, slots=True)
class PlacementSql:
    sweep_chunk_end: str
    """``(chunk, cutoff)``: the old rows among the oldest ``chunk``, by id, for ids grow with time.

    The limit is inside: with the age inside too, a table with fewer old rows than the chunk is read to its end.
    dynhetz read 360000 rows every ten minutes, for 32 s."""
    sweep_candidates: str
    sweep_decisions: str


SQLITE = PlacementSql(
    sweep_chunk_end=f"""
SELECT max(id), count(*) FROM (
    SELECT id, decidedAtMs FROM {PLACEMENT_DECISION_TABLE} ORDER BY id LIMIT ?
) WHERE decidedAtMs < ?
""",
    sweep_candidates=f"DELETE FROM {PLACEMENT_CANDIDATE_TABLE} WHERE decisionId <= ?",
    sweep_decisions=f"DELETE FROM {PLACEMENT_DECISION_TABLE} WHERE id <= ?",
)


POSTGRES = PlacementSql(
    sweep_chunk_end=f"""
SELECT max(id), count(*) FROM (
    SELECT id, decidedAtMs FROM {PLACEMENT_DECISION_TABLE} ORDER BY id LIMIT %s
) AS chunk WHERE decidedAtMs < %s
""",
    sweep_candidates=f"DELETE FROM {PLACEMENT_CANDIDATE_TABLE} WHERE decisionId <= %s",
    sweep_decisions=f"DELETE FROM {PLACEMENT_DECISION_TABLE} WHERE id <= %s",
)
