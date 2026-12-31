"""A record of each placement decision, as a ``placement`` span under the build's span (``docs/design/placement-spans.md``).

Each decision names every store the scheduler weighed and every store it left
out, with each term of each score, the reason a store was no candidate, and
what each phase of the build was expected to cost there. What the build then
cost is on its ``attempt`` span. nixidae/nixidae#1070.

An older pynixd wrote the decisions to two tables of the store database.
:func:`sweep_the_tables` deletes those rows as they get old.
"""

from __future__ import annotations

import json
import math
import time
from dataclasses import dataclass, field
from enum import StrEnum
from typing import TYPE_CHECKING

import anyio
import structlog
from anyio.lowlevel import checkpoint

from pynixd_store.developer import Subsystem, tell, traced
from pynixd_store.local_store_db import DatabaseError

if TYPE_CHECKING:
    from pynixd_store.build_stats import StoreEstimate
    from pynixd_store.instance_state import InstanceState

    from .allocator import ScoreBreakdown
    from .config import PlacementTraceSettings
    from .tracing import AttributeValue, BuildTrace

log = structlog.get_logger(__name__)


class Outcome(StrEnum):
    ASSIGNED = "assigned"
    WAITING = "waiting"
    FAILED = "failed"
    CANCELLED = "cancelled"


@dataclass
class CandidateTrace:
    """One store as one decision saw it."""

    store_id: str
    rank: int | None = None
    """The position in the final order, 0 first; ``None`` for a store left out."""
    reason: str | None = None
    """Why the store was left out, or a note on a candidate."""
    chosen: bool = False
    roomy: bool | None = None
    """Whether the store had a free build slot; ``None`` where nobody asked."""
    failed_here: int = 0
    breakdown: ScoreBreakdown | None = None
    estimate: StoreEstimate | None = None
    slot_wait_seconds: float | None = None


@dataclass
class PlacementDecision:
    """One decision of :meth:`Scheduler._assign_one` for one build."""

    pass_id: int
    build_id: str
    attempt: int
    drv_path: str
    name: str
    system: str
    shape: str
    queued_ms: int
    expected_build_ms: int | None
    prefer_local: bool = False
    local_can_build: bool = False
    local_slot_full: bool | None = None
    local_wait_seconds: float | None = None
    weights: str = "{}"
    """The ranking settings as JSON: the multiplier behind each score term."""
    outcome: Outcome = Outcome.WAITING
    reason: str | None = None
    chosen_store_id: str | None = None
    candidates: list[CandidateTrace] = field(default_factory=list)
    decided_at_ms: int = field(default_factory=lambda: int(time.time() * 1000))

    @property
    def key(self) -> tuple[Outcome, str | None, str | None]:
        """What a repeat of the decision must change to be told at once."""
        return (self.outcome, self.reason, self.chosen_store_id)


def _ms(seconds: float | None) -> int | None:
    return round(seconds * 1000) if seconds is not None else None


def _number(value: float | None) -> float | None:
    """*value* as JSON can hold it: a store with priority 0 scores minus infinity."""
    return value if value is None or math.isfinite(value) else None


def candidate_fields(candidate: CandidateTrace) -> dict[str, object]:
    """What *candidate* says, without what nobody asked."""
    terms = candidate.breakdown
    estimate = candidate.estimate
    link = estimate.link if estimate is not None else None
    fields: dict[str, object] = {
        "storeId": candidate.store_id,
        "rank": candidate.rank,
        "reason": candidate.reason,
        "chosen": candidate.chosen,
        "roomy": candidate.roomy,
        "failedHere": candidate.failed_here,
        "slotWaitMs": _ms(candidate.slot_wait_seconds),
    }
    if estimate is not None:
        fields |= {
            "inputsBytes": estimate.inputs_bytes,
            "pullBytes": estimate.pull_bytes,
            "buildMs": estimate.build_ms,
            "buildSource": None if estimate.build_source is None else str(estimate.build_source),
            "shipMs": _ms(estimate.ship_seconds),
            "pullMs": _ms(estimate.pull_seconds),
            "totalMs": _ms(estimate.total_seconds(candidate.slot_wait_seconds)),
        }
    if link is not None:
        fields |= {
            "sendBytesPerS": link.send_bytes_per_s,
            "receiveBytesPerS": link.receive_bytes_per_s,
            "dispatchMs": link.dispatch_ms,
        }
    if terms is not None:
        fields |= {
            "cpuUtilization": terms.cpu_utilization,
            "cpuIdlePoints": terms.cpu_idle_points,
            "cpuPsi": terms.cpu_psi,
            "cpuPsiPoints": terms.cpu_psi_points,
            "ioPsi": terms.io_psi,
            "ioPsiPoints": terms.io_psi_points,
            "unmonitoredPoints": terms.unmonitored_points,
            "inFlight": terms.in_flight,
            "concurrencyPoints": terms.concurrency_points,
            "assignedThisPass": terms.assigned_this_pass,
            "herdPoints": terms.herd_points,
            "scorePenalty": terms.score_penalty,
            "loadScore": terms.load_score,
            "threshold": terms.threshold,
            "passed": terms.passed,
            "transferSeconds": terms.transfer_seconds,
            "transferPoints": terms.transfer_points,
            "priority": terms.priority,
            "finalScore": terms.final_score,
        }
    return {
        name: _number(value) if isinstance(value, float) else value
        for name, value in fields.items()
        if value is not None
    }


def span_attributes(decision: PlacementDecision) -> dict[str, AttributeValue]:
    """*decision* as the attributes of its span, beside the build's id and derivation."""
    values: dict[str, AttributeValue | None] = {
        "name": decision.name,
        "system": decision.system,
        "shape": decision.shape,
        "attempt": decision.attempt,
        "pass": decision.pass_id,
        "outcome": str(decision.outcome),
        "reason": decision.reason,
        "store": decision.chosen_store_id,
        "queued_ms": decision.queued_ms,
        "expected_build_ms": decision.expected_build_ms,
        "prefer_local": decision.prefer_local,
        "local_can_build": decision.local_can_build,
        "local_slot_full": decision.local_slot_full,
        "local_wait_ms": _ms(decision.local_wait_seconds),
        "weights": decision.weights,
        # One list and not a span for each store: that is 4.5 times the spans on dynhetz.
        "candidates": json.dumps([candidate_fields(c) for c in decision.candidates], separators=(",", ":")),
    }
    return {f"pynixd.{name}": value for name, value in values.items() if value is not None}


def told(decision: PlacementDecision) -> dict[str, object]:
    """*decision* as one line of the log: the span has each term of each score."""
    return {
        "build_id": decision.build_id,
        "drv": decision.drv_path,
        "attempt": decision.attempt,
        "outcome": str(decision.outcome),
        "reason": decision.reason,
        "store": decision.chosen_store_id,
        "queued_ms": decision.queued_ms,
        "stores": [
            {
                "store": candidate.store_id,
                "rank": candidate.rank,
                "score": round(candidate.breakdown.final_score, 1) if candidate.breakdown is not None else None,
                "roomy": candidate.roomy,
                "reason": candidate.reason,
            }
            for candidate in decision.candidates
        ],
    }


class PlacementTrace:
    """Tells each decision to who reads them."""

    def __init__(self, settings: PlacementTraceSettings) -> None:
        self.settings = settings
        self.collected = False
        """Whether the spans go to a collector. The scheduler sets it when it starts: the exporter starts after this."""

    @property
    def enabled(self) -> bool:
        """Whether anybody reads the decisions, as spans or in the log (``developer.trace``)."""
        return self._sent or traced(Subsystem.SCHEDULING)

    @property
    def _sent(self) -> bool:
        return self.settings.enabled and self.collected

    def due(self, previous: tuple[tuple[object, ...], float] | None, decision: PlacementDecision) -> bool:
        """Whether *decision* differs from *previous*, or repeats it after :attr:`repeat_interval`."""
        if previous is None or decision.outcome is not Outcome.WAITING:
            return True
        key, at = previous
        return key != decision.key or time.monotonic() - at >= self.settings.repeat_interval

    def record(self, decision: PlacementDecision, build: BuildTrace) -> None:
        if traced(Subsystem.SCHEDULING):
            tell(Subsystem.SCHEDULING, "placement", **told(decision))
        if self._sent:
            build.placed(decision)


async def sweep_once(records: InstanceState, settings: PlacementTraceSettings, now_ms: int | None = None) -> int:
    """Delete the decisions in the tables that are older than :attr:`max_age`, chunk by chunk; answer how many."""
    if not records.writable:
        return 0
    now_ms = int(time.time() * 1000) if now_ms is None else now_ms
    cutoff = now_ms - int(settings.max_age * 1000)
    removed = 0
    try:
        while count := await records.placements.sweep_chunk(cutoff, settings.sweep_chunk):
            removed += count
            if count < settings.sweep_chunk:
                break
            # The daemon's own writers get the lock between two chunks.
            await checkpoint()
    except DatabaseError:
        log.warning("placement_trace_sweep_failed", removed=removed, exc_info=True)
    if removed:
        log.debug("placement_trace_swept", removed=removed)
    return removed


async def sweep_the_tables(records: InstanceState, settings: PlacementTraceSettings) -> None:
    """:func:`sweep_once` on each :attr:`sweep_interval`, until cancelled.

    Also when the trace is off, and after the tables are empty: an older pynixd writes rows again, as the other process
    of a hand-over or after a rollback.
    """
    while True:
        await anyio.sleep(settings.sweep_interval)
        await sweep_once(records, settings)
