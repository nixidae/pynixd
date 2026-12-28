"""What the collector does now and did last, for the ``gc`` section of ``pynixd state``.

A pass over a big store runs for minutes. The collector writes its phase and
counts here as it goes, so an operator can tell a slow pass from a stuck one
(nixidae/nixidae#2016).
"""

from __future__ import annotations

import time
from contextlib import contextmanager
from dataclasses import dataclass, field
from enum import StrEnum
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Iterator


class GCPhase(StrEnum):
    """Where a pass is."""

    PLANNING = "planning"
    """It reads the roots and the store database."""
    MEASURING = "measuring"
    """It counts what the first planned paths free, up to the target."""
    VERIFYING = "verifying"
    """It asks the cold tier whether it still holds those paths."""
    DELETING = "deleting"
    PLUGIN_STATE = "plugin-state"


@dataclass(eq=False, slots=True)
class GCRun:
    """One run of the collector, updated as it goes. Times are :func:`time.monotonic`."""

    action: str
    started: float = field(default_factory=time.monotonic)
    phase: GCPhase = GCPhase.PLANNING
    phase_since: float = field(default_factory=time.monotonic)
    droppable: int | None = None
    """Paths the last plan may delete; ``None`` before a plan."""
    batch: int | None = None
    """Paths this pass deletes."""
    batch_done: int = 0
    paths: int = 0
    """Paths the run deleted, over all its passes."""
    bytes: int = 0
    """Bytes of those paths as the store counts each delete."""
    spent: dict[GCPhase, float] = field(default_factory=dict)
    """The seconds of each phase of this pass that ended."""

    def enter(self, phase: GCPhase) -> None:
        now = time.monotonic()
        # A run is one pass after the other, and each begins with a plan.
        self.spent = {} if phase is GCPhase.PLANNING else self.spent | {self.phase: now - self.phase_since}
        self.phase = phase
        self.phase_since = now

    def seconds(self) -> dict[str, float]:
        """The seconds of each phase of this pass, the one it is in included."""
        spent = self.spent | {self.phase: time.monotonic() - self.phase_since}
        return {phase.value: round(seconds, 1) for phase, seconds in spent.items()}

    def start_batch(self, paths: int) -> None:
        self.batch = paths
        self.batch_done = 0
        self.enter(GCPhase.DELETING)

    def deleted(self, freed: int) -> None:
        """Count one deleted path."""
        self.batch_done += 1
        self.paths += 1
        self.bytes += freed


@dataclass(frozen=True, slots=True)
class GCEnded:
    """The last run that deleted, or tried to."""

    ended: float
    seconds: float
    paths: int
    bytes: int
    error: str | None


@dataclass(frozen=True, slots=True)
class GCUsage:
    """A reading of what holds the store's paths: its file system, or its bucket."""

    used: int
    total: int
    at: float


@dataclass(frozen=True, slots=True)
class GCRecent:
    """The dead paths that kept the last run over its target: used too short a time ago (``gc_min_life``)."""

    paths: int
    bytes: int


class GCActivity:
    """The runs in progress, the last one that ended, and the last usage reading."""

    def __init__(self) -> None:
        self.running: list[GCRun] = []
        self.last: GCEnded | None = None
        self.usage: GCUsage | None = None
        self.recent: GCRecent | None = None
        """``None`` when the last run with a target reached it, or stopped for another reason."""

    def measured(self, usage: tuple[int, int] | None) -> None:
        """Keep a reading; an unknown one keeps the reading before it."""
        if usage is not None:
            self.usage = GCUsage(used=usage[0], total=usage[1], at=time.monotonic())

    @contextmanager
    def run(self, action: str, *, deletes: bool) -> Iterator[GCRun]:
        """Show a run while the body runs. One that *deletes* becomes :attr:`last`, however it ends."""
        run = GCRun(action)
        self.running.append(run)
        error: str | None = None
        try:
            yield run
        except BaseException as exc:
            error = f"{type(exc).__name__}: {exc}"
            raise
        finally:
            self.running.remove(run)
            if deletes:
                now = time.monotonic()
                self.last = GCEnded(ended=now, seconds=now - run.started, paths=run.paths, bytes=run.bytes, error=error)
