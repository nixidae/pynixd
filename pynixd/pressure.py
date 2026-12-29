"""The build limit of a store, moved by the pressure of its host. Issue #98.

The pool size of a store is a ceiling, and it can be high. What the host can
take now is lower, and it changes: a link step takes 20 GiB, a test suite
none. The limit follows it the way TCP follows a link: slow start doubles it
until the first sign of pressure, a fall cuts it by :attr:`decrease_factor`, and
each quiet interval after that doubles it again up to half the limit before the
fall, then adds :attr:`increase_step`.

A rise needs demand: every slot in use at the sample, or a build that waited
for the limit since the last one. Most builds on dynhetz end within a sample, so
the count at the sample alone missed the demand. After one 24 GiB build, the
limit stayed under 10 for 18 minutes while 93 builds waited
(nixidae/nixidae#2370).

The limit gates the start of a build only. A running build is never stopped,
and transfers and reads never wait for it: they add no build to the host.
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum
from typing import TYPE_CHECKING, Final

import structlog

from . import metrics

if TYPE_CHECKING:
    from .config import PressureSettings
    from .psi import SystemHealth

log = structlog.get_logger(__name__)


SILENCE_KEEPS_LIMIT: Final = 60.0
"""Seconds without a sample that a limit outlives. A pause of 5.6 s in central silenced every builder at once, and with
the ceiling back each got a dozen builds in the memory that held one (nixidae/nixidae#1544)."""


class LimitReason(StrEnum):
    """Why the limit has its value now."""

    unmonitored = "unmonitored"
    """No sample says anything; the limit is the ceiling."""
    slow_start = "slow_start"
    steady = "steady"
    memory_pressure = "memory_pressure"
    io_pressure = "io_pressure"
    low_memory = "low_memory"
    cpu_pressure = "cpu_pressure"
    load = "load"


@dataclass
class BuildLimit:
    """How many builds a store may run now."""

    store_id: str
    ceiling: int
    settings: PressureSettings
    limit: int = 0
    reason: LimitReason = LimitReason.unmonitored
    slow_start: bool = True
    sampled_at: float | None = None
    _next_fall: float = 0.0
    _next_rise: float = 0.0
    _recover_to: int = 0
    """Up to this limit a rise after a fall doubles: half the limit before the fall."""
    _waited: bool = False

    def __post_init__(self) -> None:
        self.limit = self.ceiling

    def has_room(self, running: int, in_lane: int = 0) -> bool:
        """Whether a build may start next to *running* builds of this store, *in_lane* of them in its lane.

        Those count against the ceiling alone: it is what the store declares, and its connections for builds.
        """
        return running - in_lane < self.limit and running < self.ceiling

    @property
    def strained(self) -> bool:
        """Whether the memory or the disk of the host holds the limit down: one more build slows those that run."""
        return self.reason in {LimitReason.memory_pressure, LimitReason.io_pressure, LimitReason.low_memory}

    def note_waiting(self) -> None:
        """A build waits for this limit: the next sample counts it as demand, whatever runs then."""
        self._waited = True

    def observe(self, health: SystemHealth | None, running: int, now: float) -> bool:
        """Move the limit for one sample. Answers whether it rose."""
        lately = self.sampled_at is not None and now - self.sampled_at < SILENCE_KEEPS_LIMIT
        if lately and self.settings.enabled and (health is None or not health.has_signal):
            return False
        if not self.settings.enabled or health is None or not health.has_signal:
            rose = self.limit < self.ceiling
            self._set(self.ceiling, LimitReason.unmonitored)
            self.sampled_at = None
            return rose
        if self.reason == LimitReason.unmonitored:
            self._set(self._initial(health), LimitReason.slow_start)
            self.slow_start = True
            self._next_rise = now + self.settings.settle
        self.sampled_at = now

        wanted = running >= self.limit or self._waited
        self._waited = False
        verdict, falls = self._verdict(health)
        if falls and now >= self._next_fall:
            cut = int(min(self.limit, max(running, 1)) * self.settings.decrease_factor)
            self._recover_to = self.limit // 2
            self._set(max(1, cut), verdict)
            self.slow_start = False
            self._next_fall = self._next_rise = now + self.settings.settle
            return False
        if verdict is not LimitReason.steady:
            self.reason = verdict
            return False

        self.reason = LimitReason.slow_start if self.slow_start else LimitReason.steady
        if not wanted or self.limit >= self.ceiling or now < self._next_rise:
            return False
        doubled = self.limit * 2
        grown = (
            doubled
            if self.slow_start
            else max(self.limit + self.settings.increase_step, min(doubled, self._recover_to))
        )
        self._set(min(self.ceiling, grown), self.reason)
        self._next_rise = now + self.settings.settle
        return True

    def _initial(self, health: SystemHealth) -> int:
        start = self.settings.initial_limit
        if start is None:
            start = int(health.cores) if health.cores else 1
        return max(1, min(self.ceiling, start))

    def _verdict(self, health: SystemHealth) -> tuple[LimitReason, bool]:
        """The reason, and whether it lowers the limit. ``steady`` lets it rise."""
        s = self.settings
        psi = health.psi
        mem = health.room
        min_kb = s.min_available_memory_mb * 1024
        memory_full = (
            health.memory_full or 0.0
            if mem is None or mem.mem_available < s.memory_full_below_available * mem.mem_total
            else 0.0
        )
        io_full = health.io_full or 0.0
        if memory_full >= s.memory_full_high:
            return LimitReason.memory_pressure, True
        if io_full >= s.io_full_high:
            return LimitReason.io_pressure, True
        if mem is not None and mem.mem_available < min_kb:
            return LimitReason.low_memory, True
        if memory_full > s.memory_full_low:
            return LimitReason.memory_pressure, False
        if io_full > s.io_full_low:
            return LimitReason.io_pressure, False
        if mem is not None and mem.mem_available < 2 * min_kb:
            return LimitReason.low_memory, False
        if psi is not None and psi.cpu.some_avg10 >= s.cpu_some_high:
            return LimitReason.cpu_pressure, False
        if (
            psi is None
            and health.load1 is not None
            and health.cores
            and health.load1 / health.cores >= s.load_per_core_high
        ):
            return LimitReason.load, False
        return LimitReason.steady, False

    def _set(self, limit: int, reason: LimitReason) -> None:
        if limit != self.limit:
            direction = "up" if limit > self.limit else "down"
            log.info(
                "build_limit_changed",
                store_id=self.store_id,
                limit=limit,
                was=self.limit,
                reason=str(reason),
            )
            metrics.BUILD_LIMIT_CHANGES.labels(store_id=self.store_id, direction=direction, reason=str(reason)).inc()
        self.limit = limit
        self.reason = reason
