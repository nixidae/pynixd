"""Give builds the CPU that the machine's other work leaves idle (nixidae/nixidae#1544).

A Kubernetes node shares its cores by weight: the builder's pod has the weight of its CPU request, whatever runs in it.
On two cores, builds took 0.77 of a core beside another pod that wanted both and got 0.60. The weight cannot fall to
nothing, because pynixd itself has it too. So :func:`keep` moves ``cpu.max`` of ``builds``: to what the builds use plus
what is idle, and to half when nothing is idle, until the other work has what it wants.
"""

from __future__ import annotations

import os
import time
from collections import deque
from dataclasses import dataclass
from pathlib import Path
from typing import Final

import anyio
import anyio.to_thread
import structlog

from ..developer import Moves, Subsystem, tell, traced
from . import cgroup
from .steer import IDLE_SECONDS, Limit, steer

STAT: Final = Path("/proc/stat")
SAMPLE_SECONDS: Final = 0.1
SPAN_SAMPLES: Final = 5
"""Each move looks at so many samples. The kernel counts idle time in ticks of 10 ms, and in one sample a single tick
reads as a tenth of a core that nobody wants."""
PERIOD_US: Final = 20_000
"""``cpu.max``'s period. The kernel's default of 100 ms stops a build for most of that at a small quota."""
LEAST_CORES: Final = 0.05
"""What builds keep on a machine whose other work wants every core: they go on, and a timeout still sees progress."""
SLACK_CORES: Final = 0.1
SLACK_SHARE: Final = 0.02
"""Builds leave this much idle, of one core or of all, the larger. Without it a full machine and one that waits for more
look the same."""

_log = structlog.get_logger(__name__)


@dataclass(frozen=True, slots=True)
class Cpu:
    """CPU seconds since the boot, and when they were read."""

    at: float
    idle: float
    builds: float


def quota(before: Cpu, now: Cpu, last: float, cores: int, least: float = LEAST_CORES) -> float:
    """The cores that builds may use next, after *last*."""
    span = now.at - before.at
    idle, builds = (now.idle - before.idle) / span, (now.builds - before.builds) / span
    slack = max(SLACK_CORES, SLACK_SHARE * cores)
    # All other work is runnable or served, and no counter tells which. Half each time finds out within some samples.
    # Builds run over a small limit for some milliseconds. Taken as their use, that lifted 0.14 of a core to 1.47.
    used = min(last, builds)
    wanted = used + idle - slack if idle >= slack / 2 else used / 2
    return min(float(cores), max(least, wanted))


def idle_seconds(stat: str) -> float:
    """``idle`` and ``iowait`` of all cores in ``/proc/stat``, which a container sees as the machine does."""
    words = stat.split("\n", 1)[0].split()
    return (int(words[4]) + int(words[5])) / os.sysconf("SC_CLK_TCK")


class CpuYield:
    def __init__(self, builds: Path, least: float = LEAST_CORES) -> None:
        self._builds, self._least = builds, least
        self._cores = os.cpu_count() or 1
        self._last = float(self._cores)
        self._limit = Limit(builds / "cpu.max")
        self._seen = deque([self._read()], maxlen=SPAN_SAMPLES)
        self._moves = Moves()

    def _read(self) -> Cpu:
        used = cgroup.fields((self._builds / "cpu.stat").read_text())["usage_usec"]
        return Cpu(time.monotonic(), idle_seconds(STAT.read_text()), used / 1e6)

    def step(self) -> None:
        now = self._read()
        first, last = self._seen[0], self._last
        self._last = quota(first, now, last, self._cores, self._least)
        if traced(Subsystem.YIELDING) and self._moves.due(self._last):
            span = now.at - first.at
            tell(
                Subsystem.YIELDING,
                "cpu_limit",
                cores=round(self._last, 2),
                cores_before=round(last, 2),
                builds_cores=round((now.builds - first.builds) / span, 2),
                idle_cores=round((now.idle - first.idle) / span, 2),
            )
        self._seen.append(now)
        self._limit.write(f"{int(self._last * PERIOD_US)} {PERIOD_US}")

    def lift(self) -> None:
        self._limit.write("max")


async def keep(least: float = LEAST_CORES) -> None:
    """Move the CPU limit of every build of this process until cancelled; return at once where builds get no cgroup."""
    builds = await anyio.to_thread.run_sync(cgroup.builds)
    if builds is None or not await anyio.Path(builds / "cpu.max").exists():
        _log.warning("cpu_yield_off", reason="no delegated cgroup with a cpu controller")
        return
    limit = await anyio.to_thread.run_sync(CpuYield, builds, least)
    _log.info("cpu_yield_on", cgroup=str(builds))
    await steer(builds, limit.step, limit.lift, SAMPLE_SECONDS, IDLE_SECONDS)
