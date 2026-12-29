"""What a build pod asks the scheduler for, and the cores its build gets, from the build's history.

The cores are a cap: a build that cannot use them leaves them idle, and Kubernetes lends idle CPU to a pod
past its request. The memory request belongs to those cores (:meth:`MemoryModel.peak`), as the memory of a build
grows with ``-j``. The CPU request is what the build used, which is less than the cores it may use: the
scheduler then packs pods by their real load. The request is also the container's CPU weight, so a :attr:`cpu_share`
below 1 overbooks the nodes with builds and puts them behind the services on a busy node.
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from enum import StrEnum
from typing import TYPE_CHECKING, Final

if TYPE_CHECKING:
    from pynixd_store.memory_model import MemoryModel

MIN_CPU_MILLIS: Final = 100
MIN_MEMORY_BYTES: Final = 128 * 2**20
"""The sandbox container's runner and helper, which its cgroup counts with the build."""
GROWTH: Final = 2
"""What takes a build that was killed for memory next has this many times what it was killed at: a larger pod, or a
machine with that much free."""


def most_growth(held_bytes: int, most_memory: int | None = None) -> int:
    """What a build that was killed while it held *held_bytes* may take next: no more than *most_memory*, its own limit."""
    wanted = GROWTH * held_bytes
    return wanted if most_memory is None else min(wanted, most_memory)


LIMIT_HEADROOM: Final = 1.25
"""A pod with a limit asks for this much of what the runner and the build hold. Close to its limit a build does not
end, it reads its own binaries from disk again and again: GNU hello in 160 MiB took 160 s until the OOM kill,
and 20 s in 320 MiB."""


class SizeSource(StrEnum):
    HISTORY = "history"
    TEMPLATE = "template"
    """No history, or no node took the history's request: the template's own requests."""


@dataclass(frozen=True, slots=True)
class PodSize:
    cores: int
    """The build's ``NIX_BUILD_CORES``."""
    cpu_millis: int | None
    """The CPU request; ``None`` keeps the template's."""
    memory_bytes: int | None
    """The memory request; ``None`` keeps the template's."""
    cpu_source: SizeSource
    memory_source: SizeSource
    limited: bool = False
    """The memory request is the container's limit too."""


def size_pod(
    *,
    cores: int,
    memory_bytes: int | None,
    model: MemoryModel | None,
    cores_used: float | None,
    ceilings: tuple[int | None, ...] = (),
    unplaced: bool = False,
    cpu_share: float = 1.0,
    limited: bool = False,
    at_least: int | None = None,
) -> PodSize:
    """The size of a pod whose store gives a build at most *cores* and *memory_bytes*.

    *model* gives the most cores whose peak fits *memory_bytes*, and the request for them. *cores_used* is the
    median of what the build's history used, in cores. *ceilings*: the client's cores and the cores after an OOM
    kill. *unplaced*: no node took the last pod of the build, so this one keeps the template's requests.
    *cpu_share*: the part of *cores_used* the pod requests; the cores the build may use do not change.
    *limited*: the request is the limit too, so it adds :data:`MIN_MEMORY_BYTES`, which a peak measured on another
    kind of builder does not hold, and takes :data:`LIMIT_HEADROOM`. *at_least*: what a kill of this build says it
    needs.
    """
    top = min((c for c in (cores, *ceilings) if c), default=cores)
    built = top
    memory = None
    if model is not None:
        if memory_bytes is not None:
            built = model.most_cores_within(memory_bytes, top) or 1
        peak = model.peak(built)
        memory = math.ceil((peak + MIN_MEMORY_BYTES) * LIMIT_HEADROOM) if limited else max(MIN_MEMORY_BYTES, peak)
    if at_least is not None:
        memory = max(memory or 0, at_least)
    if memory is not None and memory_bytes is not None:
        memory = min(memory, memory_bytes)
    cpu = None
    if cores_used is not None:
        cpu = max(MIN_CPU_MILLIS, min(built * 1000, math.ceil(cores_used * cpu_share * 10) * 100))
    if unplaced:
        cpu = memory = None
    return PodSize(
        cores=built,
        cpu_millis=cpu,
        memory_bytes=memory,
        cpu_source=SizeSource.TEMPLATE if cpu is None else SizeSource.HISTORY,
        memory_source=SizeSource.TEMPLATE if memory is None else SizeSource.HISTORY,
        limited=limited,
    )
