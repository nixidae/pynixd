"""The lane for small builds: a few slots on each store beside its build limit. nixidae/nixidae#2336.

A store at its build limit runs compiles for minutes, and a build of a second waited for one of them to end. A small
build that finds no normal slot takes the lane. No large build may, and a build in the lane does not count against the
build limit, so the large builds lose no slot to it. The lane goes no higher than the ceiling of the limit: that is the
most builds the store declares, and a remote store has no connection for one more.

The history decides what is small, and it can be wrong. A build still in the lane after :data:`LANE_SECONDS` counts
against the build limit: the lane is free again, and no build takes a normal slot until the store is under its limit.
"""

from __future__ import annotations

import math
import time
from typing import TYPE_CHECKING, Final, Protocol

if TYPE_CHECKING:
    from collections.abc import Collection, Iterable

    from nix_daemon_protocol.ids import StoreId

    from .allocator import Candidate
    from .build_queue import QueuedBuild

SMALL_SECONDS: Final = 5.0
"""A small build is expected to take less than this."""
SMALL_BYTES: Final = 2**30
"""A small build is expected to peak below this. On dynhetz, 17 builds expected under 5 s held more, one of them 14 GiB."""
LANE_SECONDS: Final = 25.0
"""How long a build may stay in the lane. Of the builds that the history wrongly expected under 5 s, 95 % took less."""
CORES_PER_SLOT: Final = 8
"""A lane has one slot for each of these cores, and at least one."""


class InLane(Protocol):
    """What :func:`in_the_lane` reads of a build."""

    @property
    def assigned_store_id(self) -> StoreId | None: ...
    @property
    def lane_since(self) -> float | None: ...


def is_small(build: QueuedBuild, cores: int | None) -> bool:
    """Whether the history expects a short build that holds little memory on *cores* cores.

    A build with no history is not small, nor is one that a store ended for memory: nothing says what it needs.
    The peak is that at every core the build may get. History at one core count puts the whole peak on its cores, so
    the peak at 1 core is a sixteenth of what a build held on 16.
    """
    if build.expected_duration is None or build.memory_model is None or build.killed_at_bytes is not None:
        return False
    return build.expected_duration < SMALL_SECONDS * 1000 and build.memory_model.peak(cores or 1) < SMALL_BYTES


def holds_the_lane(build: InLane, now: float) -> bool:
    """Whether *build* is in a lane, and so does not count against the build limit."""
    return build.lane_since is not None and now - build.lane_since < LANE_SECONDS


def in_the_lane(building: Iterable[InLane], store_id: StoreId, now: float | None = None) -> int:
    """How many of the running builds are in the lane of *store_id*, and so do not count against its build limit."""
    now = time.monotonic() if now is None else now
    return sum(build.assigned_store_id == store_id and holds_the_lane(build, now) for build in building)


def lane_slots(store: Candidate) -> int:
    """The slots of the store's lane, by the cores of its host: :attr:`cores` is what one build may use."""
    host = store.monitor.health.cores if store.monitor is not None else None
    return max(1, math.ceil(host or store.cores or 1) // CORES_PER_SLOT)


def lane_takes(store: Candidate, build: QueuedBuild, building: Collection[QueuedBuild], headroom_bytes: int) -> bool:
    """Whether the lane of *store* has a slot for *build*, and the store the memory.

    Neither the build limit nor what running builds may still reserve counts: only the memory that is free, less the
    peaks of the builds that started after the store measured it. A store without a figure has none to run out of.
    A store with a pod for each build has no lane: there the cluster makes the room. Nor has one that the ranking left
    out: ``min_schedule_score`` keeps every build off a busy machine, but a ``preferLocalBuild`` off none.
    """
    if store.own_pods or not is_small(build, store.cores):
        return False
    if in_the_lane(building, store.store_id) >= lane_slots(store):
        return False
    health = store.monitor.health if store.monitor is not None else None
    if health is None or health.room is None or build.memory_model is None:
        return True
    unseen = sum(
        other.expected_peak_bytes or 0
        for other in building
        if other.assigned_store_id == store.store_id
        and (other.started_at is None or other.started_at >= health.timestamp)
    )
    return health.room.mem_available * 1024 - unseen >= build.memory_model.peak(store.cores or 1) + headroom_bytes
