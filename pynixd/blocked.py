"""Why a builder that could build something takes no build now (``docs/design/liveness.md``, part H)."""

from __future__ import annotations

from enum import StrEnum
from typing import TYPE_CHECKING, Final

from .allocator import short_of_disk

if TYPE_CHECKING:
    from .allocator import Candidate, Monitored
    from .config import StoreRankingSettings

LEAST_ROOM: Final = 256 * 2**20
"""Under this many bytes for all builds of a store, none starts there."""
ROOM_WAIT: Final = 600.0
"""Seconds a build waits for the memory or the disk of a machine, before one that is no regular choice takes it."""


class Blocked(StrEnum):
    """What keeps a builder from every build. A builder that is only full, or ranked too low, is not blocked."""

    UNREACHABLE = "unreachable"
    STARTING = "starting"
    """The first start of a configured store still runs, or its last one failed."""
    CORDONED = "cordoned"
    SILENT = "silent"
    DISK = "disk"
    MEMORY = "memory"
    """Other work of its machine left its builds none. Memory that its own builds use only makes it full."""


ABSENT: Final = frozenset({Blocked.UNREACHABLE, Blocked.CORDONED})
"""The reasons for which the ranking counts a store as one that cannot build at all: a last resort takes its place."""


def leaves_builds_nothing(store: Monitored) -> bool:
    """Whether the limit over the builds of *store* is under :data:`LEAST_ROOM`, as when other pods use the node up.

    A build limit is at least 1, so without this each waiting build started in turn and was killed within a second.
    """
    memory = None if store.monitor is None else store.monitor.health.build_memory
    return memory is not None and memory.limit_bytes is not None and memory.limit_bytes < LEAST_ROOM


def blocked_by(store: Candidate, settings: StoreRankingSettings, now: float) -> Blocked | None:
    """What keeps *store* from every build at *now* (:func:`time.monotonic`), or ``None``."""
    if not store.is_healthy:
        return Blocked.UNREACHABLE
    if store.node_wait is not None:
        return Blocked.CORDONED
    if store.monitor is not None and store.monitor.silent:
        return Blocked.SILENT
    if short_of_disk(store, settings, now):
        return Blocked.DISK
    if leaves_builds_nothing(store):
        return Blocked.MEMORY
    return None
