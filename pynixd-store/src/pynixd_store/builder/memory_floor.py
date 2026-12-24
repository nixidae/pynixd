"""Keep an amount of the machine's memory free of builds (nixidae/nixidae#1544).

Every build cgroup sits below one ``builds`` cgroup (:func:`cgroup.builds <pynixd_store.builder.cgroup.builds>`), and
:func:`keep` writes that cgroup's ``memory.max``: what the builds hold now, plus what the machine has free above the
floor. A build that eats the room meets the limit in the kernel, whatever its speed and however late the next sample
is: as the builds grow, the machine's free memory falls by as much, so the limit stays where it is. Only the growth of
other work moves it, and the floor is the slack for that growth between two samples.

At the limit the kernel reclaims the builds' own page cache, then kills one whole build (``memory.oom.group``), never a
process outside ``builds``. ``memory.high`` in its place throttles a build that has nothing to reclaim and never ends
it, so the build hangs (``tests/benchmark/memory_floor.py``).
"""

from __future__ import annotations

import contextlib
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Final

import anyio
import anyio.to_thread
import structlog

from . import cgroup

if TYPE_CHECKING:
    from collections.abc import Iterable

MEMINFO: Final = Path("/proc/meminfo")
SAMPLE_SECONDS: Final = 0.5
"""Seconds between two moves of the limit. No kernel event says that ``MemAvailable`` changed, and a PSI trigger fires
only once tasks stall, so this polls. Without a build too: the next one starts under the last limit."""
STOP_SECONDS: Final = 5.0
"""The bound on lifting the limit when the floor ends."""
OWN_ROOM: Final = 256 * 1024 * 1024
"""What a limited ancestor, such as a pod with a memory limit, keeps for pynixd beside its builds. At the ancestor's own
limit the kernel may take pynixd in place of a build (nixidae/nixidae#1558)."""

_log = structlog.get_logger(__name__)


@dataclass(frozen=True, slots=True)
class Held:
    """What a cgroup holds, in bytes."""

    current: int
    cache: int
    """Page cache, which the kernel gives back; not ``shmem``, which stays without swap."""

    @property
    def kept(self) -> int:
        return max(0, self.current - self.cache)


def builds_limit(
    builds: Held,
    available: int,
    floor: int,
    ancestors: Iterable[tuple[int, Held]] = (),
    shared: tuple[int, Held] | None = None,
) -> int:
    """The ``memory.max`` of ``builds`` that keeps *floor* bytes of the machine's *available* memory free.

    *available* counts the page cache as free, the builds' own too, so the limit counts only what they keep.
    Each of *ancestors* is a limit above ``builds`` and what that cgroup holds. *shared* is one that other work is
    below too, such as the limit on all pods of a node, so its last *floor* bytes stay free as the machine's do.
    """
    if shared is not None:
        limit, held = shared
        available = min(available, limit - held.kept)
    room = available - floor
    for limit, held in ancestors:
        room = min(room, limit - held.kept - OWN_ROOM)
    return max(0, builds.kept + room)


def held(path: Path) -> Held:
    stat = cgroup.fields((path / "memory.stat").read_text())
    return Held(int((path / "memory.current").read_text()), stat["active_file"] + stat["inactive_file"])


def available_bytes(meminfo: str) -> int:
    for line in meminfo.splitlines():
        if line.startswith("MemAvailable:"):
            return int(line.split()[1]) * 1024
    raise ValueError("no MemAvailable in /proc/meminfo")


def _limited(path: Path) -> tuple[int, Held] | None:
    limit = (path / "memory.max").read_text().strip()
    return None if limit == "max" else (int(limit), held(path))


def _ancestors(builds: Path) -> list[tuple[int, Held]]:
    found = []
    for path in builds.parents:
        if not path.is_relative_to(cgroup.ROOT):
            break
        # The root cgroup has no `memory.max`.
        with contextlib.suppress(OSError):
            if (limited := _limited(path)) is not None:
                found.append(limited)
    return found


def move(builds: Path, floor: int, shared: Path | None = None) -> None:
    """Write the limit once."""
    limit = builds_limit(
        held(builds),
        available_bytes(MEMINFO.read_text()),
        floor,
        _ancestors(builds),
        None if shared is None else _limited(shared),
    )
    (builds / "memory.max").write_text(str(limit))


async def keep(floor: int, shared: Path | None, *, sample_seconds: float = SAMPLE_SECONDS) -> None:
    """Move the limit of every build of this process until cancelled; return at once where builds get no cgroup.

    *shared* is a directory with the ``memory.max``, ``memory.current`` and ``memory.stat`` of a cgroup above this
    process that its cgroup namespace hides.
    """
    builds = await anyio.to_thread.run_sync(cgroup.builds)
    if builds is None:
        _log.warning("memory_floor_off", reason="no delegated cgroup with a memory controller")
        return
    await anyio.to_thread.run_sync(_no_swap, builds)
    if shared is not None and not await anyio.Path(shared / "memory.max").exists():
        _log.warning("memory_floor_shared_limit_missing", path=str(shared))
        shared = None
    _log.info("memory_floor_on", cgroup=str(builds), floor_bytes=floor, shared=str(shared) if shared else None)
    try:
        while True:
            # A lowered limit reclaims, and may write dirty pages back, before the write returns.
            await anyio.to_thread.run_sync(move, builds, floor, shared)
            await anyio.sleep(sample_seconds)
    finally:
        with anyio.move_on_after(STOP_SECONDS, shield=True):
            await anyio.to_thread.run_sync(_lift, builds)


def _lift(builds: Path) -> None:
    with contextlib.suppress(OSError):
        (builds / "memory.max").write_text("max")


def _no_swap(builds: Path) -> None:
    """A build that swaps takes the disk from the machine's other work, and hides its size from the limit."""
    with contextlib.suppress(FileNotFoundError):
        (builds / "memory.swap.max").write_text("0")
