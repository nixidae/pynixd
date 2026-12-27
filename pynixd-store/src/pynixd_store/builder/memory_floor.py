"""Keep an amount of the machine's memory free of builds (nixidae/nixidae#1544).

Every build cgroup sits below one ``builds`` cgroup (:func:`cgroup.builds <pynixd_store.builder.cgroup.builds>`), and
:func:`keep` writes that cgroup's ``memory.max``: what the builds hold now, plus what the machine has free above the
floor. A build that eats the room meets the limit in the kernel, whatever its speed and however late the next sample
is: as the builds grow, the machine's free memory falls by as much, so the limit stays where it is. Only the growth of
other work moves it, and the floor is the slack for that growth between two samples.

At the limit the kernel reclaims the builds' own page cache, then kills one whole build (``memory.oom.group``), never a
process outside ``builds``. ``memory.high`` in its place throttles a build that has nothing to reclaim and never ends
it, so the build hangs (``tests/benchmark/memory_floor.py``).

``MemAvailable`` counts page cache as free. When the machine has to make room, the kernel takes page cache and also
swaps out what other work has not touched for a while: with 2 GB of page cache in use, a build pushed 500 MiB of an idle
service to swap, with the floor held. So :class:`Ahead` keeps the floor free of page cache too. It asks the kernel for that
before the machine runs short, and says that nothing may be swapped (``memory.reclaim``).
"""

from __future__ import annotations

import contextlib
import errno
import time
from dataclasses import dataclass
from functools import partial
from pathlib import Path
from typing import TYPE_CHECKING, Final

import anyio
import anyio.to_thread
import structlog

from ..developer import Moves, Subsystem, tell, traced
from . import cgroup
from .steer import IDLE_SECONDS, busy, steer

if TYPE_CHECKING:
    from collections.abc import Iterable, Sequence

MEMINFO: Final = Path("/proc/meminfo")
RECLAIM: Final = cgroup.ROOT / "memory.reclaim"
"""Frees memory of the whole machine, for a process that sees the machine's own cgroups."""
MIB: Final = 1024 * 1024
SAMPLE_SECONDS: Final = 0.1
"""Seconds between two moves while a build runs. ``MemAvailable`` gives no event, and a PSI trigger fires only once tasks
stall. What other work takes in this time comes from the floor."""
AFTER_SECONDS: Final = 30.0
"""How long page cache gives way after the last build on a machine that is short of memory. Other work reads back what it
lost, and that swapped out 80 MiB of an idle service when nothing made room."""
LEAST_CACHE: Final = 16 * 1024 * 1024
"""With less page cache than this in ``builds``, the kernel would search it in vain."""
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


def meminfo_bytes(meminfo: str, name: str) -> int:
    for line in meminfo.splitlines():
        if line.startswith(f"{name}:"):
            return int(line.split()[1]) * 1024
    raise ValueError(f"no {name} in /proc/meminfo")


def available_bytes(meminfo: str) -> int:
    return meminfo_bytes(meminfo, "MemAvailable")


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


def move(builds: Path, floor: int, shared: Path | None = None, moves: Moves | None = None) -> None:
    """Write the limit once. *moves* chooses the ones to trace."""
    own, available = held(builds), available_bytes(MEMINFO.read_text())
    limit = builds_limit(
        own,
        available,
        floor,
        _ancestors(builds),
        None if shared is None else _limited(shared),
    )
    (builds / "memory.max").write_text(str(limit))
    if moves is not None and traced(Subsystem.YIELDING) and moves.due(limit):
        tell(
            Subsystem.YIELDING,
            "memory_limit",
            mib=limit // MIB,
            builds_mib=own.kept // MIB,
            available_mib=available // MIB,
            floor_mib=floor // MIB,
        )


def swapless(reclaim: Path) -> str | None:
    """Why the kernel does not free memory through *reclaim* without swapping; ``None``: it does. It frees nothing."""
    try:
        reclaim.write_text("0 swappiness=0")
    except OSError as e:
        # The argument came with Linux 6.9.
        return "the kernel knows no swappiness= here" if e.errno == errno.EINVAL else str(e)
    return None


class Ahead:
    """Keeps *floor* bytes of the machine free with page cache alone.

    Without a build too: one in a pod of its own gets no limit from here, and its memory comes from the same machine. But
    then only while the machine has page cache to spare. Other work that fills a machine by itself needs its last.
    """

    def __init__(self, builds: Path, floor: int, machine: Path) -> None:
        self._builds, self._floor, self._machine = builds, floor, machine
        self._until = 0.0

    def step(self) -> None:
        if busy(self._builds):
            self._until = time.monotonic() + AFTER_SECONDS
        if self._short() <= 0:
            return
        if time.monotonic() >= self._until and available_bytes(MEMINFO.read_text()) < self._floor:
            return
        # What the builds read and wrote goes first.
        own = [self._builds / "memory.reclaim"] if held(self._builds).cache >= LEAST_CACHE else []
        self._free([*own, self._machine])

    def _short(self) -> int:
        return self._floor - meminfo_bytes(MEMINFO.read_text(), "MemFree")

    def _free(self, files: Sequence[Path]) -> None:
        for file in files:
            if (short := self._short()) <= 0:
                return
            try:
                file.write_text(f"{short} swappiness=0")
            except OSError as e:
                # Less page cache than asked for: the limit on the builds is what is left.
                if e.errno != errno.EAGAIN:
                    raise


async def keep(floor: int, shared: Path | None, reclaim: Path | None = RECLAIM) -> None:
    """Move the limit of every build of this process until cancelled; return at once where builds get no cgroup.

    *shared* is a directory with the ``memory.max``, ``memory.current`` and ``memory.stat`` of a cgroup above this
    process that its cgroup namespace hides. *reclaim* is the ``memory.reclaim`` of the cgroup of all the machine's work;
    ``None``: the kernel alone chooses what goes when memory is short, and may swap.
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
    if reclaim is not None and (reason := await anyio.to_thread.run_sync(swapless, reclaim)) is not None:
        _log.warning("memory_floor_may_swap", reason=reason, path=str(reclaim))
        reclaim = None
    async with anyio.create_task_group() as tg:
        # A lowered limit reclaims, and may write dirty pages back, before the write returns. So the two loops are apart.
        limit, lift = partial(move, builds, floor, shared, Moves()), partial(_lift, builds)
        tg.start_soon(steer, builds, limit, lift, SAMPLE_SECONDS, IDLE_SECONDS)
        if reclaim is not None:
            # As often without a build: a server that reads its page cache back took 1 GiB in 0.5 s, and that swapped.
            ahead = Ahead(builds, floor, reclaim)
            tg.start_soon(steer, builds, ahead.step, None, SAMPLE_SECONDS, SAMPLE_SECONDS)


def _lift(builds: Path) -> None:
    (builds / "memory.max").write_text("max")


def _no_swap(builds: Path) -> None:
    """A build that swaps takes the disk from the machine's other work, and hides its size from the limit."""
    with contextlib.suppress(FileNotFoundError):
        (builds / "memory.swap.max").write_text("0")
