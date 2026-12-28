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

Whose page cache it asks for matters. The kernel never takes what ``memory.min`` protects, and the kubelet can protect all
pods of a node together. A request at the root of the cgroups then takes from the node's own services alone: containerd and
the kubelet read their programs from the disk again, 1.5 GB/s for an hour (nixidae/nixidae#2276). A request at the cgroup of
all pods does not count that cgroup's own protection, and takes nothing from outside it.
"""

from __future__ import annotations

import contextlib
import errno
import mmap
import time
from dataclasses import dataclass
from functools import partial
from pathlib import Path
from typing import TYPE_CHECKING, Final, Protocol

import anyio
import anyio.to_thread
import structlog

from ..developer import Moves, Subsystem, tell, traced
from . import cgroup
from .steer import IDLE_SECONDS, busy, steer

if TYPE_CHECKING:
    from collections.abc import Iterable

MEMINFO: Final = Path("/proc/meminfo")
MIB: Final = 1024 * 1024
SAMPLE_SECONDS: Final = 0.1
"""Seconds between two moves while a build runs. ``MemAvailable`` gives no event, and a PSI trigger fires only once tasks
stall. What other work takes in this time comes from the floor."""
AFTER_SECONDS: Final = 30.0
"""How long page cache gives way after the last build on a machine that is short of memory. Other work reads back what it
lost, and that swapped out 80 MiB of an idle service when nothing made room."""
LEAST_CACHE: Final = 16 * 1024 * 1024
"""With less page cache than this in ``builds``, the kernel would search it in vain."""
OWN_CACHE: Final = 256 * 1024 * 1024
"""The page cache that pynixd keeps: its own program, and the paths that it reads now."""
BITE: Final = 512 * 1024 * 1024
"""The most that one request takes where others use the page cache. The next comes a sample later."""
LEAST_MISSED: Final = 64 * 1024 * 1024
MISSED_SHARE: Final = 0.25
"""Page cache is in use when more than this part of what was taken, and more than :data:`LEAST_MISSED`, is read again."""
COUNT_SECONDS: Final = 10.0
"""How long the two are counted before the count starts again."""
LEAST_PAUSE: Final = 1.0
MOST_PAUSE: Final = 64.0
FORGET_SECONDS: Final = 2 * MOST_PAUSE
"""After this long without a request, what came back since says nothing about the last one."""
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
    """The limit of a cgroup and what it holds; ``None`` without a limit."""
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
    # A write would make a plain file, which frees nothing.
    if not reclaim.exists():
        return "no such file"
    try:
        reclaim.write_text("0 swappiness=0")
    except OSError as e:
        # The argument came with Linux 6.9.
        return "the kernel knows no swappiness= here" if e.errno == errno.EINVAL else str(e)
    return None


class Frees(Protocol):
    """Page cache of a machine's other work: a :class:`Cache`, or whoever holds one."""

    def free(self, size: int, /) -> None: ...


class Cache:
    """Page cache that others use too, taken for as long as nobody misses it.

    A cgroup may have none left that the kernel can take, and what is taken from a program in use is read from the disk
    again at once. To ask again then frees nothing, and keeps the disk busy. So a request that failed, or whose pages came
    back, is followed by a pause, twice as long each time. After it one request tries again.
    """

    def __init__(self, reclaim: Path) -> None:
        self._reclaim, self._stat = reclaim, reclaim.with_name("memory.stat")
        self._last = 0.0
        self._pause = 0.0
        self._next = 0.0
        self._taken = 0
        self._failed = False
        self._mark: tuple[float, int] | None = None
        """When the kept count of :attr:`_taken` began, and the pages that had come back until then."""

    def free(self, size: int) -> None:
        """Ask for up to *size* bytes, unless it is no use now."""
        now = time.monotonic()
        if size <= 0 or now < self._next:
            return
        if now - self._last > FORGET_SECONDS:
            self._pause, self._mark = 0.0, None
        back = cgroup.fields(self._stat.read_text())["workingset_refault_file"] * mmap.PAGESIZE
        if self._mark is not None:
            begun, before = self._mark
            missed = back - before
            if self._failed or missed > max(LEAST_MISSED, self._taken * MISSED_SHARE):
                self._pause = min(MOST_PAUSE, max(LEAST_PAUSE, self._pause * 2))
                self._next, self._mark = now + self._pause, None
                tell(
                    Subsystem.YIELDING,
                    "reclaim_pause",
                    path=str(self._reclaim),
                    seconds=self._pause,
                    taken_mib=self._taken // MIB,
                    missed_mib=missed // MIB,
                )
                return
            if self._pause or now - begun > COUNT_SECONDS:
                self._mark = None
                self._pause = self._pause / 2 if self._pause > LEAST_PAUSE else 0.0
        if self._mark is None:
            self._mark, self._taken = (now, back), 0
        size = min(size, BITE)
        self._last = now
        self._failed = not _asked(self._reclaim, size)
        self._taken += size
        if self._pause:
            self._next = now + LEAST_PAUSE


def _asked(reclaim: Path, size: int) -> bool:
    """Whether the kernel freed *size* bytes of page cache."""
    try:
        reclaim.write_text(f"{size} swappiness=0")
    except OSError as e:
        if e.errno != errno.EAGAIN:
            raise
        return False
    return True


class Ahead:
    """Keeps *floor* bytes of the machine free with page cache alone.

    What the builds read and wrote goes first, then what the rest of pynixd did, such as the paths that it copied into its
    store: *own* is the cgroup of pynixd. *shared*, that of a cgroup with other work, is last.

    Without a build too: one in a pod of its own gets no limit from here, and its memory comes from the same machine. But
    then others give way only while the machine has page cache to spare. Other work that fills a machine by itself needs
    its last.
    """

    def __init__(self, builds: Path, floor: int, shared: Frees | None, own: Path | None) -> None:
        self._builds, self._floor = builds, floor
        self._own = None if own is None else (own, Cache(own / "memory.reclaim"))
        self._shared = shared
        self._until = 0.0

    def step(self) -> None:
        if busy(self._builds):
            self._until = time.monotonic() + AFTER_SECONDS
        if (short := self._short()) <= 0:
            return
        if held(self._builds).cache >= LEAST_CACHE:
            _asked(self._builds / "memory.reclaim", short)
        if self._own is not None:
            path, cache = self._own
            cache.free(min(self._short(), held(path).cache - OWN_CACHE))
        spare = available_bytes(MEMINFO.read_text()) >= self._floor
        if self._shared is not None and (spare or time.monotonic() < self._until):
            self._shared.free(self._short())

    def _short(self) -> int:
        return self._floor - meminfo_bytes(MEMINFO.read_text(), "MemFree")


async def keep(floor: int, others: Path | None, asked: Frees | None) -> None:
    """Move the limit of every build of this process until cancelled; return at once where builds get no cgroup.

    *others* is a cgroup with other work, or a directory with its files. The floor stays free below its ``memory.max``, and
    its page cache goes ahead of the kernel's choice, which may be to swap. ``None``: only that of pynixd and its builds does.
    *asked* takes that page cache in place of this process, which then writes nothing to *others*.
    """
    builds = await anyio.to_thread.run_sync(cgroup.builds)
    if builds is None:
        _log.warning("memory_floor_off", reason="no delegated cgroup with a memory controller")
        return
    await anyio.to_thread.run_sync(_no_swap, builds)
    # The machine's root has no limit, and in a container that path is the container's own cgroup, one of the ancestors.
    # Builds that run outside it take nothing from its limit.
    shared = None if others == cgroup.ROOT or cgroup.placed() is not None else others
    if shared is not None and not await anyio.Path(shared / "memory.max").exists():
        _log.warning("memory_floor_shared_limit_missing", path=str(shared))
        shared = None
    _log.info("memory_floor_on", cgroup=str(builds), floor_bytes=floor, shared=str(shared) if shared else None)
    frees = asked
    if frees is None and others is not None:
        reclaim = others / "memory.reclaim"
        if (reason := await anyio.to_thread.run_sync(swapless, reclaim)) is None:
            frees = Cache(reclaim)
        else:
            _log.warning("memory_floor_may_swap", reason=reason, path=str(reclaim))
    own = await anyio.to_thread.run_sync(cgroup.daemon, builds)
    if (reason := await anyio.to_thread.run_sync(swapless, own / "memory.reclaim")) is not None:
        _log.warning("memory_floor_keeps_cache", reason=reason, path=str(own))
    async with anyio.create_task_group() as tg:
        # A lowered limit reclaims, and may write dirty pages back, before the write returns. So the two loops are apart.
        limit, lift = partial(move, builds, floor, shared, Moves()), partial(_lift, builds)
        tg.start_soon(steer, builds, limit, lift, SAMPLE_SECONDS, IDLE_SECONDS)
        if frees is not None or reason is None:
            # As often without a build: a server that reads its page cache back took 1 GiB in 0.5 s, and that swapped.
            ahead = Ahead(builds, floor, frees, own if reason is None else None)
            tg.start_soon(steer, builds, ahead.step, None, SAMPLE_SECONDS, SAMPLE_SECONDS)


def _lift(builds: Path) -> None:
    (builds / "memory.max").write_text("max")


def _no_swap(builds: Path) -> None:
    """A build that swaps takes the disk from the machine's other work, and hides its size from the limit."""
    with contextlib.suppress(FileNotFoundError):
        (builds / "memory.swap.max").write_text("0")
