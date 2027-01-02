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
import math
import mmap
import time
from dataclasses import dataclass
from functools import partial
from pathlib import Path
from typing import TYPE_CHECKING, Final, NamedTuple, Protocol

import anyio
import anyio.to_thread
import structlog

from ..developer import Moves, Subsystem, tell, traced
from . import cgroup
from .steer import IDLE_SECONDS, busy, steer

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping

MEMINFO: Final = Path("/proc/meminfo")
MIB: Final = 1024 * 1024
SAMPLE_SECONDS: Final = 0.1
"""Seconds between two moves while a build runs. ``MemAvailable`` gives no event, and a PSI trigger fires only once tasks
stall. What other work takes in this time comes from the floor."""
AFTER_SECONDS: Final = 30.0
"""How long page cache gives way after the last build. Other work reads back what it lost, and that swapped out 80 MiB of
an idle service when nothing made room."""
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
"""How long the two are counted, at least, before the count starts again."""
LEAST_PAUSE: Final = 1.0
MOST_PAUSE: Final = 64.0
FORGET_SECONDS: Final = 2 * MOST_PAUSE
"""After this long since the last pause began, the next one is short again: the longest pause, and as long again to watch the
request after it. It counts time with no request too."""
HALF_GONE_SECONDS: Final = 5.0
MISSED_LOG_SECONDS: Final = 60.0
"""At least this long between two lines about a floor that is half gone."""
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


def held_by(current: int, stat: Mapping[str, int]) -> Held:
    """From a cgroup's ``memory.current`` and the fields of its ``memory.stat``."""
    return Held(current, stat["active_file"] + stat["inactive_file"])


def held(path: Path) -> Held:
    stat = cgroup.fields((path / "memory.stat").read_text())
    return held_by(int((path / "memory.current").read_text()), stat)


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


class _Seen(NamedTuple):
    """What the machine has, in bytes."""

    available: int
    free: int


def _seen() -> _Seen:
    meminfo = MEMINFO.read_text()
    return _Seen(available_bytes(meminfo), meminfo_bytes(meminfo, "MemFree"))


class Cache:
    """Page cache that others use too, taken for as long as nobody misses it.

    A cgroup may have none left that the kernel can take, and what is taken from a program in use is read from the disk
    again. To ask again then frees nothing, and keeps the disk busy. So a request that failed, or whose pages came back, is
    followed by a pause. After it one request tries again, and what comes back is watched for as long as the pause was. Each
    time that pages come back, or a request fails, the pause is twice as long, until neither was seen for
    :data:`FORGET_SECONDS`: a program that reads its files every few seconds shows only after as many that they were in use.

    In a pause it still takes as much as other memory of the machine grew by. Else a build that grows takes the floor, and
    the kernel then frees the same page cache in the process that waits for memory (nixidae/nixidae#2522). ``MemAvailable``
    tells how much: page cache that is read back does not lower it.

    It asks also when all that the cgroup has is not enough. Page cache that nobody uses keeps idle work out of swap all the
    same: with a rule against it, a build had 40 to 240 MiB of an idle service swapped out, and 0 without.

    What came back is known from marks that the kernel keeps for the pages it took, and it drops marks too. With the
    multi-generational LRU it told of 6 MiB when 300 had come back. :class:`SwapHold <pynixd_store.builder.swap_hold.SwapHold>`
    turns that LRU off while builds run.
    """

    def __init__(self, reclaim: Path, floor: int = 0) -> None:
        """It logs when half of *floor* bytes stays gone; 0: never."""
        self._reclaim, self._stat = reclaim, reclaim.with_name("memory.stat")
        self._floor, self._said_at = floor, -math.inf
        self._asked_at = self._half_gone_at = -math.inf
        """The last call, and since when each call found half of the floor gone."""
        self._last = self._next = self._missed_at = 0.0
        self._pause = 0.0
        self._tries = False
        """The one request after a pause is due, or its pages are watched."""
        self._taken = 0
        self._mark: tuple[float, int] | None = None
        """When the kept count of :attr:`_taken` began, and the bytes that had come back until then."""
        self._start = _Seen(0, 0)
        """What the machine had at the start of the pause. What was taken for growth since is off ``available``."""
        self._again_at = 0.0
        """When a pause takes something again after a request that failed."""

    @property
    def waits(self) -> bool:
        return time.monotonic() < self._next

    def free(self, size: int) -> None:
        """Ask for a part of the *size* bytes that are missing, unless it is no use now."""
        now = time.monotonic()
        if size <= 0:
            return
        self._watch_floor(now, size)
        if now < self._next:
            self._take_growth(now, size)
            return
        back = cgroup.fields(self._stat.read_text())["workingset_refault_file"] * mmap.PAGESIZE
        if now - self._last > MOST_PAUSE + (self._pause if self._tries else 0.0):
            self._mark = None  # What came back in so long a time says nothing about the last request.
        if self._mark is not None:
            begun, before = self._mark
            missed = back - before
            if missed > max(LEAST_MISSED, self._taken * MISSED_SHARE):
                self._wait(now, missed)
                return
            if self._tries or now - begun > COUNT_SECONDS:
                self._mark, self._tries = None, False
        if now - self._missed_at > FORGET_SECONDS:
            self._pause = 0.0
        if self._mark is None:
            # What went in the pause may come back now.
            self._mark, self._taken = (now, back), self._taken if self._tries else 0
        size = min(size, BITE)
        self._last = now
        self._taken += size
        if not _asked(self._reclaim, size):
            self._wait(now, 0)
        elif self._tries:
            self._next = now + self._pause
            self._begin_pause()

    def _begin_pause(self) -> None:
        self._start, self._again_at = _seen(), 0.0

    def _take_growth(self, now: float, size: int) -> None:
        """Take at most what ``MemAvailable`` fell by since the pause began, and no more than ``MemFree`` did.

        A build that has memory in place of its page cache takes nothing from the floor. Nor does growth for which somebody
        else made room. That part is off for good, or a later loss of free memory to page cache in use would be paid with it.
        """
        seen, start = _seen(), self._start
        grown = start.available - seen.available
        if grown <= 0:
            return
        lost = max(0, start.free - seen.free)
        unpaid = min(grown, lost)
        self._start = start = start._replace(available=seen.available + unpaid)
        size = min(size, BITE, unpaid)
        if size <= 0 or now < self._again_at:
            return
        if _asked(self._reclaim, size):
            self._start = start._replace(available=start.available - size)
            self._taken += size
        else:
            self._again_at = now + LEAST_PAUSE

    def _watch_floor(self, now: float, short: int) -> None:
        """Log that half of the floor stays gone. At the start of a build it often is, for a moment: without builds nothing
        is asked.
        """
        if short <= self._floor / 2 or now - self._asked_at > HALF_GONE_SECONDS:
            self._half_gone_at = now
        self._asked_at = now
        if not self._floor or now - self._half_gone_at < HALF_GONE_SECONDS or now - self._said_at < MISSED_LOG_SECONDS:
            return
        self._said_at = now
        _log.warning(
            "memory_floor_missed",
            path=str(self._reclaim.parent),
            short_mib=short // MIB,
            floor_mib=self._floor // MIB,
            available_mib=_seen().available // MIB,
            taken_mib=self._taken // MIB,
            pause_seconds=self._pause if now < self._next else 0.0,
            pause_left=round(max(0.0, self._next - now), 1),
        )

    def _wait(self, now: float, missed: int) -> None:
        self._pause = min(MOST_PAUSE, max(LEAST_PAUSE, self._pause * 2))
        self._next, self._missed_at = now + self._pause, now
        self._mark, self._tries = None, True
        self._begin_pause()
        taken, self._taken = self._taken, 0
        tell(
            Subsystem.YIELDING,
            "reclaim_pause",
            path=str(self._reclaim),
            seconds=self._pause,
            taken_mib=taken // MIB,
            missed_mib=missed // MIB,
        )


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

    Others give way for builds of this process alone, so *shared* is asked while one runs and :data:`AFTER_SECONDS` longer.
    For a build in a pod of its own the kernel makes room, as for any pod. Without a build, a
    machine that uses all of its memory for page cache is well: pods that used 1 GB of it read 17 GB from the disk in a
    minute, when it was asked then too (nixidae/nixidae#2408). A build that starts finds less free memory for it, and
    where the floor is out of reach it had some 100 MiB more of an idle service swapped out.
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
            spare = held(path).cache - OWN_CACHE
            cache.free(min(self._short(), spare))
            if spare > BITE and not cache.waits:
                return  # The next step takes more of it, and others keep theirs.
        if self._shared is not None and time.monotonic() < self._until:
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
            frees = Cache(reclaim, floor)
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
            # As often without a build: the next one may take memory before a slower look sees it.
            ahead = Ahead(builds, floor, frees, own if reason is None else None)
            tg.start_soon(steer, builds, ahead.step, None, SAMPLE_SECONDS, SAMPLE_SECONDS)


def _lift(builds: Path) -> None:
    (builds / "memory.max").write_text("max")


def _no_swap(builds: Path) -> None:
    """A build that swaps takes the disk from the machine's other work, and hides its size from the limit."""
    # A kernel without swap has no such file, and answers EACCES to one who would make it.
    if (swap := builds / "memory.swap.max").exists():
        swap.write_text("0")
