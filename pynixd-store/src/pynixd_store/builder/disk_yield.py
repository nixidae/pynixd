"""Let builds use a disk freely while nothing else does, and give way when others wait for it (nixidae/nixidae#1544).

``ioprio`` and ``io.weight`` need an I/O scheduler that reads them. An NVMe disk has none by default, and there a build
that wrote took the ``fdatasync`` of another process from 0.4 ms to 40 ms. ``io.max`` works on every disk, and
:func:`keep` moves it.

Only for a file system that builds alone write: that of the store, or that of ``build-dir``. On a shared one the limit
does harm: the journal's commit, which the other process waits for, waits for the data of the build that the limit holds
back. That took the 99th percentile from 56 ms to 184 ms.

The device may be a partition, or a volume in an LVM group on LUKS on a disk. The kernel keeps a ``stat`` for each
device, so the other partitions and volumes on the same disk tell how long the others wait, wherever on the way that
is: LUKS has a queue of its own, in which they waited 0.3 s while the disk below looked fast. A partition's ``stat``
has no flushes, though. The kernel counts them for the whole disk (``blk_account_io_flush``), and on a disk with a write
cache an ``fdatasync`` waits for little else: others waited 0.2 s, and their partition said 10 ms. So beside another
partition the disk's flushes count too, whoever asked for them.

What is slow differs. One I/O of 1 MiB takes 5 ms on a disk of 200 MB/s, and any I/O takes 3 ms on some disks, with no
build at all. Against one fixed time, such a neighbour holds builds at :data:`LEAST` for ever and gains nothing. So
:class:`Normal` learns how long each neighbour waits while the builds do next to nothing, and only a wait well above that
is the builds' doing (nixidae/nixidae#2247).
"""

from __future__ import annotations

import math
import os
import time
from collections import deque
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Final

import anyio
import anyio.to_thread
import structlog

from ..developer import Moves, Subsystem, tell, traced
from . import cgroup
from .steer import IDLE_SECONDS, Limit, steer

if TYPE_CHECKING:
    from collections.abc import Mapping

SYS_BLOCK: Final = Path("/sys/dev/block")
SECTOR: Final = 512
"""Bytes of a sector in a disk's ``stat``, whatever the disk's own."""
SAMPLE_SECONDS: Final = 0.2
PRESENT_SECONDS: Final = 2.0
"""How long others count as there after their last I/O. etcd writes some times each second at least."""
LOOK_SECONDS: Final = 5.0
"""Seconds between two looks for new devices: Kubernetes makes volumes while pynixd runs."""
LEAST: Final = 5 * 1024 * 1024
"""Bytes each second that builds keep, unless :class:`Give` says otherwise."""
LEAST_IOS: Final = 20
"""The same for the number of I/Os."""
PIECE: Final = 256 * 1024
"""One I/O for so many bytes of the limit. The kernel counts bytes when it lets a write go, and XFS sends 100 MB of a
file as one write: all of it reached the disk at once, and others waited 60 ms. The disk's queue splits that write, and
the kernel counts each piece as an I/O. A volume does not split it, so there this does nothing."""
UNLIMITED: Final = 1 << 40
LIFT: Final = 4
"""How fast a limit rises with no others, each sample: from the least to none in 2 s."""
RISE: Final = 1.05
"""How fast a limit rises beside others, each sample. Each rise ends where they wait again."""
FIRST_RISE: Final = 1.25
"""The same below the last limit at which builds were seen to slow a neighbour down: from the least to 500 I/Os in 3 s."""
SLOWDOWN: Final = 0.1
"""Builds slow a neighbour down when it waits longer than usual by this share, and by as much as its wait varies. With
half as long again, etcd's log on a disk that does one I/O of 3 ms at a time had a 99th percentile of 20 ms, not 12 ms."""
NORMAL_SECONDS: Final = 60.0
"""How long a sample of the normal wait counts. Without one, :meth:`DiskYield.step` takes the fixed time: that sends builds
to the least on a slow disk, and there the next samples come from."""
NORMAL_SAMPLES: Final = 5
"""So many make a normal wait."""
NORMAL_SHARE: Final = 0.9
"""How much a wait varies: from the median to what is longer than this share of the samples. A volume with files of many
sizes had a median of 21 ms and 99 ms in one sample of ten: against its median, it would hold builds at the least by
itself."""

_log = structlog.get_logger(__name__)


@dataclass(frozen=True, slots=True)
class Give:
    """How far builds give way."""

    target_ms: float
    """A neighbour that waits no longer than this is not slowed down."""
    slowdown: float = SLOWDOWN
    least_bytes: int = LEAST
    least_ios: int = LEAST_IOS

    @property
    def least(self) -> float:
        """The least of a build with small I/Os, in the bytes that they count for."""
        return max(self.least_bytes, self.least_ios * PIECE)


@dataclass(frozen=True, slots=True)
class DiskStat:
    ios: int
    bytes: int
    wait_ms: int
    """The sum over all finished I/Os of the time each took, flushes too."""
    in_flight: int
    flushes: int = 0
    flush_ms: int = 0


def disk_stat(text: str) -> DiskStat:
    """``/sys/block/<disk>/stat``. The flushes came with Linux 5.5."""
    words = [int(word) for word in text.split()] + [0] * 17
    return DiskStat(
        ios=words[0] + words[4] + words[15],
        bytes=(words[2] + words[6]) * SECTOR,
        wait_ms=words[3] + words[7] + words[16],
        in_flight=words[8],
        flushes=words[15],
        flush_ms=words[16],
    )


def waited_ms(before: DiskStat, now: DiskStat, span_ms: float) -> float | None:
    """How long an I/O of one device took in the last *span_ms*; ``None``: there was none."""
    if (ios := now.ios - before.ios) > 0:
        return (now.wait_ms - before.wait_ms) / ios
    return span_ms if before.in_flight and now.in_flight else None


def flushed_ms(before: DiskStat, now: DiskStat) -> float:
    """How long a flush of one disk took between the two, which saw one."""
    return (now.flush_ms - before.flush_ms) / (now.flushes - before.flushes)


@dataclass(slots=True)
class Normal:
    """How long one neighbour waits while the builds do next to nothing."""

    seen: deque[tuple[float, float]] = field(default_factory=lambda: deque(maxlen=50))
    """When, and how long."""

    def learn(self, at: float, wait_ms: float) -> None:
        self.seen.append((at, wait_ms))

    def target_ms(self, now: float, give: Give) -> float:
        """The longest wait that is not the builds' doing, never below :attr:`Give.target_ms`."""
        if not self.known(now):
            return give.target_ms
        waits = sorted(wait for _, wait in self.seen)
        median, long = waits[len(waits) // 2], waits[int((len(waits) - 1) * NORMAL_SHARE)]
        return max(give.target_ms, long + (long - median) + give.slowdown * median)

    def known(self, now: float) -> bool:
        while self.seen and now - self.seen[0][0] > NORMAL_SECONDS:
            self.seen.popleft()
        return len(self.seen) >= NORMAL_SAMPLES


def quiet(before: DiskStat, now: DiskStat, rate: float, least: float = LEAST) -> bool:
    """Whether the builds' device did so little that the neighbours' waits are their own. Builds at the least count as
    quiet, so a disk that is always built on has a normal wait too."""
    return rate <= 1.5 * least and not before.in_flight and not now.in_flight


def next_limit(last: float, rate: float, *, slow: bool, others: bool, borne: float = 0.0, least: int = LEAST) -> float:
    """The bytes each second that builds may read, and may write, after *last* and a use of *rate*.

    *borne* is what the others are not known to suffer from.
    """
    if not others:
        return min(UNLIMITED, last * LIFT)
    if slow:
        return max(least, min(last, max(rate, least)) / 2)
    # A limit that the builds do not reach says nothing about what the disk bears.
    if rate <= last / 2:
        return last
    return min(max(borne, last * RISE), last * FIRST_RISE, UNLIMITED)


def whole(device: Path) -> Path:
    """The disk of a partition, else *device*: ``io.max`` takes no partition (``ENODEV``)."""
    return device.parent if (device / "partition").exists() else device


def bottoms(device: Path) -> set[Path]:
    """The disks that *device* is on, a directory in ``/sys/devices``."""
    disk = whole(device)
    slaves = [slave.resolve() for slave in (disk / "slaves").iterdir()] if (disk / "slaves").is_dir() else []
    return {below for slave in slaves for below in bottoms(slave)} if slaves else {disk}


def tops(device: Path) -> set[Path]:
    """The devices on *device* that nothing else is on: a file system, swap, or a program uses each."""
    above = [part.parent for part in device.glob("*/partition")]
    if (device / "holders").is_dir():
        above += [holder.resolve() for holder in (device / "holders").iterdir()]
    return {top for one in above for top in tops(one)} if above else {device}


def shared_disks(others: set[Path]) -> set[Path]:
    """The disks that *others* are partitions of."""
    return {whole(other) for other in others} - others


def neighbours(device: Path) -> set[Path]:
    return {top for disk in bottoms(device) for top in tops(disk)} - {device}


def device_of(directory: Path) -> Path | None:
    """The directory in ``/sys/devices`` of the device that holds *directory*; ``None`` for one with no device, as btrfs."""
    number = directory.stat().st_dev
    device = SYS_BLOCK / f"{os.major(number)}:{os.minor(number)}"
    return device.resolve() if device.exists() else None


def _label(device: Path) -> str:
    """The volume's name in LVM or LUKS, else the kernel's name of the device."""
    try:
        return (device / "dm/name").read_text().strip()
    except OSError:
        return device.name


def _stats(devices: set[Path]) -> dict[Path, DiskStat]:
    found = {}
    for device in devices:
        try:
            found[device] = disk_stat((device / "stat").read_text())
        except OSError:  # a volume that went meanwhile
            continue
    return found


class DiskYield:
    def __init__(self, builds: Path, device: Path, give: Give) -> None:
        self._device, self._give = device, give
        self._file = Limit(builds / "io.max")
        self._number = (whole(device) / "dev").read_text().strip()
        self.limit: float = UNLIMITED
        self._at = self._looked = time.monotonic()
        self._present = -math.inf
        self.others = neighbours(device)
        self._normal: dict[Path, Normal] = {}
        self._borne: float = UNLIMITED
        self._late: set[Path] = set()
        """What waited too long in the last sample."""
        self._unknown: set[Path] = set()
        """What lowered the limit by the fixed time alone."""
        self._moves = Moves()
        self._before = self._read()

    def _read(self) -> dict[Path, DiskStat]:
        return _stats({self._device, *self.others, *shared_disks(self.others)})

    def step(self) -> None:
        now = time.monotonic()
        if now - self._looked >= LOOK_SECONDS:
            self.others, self._looked = neighbours(self._device), now
        stats = self._read()
        span = now - self._at
        was, own = self._before[self._device], stats[self._device]
        # Small I/Os meet the limit by their number.
        rate = max(own.bytes - was.bytes, (own.ios - was.ios) * PIECE) / span
        waits = self._waits(stats, span * 1000)
        if waits:
            self._present = now
        idle = quiet(was, own, rate, self._give.least)
        targets = {device: self._normal_of(device).target_ms(now, self._give) for device in waits}
        waited = {device for device, wait in waits.items() if wait > targets[device]}
        # A wait beside builds that do next to nothing is not their doing. A neighbour with few I/Os never has a normal
        # wait, and its cuts would leave the next build at the least.
        late = set() if idle else waited
        # At the least on a slow disk, the limit stays until the normal wait is known.
        hold = idle and any(not self._normal_of(device).known(now) for device in waited)
        # Near a learned target, one long wait is chance.
        slow = {device for device in late if targets[device] <= self._give.target_ms or device in self._late}
        self._late = late
        others = now - self._present < PRESENT_SECONDS
        last = self.limit
        if not hold:
            self.limit = next_limit(
                self.limit, rate, slow=bool(slow), others=others, borne=self._borne, least=self._give.least_bytes
            )
        if traced(Subsystem.YIELDING):
            self._tell(last, rate, {device: (waits[device], targets[device]) for device in slow})
        if slow:
            self._borne = self.limit
            self._unknown |= {device for device in slow if not self._normal_of(device).known(now)}
        if idle:
            for device, wait in waits.items():
                # One that is still on its way says how long the sample was.
                if stats[device].ios > self._before[device].ios:
                    self._normal_of(device).learn(now, wait)
        if found := {device for device in self._unknown if self._normal_of(device).known(now)}:
            self._unknown -= found
            self._borne = UNLIMITED  # Their cuts said nothing about the builds.
        self._at, self._before = now, stats
        self._write(None if self.limit >= UNLIMITED else self.limit)

    def _tell(self, last: float, rate: float, slow: Mapping[Path, tuple[float, float]]) -> None:
        """Each cut, with the neighbours that caused it, and the larger rises."""
        if self._moves.due(self.limit, always=self.limit < last):
            tell(
                Subsystem.YIELDING,
                "disk_limit",
                ios=self._ios(self.limit),
                ios_before=self._ios(last),
                builds_ios=round(rate / PIECE),
                waited={
                    _label(device): {"ms": round(wait, 2), "allowed_ms": round(target, 2)}
                    for device, (wait, target) in slow.items()
                },
            )

    def _ios(self, limit: float) -> int | None:
        """I/Os each second; ``None``: no limit."""
        return None if limit >= UNLIMITED else max(self._give.least_ios, math.ceil(limit / PIECE))

    def _normal_of(self, device: Path) -> Normal:
        return self._normal.setdefault(device, Normal())

    def _waits(self, stats: Mapping[Path, DiskStat], span_ms: float) -> dict[Path, float]:
        """How long each neighbour waited, and beside a partition how long the disk's flushes took."""
        waits = {
            device: wait
            for device, stat in stats.items()
            if device in self.others and device in self._before
            if (wait := waited_ms(self._before[device], stat, span_ms)) is not None
        }
        if waits:
            for disk in shared_disks(self.others) & stats.keys() & self._before.keys():
                if stats[disk].flushes > self._before[disk].flushes:
                    waits[disk] = flushed_ms(self._before[disk], stats[disk])
        return waits

    def _write(self, limit: float | None) -> None:
        size = "max" if limit is None else str(math.ceil(limit))
        ios = "max" if limit is None else str(self._ios(limit))
        self._file.write(f"{self._number} rbps={size} wbps={size} riops={ios} wiops={ios}")

    def lift(self) -> None:
        self._write(None)


async def keep(directory: Path, give: Give) -> None:
    """Move the I/O limit of every build of this process until cancelled, on the device that holds *directory*."""
    builds = await anyio.to_thread.run_sync(cgroup.builds)
    if builds is None or not await anyio.Path(builds / "io.max").exists():
        _log.warning("disk_yield_off", reason="no delegated cgroup with an io controller")
        return
    device = await anyio.to_thread.run_sync(device_of, directory)
    if device is None:
        _log.warning("disk_yield_off", reason="the file system names no block device", directory=str(directory))
        return
    limit = await anyio.to_thread.run_sync(DiskYield, builds, device, give)
    _log.info(
        "disk_yield_on", cgroup=str(builds), device=device.name, others=sorted(other.name for other in limit.others)
    )
    await steer(builds, limit.step, limit.lift, SAMPLE_SECONDS, IDLE_SECONDS)
