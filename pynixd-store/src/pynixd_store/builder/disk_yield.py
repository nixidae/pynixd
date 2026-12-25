"""Let builds use a disk freely while nothing else does, and give way when others wait for it (nixidae/nixidae#1544).

``ioprio`` and ``io.weight`` need an I/O scheduler that reads them. An NVMe disk has none by default, and there a build
that wrote took the ``fdatasync`` of another process from 0.4 ms to 40 ms. ``io.max`` works on every disk, and
:func:`keep` moves it.

Only for a store on a file system of its own. On a shared one the limit does harm: the journal's commit, which the other
process waits for, waits for the data of the build that the limit holds back. That took the 99th percentile from 56 ms
to 184 ms.

The store's device may be a partition, or a volume in an LVM group on LUKS on a disk. The kernel keeps a ``stat`` for each
device, so the other partitions and volumes on the same disk tell how long the others wait, wherever on the way that
is: LUKS has a queue of its own, in which they waited 0.3 s while the disk below looked fast. A partition's ``stat``
has no flushes, though. The kernel counts them for the whole disk (``blk_account_io_flush``), and on a disk with a write
cache an ``fdatasync`` waits for little else: others waited 0.2 s, and their partition said 10 ms. So beside another
partition the disk's flushes count too, whoever asked for them.
"""

from __future__ import annotations

import math
import os
import time
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Final

import anyio
import anyio.to_thread
import structlog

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
"""Bytes each second that builds keep."""
PIECE: Final = 256 * 1024
"""One I/O for so many bytes of the limit. The kernel counts bytes when it lets a write go, and XFS sends 100 MB of a
file as one write: all of it reached the disk at once, and others waited 60 ms. The disk's queue splits that write, and
the kernel counts each piece as an I/O. A volume does not split it, so there this does nothing."""
UNLIMITED: Final = 1 << 40
LIFT: Final = 4
"""How fast a limit rises with no others, each sample: from the least to none in 2 s."""
RISE: Final = 1.05
"""How fast a limit rises beside others, each sample. Each rise ends where they wait again."""

_log = structlog.get_logger(__name__)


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
    """How long a flush of one disk took between the two."""
    return (now.flush_ms - before.flush_ms) / max(1, now.flushes - before.flushes)


def next_limit(last: float, rate: float, wait_ms: float, target_ms: float, *, others: bool) -> float:
    """The bytes each second that builds may read, and may write, after *last* and a use of *rate*."""
    if not others:
        return min(UNLIMITED, last * LIFT)
    if wait_ms > target_ms:
        return max(LEAST, min(last, max(rate, LEAST)) / 2)
    # A limit that the builds do not reach says nothing about what the disk bears.
    return min(UNLIMITED, last * RISE) if rate > last / 2 else last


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


def device_of(store: Path) -> Path | None:
    """The directory in ``/sys/devices`` of the device that holds *store*; ``None`` for one with no device, as btrfs."""
    number = store.stat().st_dev
    device = SYS_BLOCK / f"{os.major(number)}:{os.minor(number)}"
    return device.resolve() if device.exists() else None


def _stats(devices: set[Path]) -> dict[Path, DiskStat]:
    found = {}
    for device in devices:
        try:
            found[device] = disk_stat((device / "stat").read_text())
        except OSError:  # a volume that went meanwhile
            continue
    return found


class DiskYield:
    def __init__(self, builds: Path, device: Path, target_ms: float) -> None:
        self._device, self._target = device, target_ms
        self._file = Limit(builds / "io.max")
        self._number = (whole(device) / "dev").read_text().strip()
        self.limit: float = UNLIMITED
        self._at = self._looked = time.monotonic()
        self._present = -math.inf
        self.others = neighbours(device)
        self._before = self._read()

    def _read(self) -> dict[Path, DiskStat]:
        return _stats({self._device, *self.others, *shared_disks(self.others)})

    def step(self) -> None:
        now = time.monotonic()
        if now - self._looked >= LOOK_SECONDS:
            self.others, self._looked = neighbours(self._device), now
        stats = self._read()
        span = now - self._at
        waits = self._waits(stats, span * 1000)
        if waits:
            self._present = now
        was, own = self._before[self._device], stats[self._device]
        # Small I/Os meet the limit by their number.
        rate = max(own.bytes - was.bytes, (own.ios - was.ios) * PIECE) / span
        others = now - self._present < PRESENT_SECONDS
        self.limit = next_limit(self.limit, rate, max(waits, default=0.0), self._target, others=others)
        self._at, self._before = now, stats
        self._write(None if self.limit >= UNLIMITED else self.limit)

    def _waits(self, stats: Mapping[Path, DiskStat], span_ms: float) -> list[float]:
        seen = [
            waited_ms(self._before[device], stat, span_ms)
            for device, stat in stats.items()
            if device in self.others and device in self._before
        ]
        waits = [wait for wait in seen if wait is not None]
        if waits:
            both = shared_disks(self.others) & stats.keys() & self._before.keys()
            waits += [flushed_ms(self._before[disk], stats[disk]) for disk in both]
        return waits

    def _write(self, limit: float | None) -> None:
        size, ios = ("max", "max") if limit is None else (math.ceil(limit), math.ceil(limit / PIECE))
        self._file.write(f"{self._number} rbps={size} wbps={size} riops={ios} wiops={ios}")

    def lift(self) -> None:
        self._write(None)


async def keep(store: Path, target_ms: float) -> None:
    """Move the I/O limit of every build of this process until cancelled, on the device that holds *store*."""
    builds = await anyio.to_thread.run_sync(cgroup.builds)
    if builds is None or not await anyio.Path(builds / "io.max").exists():
        _log.warning("disk_yield_off", reason="no delegated cgroup with an io controller")
        return
    device = await anyio.to_thread.run_sync(device_of, store)
    if device is None:
        _log.warning("disk_yield_off", reason="the store's file system names no block device", store=str(store))
        return
    limit = await anyio.to_thread.run_sync(DiskYield, builds, device, target_ms)
    _log.info(
        "disk_yield_on", cgroup=str(builds), device=device.name, others=sorted(other.name for other in limit.others)
    )
    await steer(builds, limit.step, limit.lift, SAMPLE_SECONDS, IDLE_SECONDS)
