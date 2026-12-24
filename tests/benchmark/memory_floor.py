"""Which cgroup mechanism ends a memory-eating build before its machine stalls (nixidae/nixidae#1544).

Runs as root in a systemd unit with ``Delegate=yes``, in a guest of its own: ``tests/derivations/memory-floor``. Never
on a machine that does other work.

The cgroups below the unit::

    guard/     this process: the guard and the samplers
    node/      the machine's other work: a server that reads a mapped file, and holds memory of its own
    builds/    one cgroup per build

A run starts the node's work, then a build that eats memory at a fixed rate, and applies one :class:`Variant`. The
report says how long the node's work stood still, how low ``MemAvailable`` went, and when the build was gone.
"""

from __future__ import annotations

import argparse
import contextlib
import json
import mmap
import os
import random
import select
import signal
import subprocess
import sys
import threading
import time
from dataclasses import asdict, dataclass, field
from enum import StrEnum
from itertools import pairwise
from pathlib import Path
from typing import Final

MIB: Final = 1024 * 1024
ROOT: Final = Path("/sys/fs/cgroup")
BEAT: Final = 0.1
"""Seconds between two beats of a sampler. A gap past it is time in which the process did not run."""
WORKING_SET_MIB: Final = 1024
"""The mapped file the node's server reads: page cache that the machine must not lose."""
SERVER_ANON_MIB: Final = 512
SAMPLE: Final = 0.1
"""Seconds between two reads of the guard."""
POD_OOM_SCORE_ADJ: Final = 900
"""A burstable pod's, by the kubelet: 1000 less the share of the machine's memory it requests, in thousandths."""
BUILD_OOM_SCORE_ADJ: Final = 999
"""The builder's that requested 128 MiB (nixidae/nixidae#1544)."""


class Variant(StrEnum):
    """What bounds the builds."""

    NONE = "none"
    """Nothing: a pod without a memory limit."""
    BUILD_MAX = "build-max"
    """``memory.max`` on the one build, at a fixed size, as a build pod's limit."""
    BUILDS_MAX = "builds-max"
    """``memory.max`` on the parent of every build, at ``MemTotal`` less the floor, written once."""
    FLOOR_MAX = "floor-max"
    """The same, moved as the machine's free memory moves."""
    FLOOR_HIGH = "floor-high"
    """``memory.high`` moved the same way: the build is throttled, and nothing kills it."""
    WATCH_KILL = "watch-kill"
    """No limit. The guard reads ``MemAvailable`` and writes ``cgroup.kill`` under the floor."""
    PSI_KILL = "psi-kill"
    """No limit. A PSI trigger on the machine's memory wakes the guard, which writes ``cgroup.kill``."""


class Scenario(StrEnum):
    EATER = "eater"
    """The build eats until something stops it."""
    NEIGHBOUR = "neighbour"
    """The build holds a steady amount, and the node's own work grows."""


@dataclass
class Report:
    """One run. Memory in MiB, times in seconds from the start of the growth."""

    variant: str
    scenario: str
    swap: bool
    rate_mib_s: int
    floor_mib: int
    total_mib: int
    build_gone_at: float | None = None
    build_peak_mib: int = 0
    oom_kills: int = 0
    min_available_mib: int = 0
    under_floor_seconds: float = 0.0
    server_gap_max: float = 0.0
    """The longest time the node's server gave no beat."""
    server_stalled_seconds: float = 0.0
    """The sum of the server's gaps over one second."""
    exec_max: float = 0.0
    """The longest start of a new process on the machine."""
    guard_gap_max: float = 0.0
    psi_full_seconds: float = 0.0
    """Growth of the machine's ``memory`` ``full`` stall time."""
    swapped_out_mib: int = 0
    node_oom_kills: int = 0
    timeline: list[tuple[float, int, int]] = field(default_factory=list)
    """Second, ``MemAvailable``, and the builds' ``memory.current``."""


def meminfo() -> dict[str, int]:
    """``/proc/meminfo`` in KiB."""
    fields = (line.split() for line in Path("/proc/meminfo").read_text().splitlines())
    return {words[0].rstrip(":"): int(words[1]) for words in fields}


def available_mib() -> int:
    return meminfo()["MemAvailable"] // 1024


def counter(path: Path, key: str) -> int:
    for line in path.read_text().splitlines():
        words = line.split()
        if words[0] == key:
            return int(words[1])
    return 0


def memory_full_us() -> int:
    line = next(line for line in Path("/proc/pressure/memory").read_text().splitlines() if line.startswith("full"))
    return int(line.rsplit("total=", 1)[1])


def own_cgroup() -> Path:
    text = Path("/proc/self/cgroup").read_text()
    return ROOT / next(line[3:] for line in text.splitlines() if line.startswith("0::")).lstrip("/")


def delegate(unit: Path) -> tuple[Path, Path]:
    """The ``node`` and ``builds`` cgroups below *unit*, with the memory controller on; this process goes to ``guard``."""
    leaf = unit / "guard"
    leaf.mkdir(exist_ok=True)
    (leaf / "cgroup.procs").write_text(str(os.getpid()))
    (unit / "cgroup.subtree_control").write_text("+memory")
    node, builds = unit / "node", unit / "builds"
    for path in (node, builds):
        path.mkdir(exist_ok=True)
    (builds / "cgroup.subtree_control").write_text("+memory")
    return node, builds


def child(role: str, cgroup: Path, *arguments: str) -> subprocess.Popen[bytes]:
    """This script in another *role*, in *cgroup* before it allocates anything."""
    return subprocess.Popen([sys.executable, __file__, role, str(cgroup), *arguments])


def join(cgroup: Path, oom_score_adj: int = POD_OOM_SCORE_ADJ) -> None:
    (cgroup / "cgroup.procs").write_text(str(os.getpid()))
    Path("/proc/self/oom_score_adj").write_text(str(oom_score_adj))


def eat(cgroup: Path, rate_mib_s: int, up_to_mib: int, after: float) -> None:
    """A build: *up_to_mib* of anonymous memory at *rate_mib_s*, then sleep."""
    join(
        cgroup,
        BUILD_OOM_SCORE_ADJ if cgroup.parent.name == "builds" else POD_OOM_SCORE_ADJ,
    )
    time.sleep(after)
    block = 8
    held: list[mmap.mmap] = []
    started = time.monotonic()
    page = os.urandom(MIB)
    while len(held) * block < up_to_mib:
        area = mmap.mmap(-1, block * MIB)
        for at in range(block):
            area[at * MIB : (at + 1) * MIB] = page
        held.append(area)
        ahead = len(held) * block / rate_mib_s - (time.monotonic() - started)
        if ahead > 0:
            time.sleep(ahead)
    time.sleep(3600)


def serve(cgroup: Path, data: Path, beats: Path) -> None:
    """The node's work: every beat, read random pages of a mapped file and of its own memory, and write the time."""
    join(cgroup)
    own = mmap.mmap(-1, SERVER_ANON_MIB * MIB)
    for at in range(0, len(own), mmap.PAGESIZE):
        own[at] = 1
    choose = random.Random(1)
    with data.open("rb") as file, beats.open("w", buffering=1) as out:
        mapped = mmap.mmap(file.fileno(), 0, prot=mmap.PROT_READ)
        total = 0
        for at in range(0, len(mapped), mmap.PAGESIZE):
            total += mapped[at]
        while True:
            for _ in range(200):
                total += mapped[choose.randrange(len(mapped))]
                total += own[choose.randrange(len(own))]
            out.write(f"{time.monotonic()}\n")
            time.sleep(BEAT)


@dataclass
class Guard:
    """Applies one variant until :attr:`stop`."""

    variant: Variant
    builds: Path
    floor_mib: int
    build_max_mib: int
    stop: threading.Event = field(default_factory=threading.Event)
    gap_max: float = 0.0

    def prepare(self, build: Path) -> None:
        (build / "memory.oom.group").write_text("1")
        if self.variant is Variant.BUILD_MAX:
            (build / "memory.max").write_text(str(self.build_max_mib * MIB))
            (build / "memory.swap.max").write_text("0")
        elif self.variant is Variant.BUILDS_MAX:
            total = meminfo()["MemTotal"] // 1024
            (self.builds / "memory.max").write_text(str((total - self.floor_mib) * MIB))
            (self.builds / "memory.swap.max").write_text("0")
        elif self.variant in (Variant.FLOOR_MAX, Variant.FLOOR_HIGH):
            (self.builds / "memory.swap.max").write_text("0")

    def kill(self) -> None:
        for build in self.builds.iterdir():
            if build.is_dir():
                (build / "cgroup.kill").write_text("1")

    def move(self) -> None:
        """The builds may hold what they hold now, plus what the machine has free above the floor."""
        room = available_mib() - self.floor_mib
        current = int((self.builds / "memory.current").read_text()) // MIB
        limit = max(0, current + room)
        name = "memory.max" if self.variant is Variant.FLOOR_MAX else "memory.high"
        (self.builds / name).write_text(str(limit * MIB))

    def run(self) -> None:
        if self.variant is Variant.PSI_KILL:
            return self.wait_for_pressure()
        last = time.monotonic()
        while not self.stop.wait(SAMPLE):
            now = time.monotonic()
            self.gap_max = max(self.gap_max, now - last - SAMPLE)
            last = now
            if self.variant in (Variant.FLOOR_MAX, Variant.FLOOR_HIGH):
                self.move()
            elif self.variant is Variant.WATCH_KILL and available_mib() < self.floor_mib:
                self.kill()
        return None

    def wait_for_pressure(self) -> None:
        fd = os.open("/proc/pressure/memory", os.O_RDWR | os.O_NONBLOCK)
        # 100 ms of `some` stall in any 1 s.
        os.write(fd, b"some 100000 1000000\0")
        poll = select.poll()
        poll.register(fd, select.POLLPRI)
        while not self.stop.is_set():
            if poll.poll(200):
                self.kill()
        os.close(fd)


def measure_exec(report: Report, stop: threading.Event) -> None:
    while not stop.wait(BEAT):
        started = time.monotonic()
        # A new process reads its program from the page cache, which is what a thrashing machine lost.
        subprocess.run(["/bin/sh", "-c", ":"], check=False)
        report.exec_max = max(report.exec_max, time.monotonic() - started)


def gaps(beats: Path, since: float, until: float) -> list[float]:
    times = [float(line) for line in beats.read_text().splitlines()[:-1]]
    inside = [since, *(at for at in times if since <= at <= until), until]
    return [b - a for a, b in pairwise(inside)]


def clear(path: Path) -> None:
    (path / "cgroup.kill").write_text("1")
    for _ in range(200):
        with contextlib.suppress(OSError):
            path.rmdir()
            return
        time.sleep(0.05)


def run(
    variant: Variant,
    scenario: Scenario,
    *,
    rate: int,
    floor: int,
    build_max: int,
    seconds: float,
    data: Path,
) -> Report:
    unit = own_cgroup()
    unit = unit.parent if unit.name == "guard" else unit
    node, builds = delegate(unit)
    for name in ("memory.max", "memory.high", "memory.swap.max"):
        (builds / name).write_text("max")
    build = builds / "build-1"
    build.mkdir()
    server_cgroup = node / "server"
    info = meminfo()
    report = Report(variant, scenario, info["SwapTotal"] > 0, rate, floor, info["MemTotal"] // 1024)
    guard = Guard(variant, builds, floor, build_max)
    guard.prepare(build)
    beats = Path("/run/memory-floor-beats")
    beats.unlink(missing_ok=True)
    (node / "cgroup.subtree_control").write_text("+memory")
    server_cgroup.mkdir()
    server = child("serve", server_cgroup, str(data), str(beats))
    while not beats.exists() or not beats.read_text():
        time.sleep(0.2)
    neighbour_cgroup = node / "neighbour"
    neighbour_cgroup.mkdir()
    settled = available_mib()
    neighbour: subprocess.Popen[bytes] | None = None
    if scenario is Scenario.EATER:
        builder = child("eat", build, str(rate), str(1 << 20), "0")
    else:
        # The build takes half of what is free, and the neighbour then wants three quarters of it.
        builder = child("eat", build, str(4 * rate), str(settled // 2), "0")
        while int((build / "memory.current").read_text()) // MIB < settled // 2 - 64 and builder.poll() is None:
            time.sleep(0.1)
        neighbour = child("eat", neighbour_cgroup, str(rate), str(settled * 3 // 4), "0")
    full_before, swapped_before = (
        memory_full_us(),
        counter(Path("/proc/vmstat"), "pswpout"),
    )
    oom_before = counter(Path("/proc/vmstat"), "oom_kill")
    stop = threading.Event()
    threads = [
        threading.Thread(target=guard.run),
        threading.Thread(target=measure_exec, args=(report, stop)),
    ]
    started = time.monotonic()
    for thread in threads:
        thread.start()
    report.min_available_mib = settled
    last = started
    while (now := time.monotonic()) - started < seconds:
        free, held = (
            available_mib(),
            int((builds / "memory.current").read_text()) // MIB,
        )
        report.min_available_mib = min(report.min_available_mib, free)
        report.under_floor_seconds += now - last if free < floor else 0.0
        report.guard_gap_max = max(report.guard_gap_max, now - last - BEAT)
        report.timeline.append((round(now - started, 2), free, held))
        last = now
        if builder.poll() is not None and report.build_gone_at is None:
            report.build_gone_at = round(now - started, 2)
        # Ten quiet seconds after the build is gone show what the machine needs to recover.
        if report.build_gone_at is not None and now - started - report.build_gone_at > 10 and neighbour is None:
            break
        time.sleep(BEAT)
    ended = time.monotonic()
    guard.stop.set()
    stop.set()
    for thread in threads:
        thread.join()
    held_back = gaps(beats, started, ended)
    report.server_gap_max = round(max(held_back), 2)
    report.server_stalled_seconds = round(sum(gap for gap in held_back if gap > 1), 2)
    report.exec_max = round(report.exec_max, 2)
    report.guard_gap_max = round(max(report.guard_gap_max, guard.gap_max), 2)
    report.under_floor_seconds = round(report.under_floor_seconds, 1)
    report.psi_full_seconds = round((memory_full_us() - full_before) / 1e6, 2)
    report.swapped_out_mib = (counter(Path("/proc/vmstat"), "pswpout") - swapped_before) * mmap.PAGESIZE // MIB
    report.build_peak_mib = int((build / "memory.peak").read_text()) // MIB
    report.oom_kills = counter(build / "memory.events", "oom_kill")
    report.node_oom_kills = counter(Path("/proc/vmstat"), "oom_kill") - oom_before - report.oom_kills
    for path in (builds, node):
        (path / "memory.high").write_text("max")
        (path / "memory.max").write_text("max")
    for path in (build, server_cgroup, neighbour_cgroup):
        clear(path)
    for process in (builder, server, neighbour):
        if process is not None:
            process.wait()
    return report


def arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--variant", type=Variant, required=True)
    parser.add_argument("--scenario", type=Scenario, default=Scenario.EATER)
    parser.add_argument("--rate", type=int, default=600, help="MiB/s the build eats")
    parser.add_argument("--floor", type=int, default=1024, help="MiB the machine keeps free")
    parser.add_argument(
        "--build-max",
        type=int,
        default=2048,
        help="MiB of the build's own limit (build-max)",
    )
    parser.add_argument("--seconds", type=float, default=60.0)
    parser.add_argument("--data", type=Path, required=True, help="the file the node's server maps")
    parser.add_argument("--out", type=Path, required=True)
    return parser.parse_args()


def main() -> None:
    if len(sys.argv) > 1 and sys.argv[1] == "eat":
        eat(Path(sys.argv[2]), int(sys.argv[3]), int(sys.argv[4]), float(sys.argv[5]))
        return
    if len(sys.argv) > 1 and sys.argv[1] == "serve":
        serve(Path(sys.argv[2]), Path(sys.argv[3]), Path(sys.argv[4]))
        return
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(1))
    options = arguments()
    if not options.data.exists():
        with options.data.open("wb") as file:
            for _ in range(WORKING_SET_MIB):
                file.write(os.urandom(MIB))
    report = run(
        options.variant,
        options.scenario,
        rate=options.rate,
        floor=options.floor,
        build_max=options.build_max,
        seconds=options.seconds,
        data=options.data,
    )
    options.out.write_text(json.dumps(asdict(report)))


if __name__ == "__main__":
    main()
