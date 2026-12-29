"""What builds take from work outside their pod, with and without each moving limit (nixidae/nixidae#1544).

Runs as root in a guest of its own: ``tests/derivations/best-effort``. Never on a machine that does other work.

The cgroups are those the kubelet makes on a node of two cores, and only the ratios count::

    kubepods/                       every pod: cpu.weight 79
      burstable/builder/container/  the builder's container, 250m: cpu.weight 10
        pynixd/  builds/            as pynixd makes them itself (``cgroup.builds``)
      besteffort/other/             a pod that asks for nothing: cpu.weight 1
    service/                        a service of the node: cpu.weight 100
    builds.slice/unit/              a unit that the node gives to the builds: cpu.idle (``pressure.builds_parent``)

The builder is a process that runs pynixd's own loops. A build is a process of this script, with the priority that
pynixd gives one (``child.py``). One case is one JSON object on stdout.
"""

from __future__ import annotations

import contextlib
import ctypes
import itertools
import json
import math
import mmap
import os
import random
import shutil
import signal
import subprocess
import sys
import time
from dataclasses import asdict, dataclass
from enum import StrEnum
from pathlib import Path
from typing import TYPE_CHECKING, Final

import anyio

from pynixd_store.builder import cgroup, cpu_yield, disk_yield, memory_floor, swap_hold
from pynixd_store.builder.child import _lowest_priority, _raise_oom_score

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable, Iterator

MIB: Final = 1024 * 1024
ROOT: Final = Path("/sys/fs/cgroup")
KUBEPODS: Final = ROOT / "kubepods"
CONTAINER: Final = KUBEPODS / "burstable/builder/container"
LEAF: Final = CONTAINER / cgroup.LEAF
BUILDS: Final = CONTAINER / cgroup.BUILDS
BUILD: Final = BUILDS / "build-1"
POD: Final = KUBEPODS / "besteffort/other"
SERVICE: Final = ROOT / "service"
BEHIND: Final = ROOT / "builds.slice/unit"
WEIGHTS: Final = {
    KUBEPODS: 79,
    KUBEPODS / "burstable": 10,
    KUBEPODS / "burstable/builder": 10,
    KUBEPODS / "besteffort": 1,
    POD: 1,
    SERVICE: 100,
}
READY: Final = Path("/run/best-effort-ready")
SAMPLES: Final = Path("/run/best-effort-samples")
SMALL: Final = Path("/run/best-effort-small")
SMALL_FILES: Final = 500
READ: Final = Path("/run/best-effort-read")
FRAGMENTED: Final = Path("/run/best-effort-fragmented")
PIECE: Final = 64 * 1024
HELD: Final = Path("/run/best-effort-held")
SETTLE: Final = 3.0
"""Seconds before a measurement starts: a limit finds its place within one or two."""
IDLE_MIB: Final = 500
"""What the node's service holds and does not touch again: the first that the kernel swaps out."""
FLOOR_MIB: Final = 1024
CROWD_MIB: Final = 4200
RESERVED_MIB: Final = 3200
"""The protection of all pods, as the kubelet sets it with ``memoryReservationPolicy: TieredReservation``: the sum of the
requests, hard for all together, and again soft for the burstable ones."""
PROGRAM_MIB: Final = 300
"""The file that the node's service reads all the time, as it does its own program."""
OUTSIDE_MIB: Final = 1300
"""Page cache that belongs to no pod."""
IN_USE_MIB: Final = 150
"""All the page cache of the pods. They read it again every few seconds."""
MUCH_IN_USE_MIB: Final = 1000
UNUSED_MIB: Final = 500
"""All the page cache of the pods, read once. The rest of the machine's is in use then."""
FREE_MIB: Final = 450
"""Less than the floor, by more than :data:`UNUSED_MIB` and less than :data:`MUCH_IN_USE_MIB`."""
SWAPPINESS: Final = Path("/proc/sys/vm/swappiness")
LRU_GEN: Final = Path("/sys/kernel/mm/lru_gen/enabled")
SAVED: Final = Path("/run/best-effort-swappiness")


class Frees(StrEnum):
    """Whose page cache gives way when the machine is short of free memory."""

    NOBODY = "nobody"
    MACHINE = "machine"
    """A plain loop that asks at the root of the cgroups: what pynixd must not do."""
    PODS = "pods"


class Beside(StrEnum):
    NOBODY = "nobody"
    POD = "pod"
    SERVICE = "service"


class Eats(StrEnum):
    MEMORY = "memory"
    TMPFS = "tmpfs"
    CACHE = "cache"
    """It writes files on a disk."""


class Pods(StrEnum):
    """What pods do with their page cache."""

    USE_LITTLE = "little"
    USE_MUCH = "much"
    USE_NONE = "unused"


@dataclass(frozen=True, slots=True)
class Cpu:
    limit: bool
    beside: Beside
    build_cores: float
    other_cores: float
    pynixd_late_ms_p50: float
    pynixd_late_ms_p99: float
    """How late a loop of pynixd's own cgroup wakes up and does 1 ms of work."""
    behind: bool = False
    """The builds run below :data:`BEHIND`, not in the pod."""
    case: str = "cpu"


@dataclass(frozen=True, slots=True)
class Memory:
    limit: bool
    eats: Eats
    swapped_out_mib: int
    """By the whole machine. The builds have no swap, so all of it is others'."""
    lowest_available_mib: int
    settings: tuple[str, str]
    """What :func:`kernel_settings` said while the build ran."""
    case: str = "memory"


@dataclass(frozen=True, slots=True)
class Crowded:
    """Other work that needs more memory than there is for it, but not more than with swap."""

    limit: bool
    build_killed: bool
    others_killed: int
    swapped_out_mib: int
    settings: tuple[str, str]
    case: str = "crowded"


@dataclass(frozen=True, slots=True)
class Reserved:
    """A service of the node, while a pod's page cache fills a node that protects the memory of its pods."""

    frees: Frees
    read_again_mib: int
    """What the service read from the disk again, because its page cache was taken."""
    free_mib: int
    """At the end."""
    case: str = "reserved"


@dataclass(frozen=True, slots=True)
class Outside:
    """Pods whose page cache is not all of the machine's."""

    build: bool
    pods: Pods
    cache_mib: int
    """The page cache of the pods."""
    read_again_mib: int
    """What the pods read from the disk again, because their page cache was taken."""
    swapped_out_mib: int
    short_mib: int
    """What the free memory lacked of the floor before the builder came."""
    free_mib: int
    available_mib: int
    """Both at the end."""
    case: str = "outside"


@dataclass(frozen=True, slots=True)
class Disk:
    limit: bool
    build: bool
    other: bool
    storage: bool
    """Beside a storage service on a volume of its own."""
    syncs: int
    sync_ms_p50: float
    sync_ms_p99: float
    build_mib_s: float
    build_small_s: float
    """Small files that the build synced each second."""
    build_ios_limit_p50: float
    """The builds' ``wiops``, by its median over the measurement; 0: there was no limit."""
    least_share: float
    """The part of the measurement for which builds had the least that they keep."""
    case: str = "disk"


# The processes ------------------------------------------------------------------------------------------------------


def spin() -> None:
    while True:
        pass


def beat() -> None:
    """A server's loop. Writes how late each turn ended, in seconds."""
    with SAMPLES.open("w", buffering=1) as out:
        while True:
            begun = time.monotonic()
            time.sleep(0.01)
            until = time.process_time() + 0.001
            while time.process_time() < until:
                pass
            out.write(f"{time.monotonic() - begun - 0.011}\n")


def sync(directory: str) -> None:
    """etcd's log: 2 KiB and an ``fdatasync``, 50 times each second. Writes how long each took."""
    with SAMPLES.open("w", buffering=1) as out, Path(directory, "wal").open("wb", buffering=0) as log:
        while True:
            begun = time.monotonic()
            log.write(b"x" * 2048)
            os.fdatasync(log.fileno())
            out.write(f"{time.monotonic() - begun}\n")
            time.sleep(0.02)


def write_files(directory: str) -> None:
    """Overwrites a file in place, page cache first. A truncated one would drop what no disk has seen yet."""
    page = os.urandom(MIB)
    with Path(directory, "output").open("wb", buffering=0) as out:
        while True:
            for _ in range(150):
                out.write(page)
            os.fdatasync(out.fileno())
            out.seek(0)


def write_small(directory: str) -> None:
    """A database's checkpoint, again and again: one page in each of its files, and an ``fsync`` of each."""
    page = os.urandom(8192)
    files = [
        os.open(Path(directory, f"small-{number}"), os.O_WRONLY | os.O_CREAT, 0o600) for number in range(SMALL_FILES)
    ]
    with SMALL.open("w", buffering=1) as out:
        while True:
            for file in files:
                os.pwrite(file, page, 0)
            for file in files:
                os.fsync(file)
                out.write("1\n")


def store_objects(volume: str) -> None:
    """A storage service with a volume of its own: 1 MiB at a time, past the page cache, 20 times each second."""
    area = mmap.mmap(-1, MIB)
    area[:] = os.urandom(MIB)
    out = os.open(volume, os.O_WRONLY | os.O_DIRECT)
    for number in itertools.count():
        begun = time.monotonic()
        os.pwrite(out, area, number % 32 * MIB)
        time.sleep(max(0.0, 0.05 - (time.monotonic() - begun)))


def paced(mib: int, rate: int) -> Iterator[bytes]:
    """*mib* pages of one MiB, at *rate* each second."""
    page, begun = os.urandom(MIB), time.monotonic()
    for done in range(1, mib + 1):
        yield page
        if (ahead := done / rate - (time.monotonic() - begun)) > 0:
            time.sleep(ahead)


def hold(mib: str, rate: str) -> None:
    held = []
    for page in paced(int(mib), int(rate)):
        area = mmap.mmap(-1, MIB, flags=mmap.MAP_PRIVATE | mmap.MAP_ANONYMOUS)
        area[:] = page
        held.append(area)
    (HELD / str(os.getpid())).touch()
    signal.pause()


def fill(path: str, mib: str, rate: str) -> None:
    with Path(path).open("wb", buffering=0) as out, contextlib.suppress(OSError):  # a full tmpfs is an end too
        for page in paced(int(mib), int(rate)):
            out.write(page)
    signal.pause()


def fragment(mib: str) -> None:
    """Leaves one page of each 64 KiB in use, where the kernel may not move it, as its own tables are on a node that ran
    for days. A new guest has free memory in large blocks, and there nothing is swapped out."""
    Path("/proc/sys/vm/compact_unevictable_allowed").write_text("0")
    area = mmap.mmap(-1, int(mib) * MIB, flags=mmap.MAP_PRIVATE | mmap.MAP_ANONYMOUS)
    area.madvise(mmap.MADV_NOHUGEPAGE)
    for at in range(0, len(area), mmap.PAGESIZE):
        area[at] = 1
    libc = ctypes.CDLL(None, use_errno=True)
    start = ctypes.addressof(ctypes.c_char.from_buffer(area))
    for at in range(0, len(area), PIECE):
        if libc.mlock(ctypes.c_void_p(start + at), mmap.PAGESIZE):
            raise OSError(ctypes.get_errno(), "mlock")
        area.madvise(mmap.MADV_DONTNEED, at + mmap.PAGESIZE, PIECE - mmap.PAGESIZE)
    FRAGMENTED.touch()
    signal.pause()


def read_again(path: str, pause: str = "0.2") -> None:
    """A server that reads all of a mapped file, for ever: page cache in use."""
    with Path(path).open("rb") as file:
        mapped = mmap.mmap(file.fileno(), 0, prot=mmap.PROT_READ)
        order = list(range(0, len(mapped), mmap.PAGESIZE))
        random.Random(1).shuffle(order)
        for times in itertools.count(1):
            for at in order:
                mapped[at]
            READ.write_text(str(times))
            time.sleep(float(pause))


async def _ask_the_machine() -> None:
    while True:
        short = FLOOR_MIB * MIB - memory_floor.meminfo_bytes(Path("/proc/meminfo").read_text(), "MemFree")
        if short > 0:
            with contextlib.suppress(BlockingIOError):  # it frees less than that
                (ROOT / "memory.reclaim").write_text(f"{short} swappiness=0")
        await anyio.sleep(memory_floor.SAMPLE_SECONDS)


async def _builder(cpu: bool, frees: Frees, floor: bool, hold_swap: bool, store: str) -> None:
    async with anyio.create_task_group() as tg:
        if cpu:
            tg.start_soon(cpu_yield.keep, cpu_yield.LEAST_CORES)
        if floor:
            if frees is Frees.MACHINE:
                tg.start_soon(_ask_the_machine)
            else:
                tg.start_soon(memory_floor.keep, FLOOR_MIB * MIB, KUBEPODS if frees is Frees.PODS else None, None)
        if hold_swap:
            tg.start_soon(swap_hold.keep, SWAPPINESS, LRU_GEN, SAVED)
        if store:
            tg.start_soon(disk_yield.keep, Path(store), disk_yield.Give(2.0))
        with anyio.open_signal_receiver(signal.SIGTERM) as stops:
            READY.touch()
            async for _ in stops:
                tg.cancel_scope.cancel()


def builder(cpu: str, frees: str, floor: str, hold_swap: str, store: str, behind: str) -> None:
    if behind:
        cgroup.place_below(Path(behind))
    if cgroup.builds() is None:
        raise SystemExit("no cgroup for the builds")
    anyio.run(_builder, cpu == "1", Frees(frees), floor == "1", hold_swap == "1", store)


ROLES: Final[dict[str, Callable[..., None]]] = {
    role.__name__: role
    for role in (spin, beat, sync, write_files, write_small, store_objects, hold, fill, fragment, read_again, builder)
}


def enter(where: str) -> None:
    (Path(where) / "cgroup.procs").write_text(str(os.getpid()))
    if Path(where).name == BUILD.name:
        _lowest_priority()
        _raise_oom_score()


# The cases ----------------------------------------------------------------------------------------------------------


@contextlib.contextmanager
def running(*processes: subprocess.Popen[bytes]) -> Iterator[None]:
    try:
        yield
    finally:
        for process in processes:
            process.send_signal(signal.SIGKILL)
        for process in processes:
            process.wait()


def child(where: Path, role: Callable[..., None], *arguments: str) -> subprocess.Popen[bytes]:
    command = [sys.executable, __file__, "--role", role.__name__, str(where), *arguments]
    return subprocess.Popen(command, stdout=sys.stderr)  # stdout is the report


@contextlib.contextmanager
def a_builder(
    *,
    cpu: bool = False,
    frees: Frees = Frees.NOBODY,
    floor: bool = False,
    hold_swap: bool = False,
    store: str = "",
    behind: bool = False,
) -> Iterator[Path]:
    """The cgroup of its builds."""
    READY.unlink(missing_ok=True)
    own = kernel_settings()
    below = str(BEHIND) if behind else ""
    process = child(LEAF, builder, str(int(cpu)), frees, str(int(floor)), str(int(hold_swap)), store, below)
    builds = BUILDS
    try:
        while not READY.exists():
            if process.poll() is not None:
                raise SystemExit("the builder ended")
            time.sleep(0.05)
        if behind:
            [builds] = BEHIND.glob(f"{cgroup.PLACED_PREFIX}*")
        (builds / BUILD.name).mkdir(exist_ok=True)
        yield builds
    finally:
        process.terminate()  # its loops lift their limits
        process.wait()
        left = {name: (builds / name).read_text() for name in ("cpu.max", "memory.max", "io.max")}
        if any(text and not text.startswith("max") for text in left.values()):
            raise SystemExit(f"the builder left a limit: {left}")
        if kernel_settings() != own:
            raise SystemExit(f"the builder left the machine {kernel_settings()}, not {own}")


def kernel_settings() -> tuple[str, str]:
    """The two that the hold moves."""
    return SWAPPINESS.read_text().strip(), LRU_GEN.read_text().strip()


def usage(path: Path) -> float:
    return cgroup.fields((path / "cpu.stat").read_text())["usage_usec"] / 1e6


def stolen_seconds() -> float:
    """CPU time that the test's host gave to others while this guest wanted it. A loaded host shows here."""
    return int(Path("/proc/stat").read_text().split("\n", 1)[0].split()[8]) / os.sysconf("SC_CLK_TCK")


def percentile(values: list[float], share: float) -> float:
    ordered = sorted(values)
    return round(ordered[int((len(ordered) - 1) * share)] * 1000, 1)


def samples(since: int = 0) -> list[float]:
    # The last line may be half written.
    return [float(line) for line in SAMPLES.read_text().splitlines()[since:-1]]


def cpu(*, limit: bool, beside: Beside, behind: bool = False, seconds: float = 8.0) -> Cpu:
    cores = os.cpu_count() or 1
    where = {Beside.NOBODY: None, Beside.POD: POD, Beside.SERVICE: SERVICE}[beside]
    idle = usage(where) if where else 0.0
    with a_builder(cpu=limit, behind=behind) as ours:
        busy = [child(ours / BUILD.name, spin) for _ in range(2 * cores)]
        others = [child(where, spin) for _ in range(cores)] if where else []
        SAMPLES.write_text("")
        with running(*busy, *others, child(LEAF, beat)):
            while not samples():  # on a loaded host its start takes some seconds
                time.sleep(0.1)
            while where and usage(where) - idle < 1:  # until then nothing wants the cores
                time.sleep(0.1)
            time.sleep(SETTLE)
            since, begun = len(samples()), time.monotonic()
            builds, other = usage(ours), usage(where) if where else 0.0
            time.sleep(seconds)
            span = time.monotonic() - begun
            builds, other = usage(ours) - builds, usage(where) - other if where else 0.0
            late = samples(since)
    return Cpu(
        limit,
        beside,
        round(builds / span, 2),
        round(other / span, 2),
        percentile(late, 0.5),
        percentile(late, 0.99),
        behind,
    )


def available_mib() -> int:
    return memory_floor.available_bytes(Path("/proc/meminfo").read_text()) // MIB


def swapped_out_mib() -> int:
    return cgroup.fields(Path("/proc/vmstat").read_text())["pswpout"] * mmap.PAGESIZE // MIB


def _eaten(role: Callable[..., None], arguments: Iterable[str], seconds: float) -> tuple[int, int, tuple[str, str]]:
    """What the machine swapped out while a build ran *role*, the least memory available, and the kernel's settings."""
    before, lowest = swapped_out_mib(), available_mib()
    with running(child(BUILD, role, *arguments)):
        begun = time.monotonic()
        while time.monotonic() - begun < seconds:
            lowest = min(lowest, available_mib())
            time.sleep(0.1)
        settings = kernel_settings()
    return swapped_out_mib() - before, lowest, settings


def memory(*, limit: bool, eats: Eats, data: Path, floor: bool = True, seconds: float = 20.0) -> Memory:
    """The floor holds in every case. *limit* is whether page cache goes ahead of the builds, and the kernel swaps only
    as its last resort. For a build that writes files the first always holds.
    """
    subprocess.run(["swapoff", "-a"], check=True)
    subprocess.run(["swapon", "/dev/disk/by-id/virtio-swap"], check=True)
    working_set, output = data / "working-set", data / "output"
    tmpfs = Path("/dev/shm/build")
    READ.write_text("")
    role: Callable[..., None] = hold if eats is Eats.MEMORY else fill
    arguments = {
        Eats.MEMORY: ("8000", "400"),
        Eats.TMPFS: (str(tmpfs), "8000", "400"),
        Eats.CACHE: (str(output), "3500", "400"),
    }[eats]
    others = []
    if eats is Eats.CACHE:
        FRAGMENTED.unlink(missing_ok=True)
        others = [child(SERVICE, fragment, str(available_mib() - IDLE_MIB - 300))]
        while not FRAGMENTED.exists():
            time.sleep(0.1)
    others += [child(SERVICE, hold, str(IDLE_MIB), "2000"), child(POD, read_again, str(working_set))]
    with running(*others):
        # Before the builder: with its floor kept free, not all of the working set fits.
        while int(READ.read_text() or 0) < 3:
            time.sleep(0.5)
        writes = eats is Eats.CACHE
        frees = Frees.PODS if limit or writes else Frees.NOBODY
        with a_builder(frees=frees, floor=floor, hold_swap=limit):
            time.sleep(SETTLE)
            swapped, lowest, settings = _eaten(role, arguments, seconds)
    output.unlink(missing_ok=True)
    tmpfs.unlink(missing_ok=True)
    return Memory(limit, eats, swapped, lowest, settings)


def reserved(*, frees: Frees, data: Path) -> Reserved:
    program, store = data / "program", data / "store"
    program.write_bytes(os.urandom(PROGRAM_MIB * MIB))
    os.sync()
    # What this script and the test wrote is page cache of the node's services too, and nobody would miss it.
    Path("/proc/sys/vm/drop_caches").write_text("3")
    READ.write_text("")
    protected = [KUBEPODS / "memory.min", KUBEPODS / "burstable/memory.low"]
    for file in protected:
        file.write_text(str(RESERVED_MIB * MIB))
    try:
        with running(child(SERVICE, read_again, str(program))):
            while int(READ.read_text() or 0) < 3:
                time.sleep(0.5)
            before = refaults(SERVICE)
            # A pod fills the node with page cache: pynixd gives its own before it asks for any. The build has it ask.
            with (
                a_builder(frees=frees, floor=True, hold_swap=True),
                running(child(BUILD, hold, "1", "1"), child(POD, fill, str(store), "3500", "400")),
            ):
                time.sleep(30)
                free = memory_floor.meminfo_bytes(Path("/proc/meminfo").read_text(), "MemFree") // MIB
                again = refaults(SERVICE) - before
    finally:
        for file in protected:
            file.write_text("0")
        program.unlink(missing_ok=True)
        store.unlink(missing_ok=True)
    return Reserved(frees, again * mmap.PAGESIZE // MIB, free)


def free_mib() -> int:
    return memory_floor.meminfo_bytes(Path("/proc/meminfo").read_text(), "MemFree") // MIB


def outside(*, build: bool, pods: Pods, data: Path, seconds: float = 25.0) -> Outside:
    cache = {Pods.USE_LITTLE: IN_USE_MIB, Pods.USE_MUCH: MUCH_IN_USE_MIB, Pods.USE_NONE: UNUSED_MIB}[pods]
    subprocess.run(["swapoff", "-a"], check=True)
    subprocess.run(["swapon", "/dev/disk/by-id/virtio-swap"], check=True)
    program, other = data / "program", data / "other"
    sizes = {POD: (program, cache), SERVICE: (other, OUTSIDE_MIB + IN_USE_MIB - cache)}
    for file, mib in sizes.values():
        file.write_bytes(os.urandom(mib * MIB))
    os.sync()
    Path("/proc/sys/vm/drop_caches").write_text("3")
    never = "3600"
    pauses = {POD: never, SERVICE: "0.5"} if pods is Pods.USE_NONE else {POD: "3", SERVICE: never}
    try:
        with running(*(child(where, read_again, str(file), pauses[where]) for where, (file, _) in sizes.items())):
            # Not all: a page that was not dropped stays with this script.
            while any(memory_floor.held(where).cache < 0.9 * mib * MIB for where, (_, mib) in sizes.items()):
                time.sleep(0.5)
            idle = child(SERVICE, hold, str(free_mib() - FREE_MIB), "2000")
            with running(idle):
                wait_held(idle)
                time.sleep(SETTLE)
                short, before, swapped = FLOOR_MIB - free_mib(), read_bytes(POD), swapped_out_mib()
                with a_builder(frees=Frees.PODS, floor=True, hold_swap=True):
                    if build:
                        _eaten(hold, ("8000", "400"), seconds)
                    else:
                        time.sleep(seconds)
                    free, available = free_mib(), available_mib()
                    again, swapped = read_bytes(POD) - before, swapped_out_mib() - swapped
    finally:
        program.unlink(missing_ok=True)
        other.unlink(missing_ok=True)
    return Outside(build, pods, cache, again // MIB, swapped, short, free, available)


def refaults(path: Path) -> int:
    return cgroup.fields((path / "memory.stat").read_text())["workingset_refault_file"]


def read_bytes(path: Path) -> int:
    """From every disk. With the multi-generational LRU, ``workingset_refault_file`` missed up to 294 of 300 MiB."""
    words = (path / "io.stat").read_text().split()
    return sum(int(word.partition("=")[2]) for word in words if word.startswith("rbytes="))


def wait_held(*processes: subprocess.Popen[bytes]) -> None:
    """Until each has all of its memory, or is dead."""
    while any(process.poll() is None and not (HELD / str(process.pid)).exists() for process in processes):
        time.sleep(0.2)


def crowded(*, limit: bool, rate: str) -> Crowded:
    """A service grows until it and the idle one have more than the memory, and less than that with the swap."""
    subprocess.run(["swapoff", "-a"], check=True)
    subprocess.run(["swapon", "/dev/disk/by-id/virtio-swap"], check=True)
    before = swapped_out_mib()
    with a_builder(frees=Frees.PODS if limit else Frees.NOBODY, floor=True, hold_swap=limit):
        build, idle = child(BUILD, hold, "1000", "1000"), child(SERVICE, hold, str(IDLE_MIB), "2000")
        with running(build, idle):
            wait_held(build, idle)
            time.sleep(SETTLE)
            grows = child(SERVICE, hold, str(CROWD_MIB), rate)
            with running(grows):
                wait_held(grows)
                time.sleep(SETTLE)
                killed = [process.poll() is not None for process in (build, idle, grows)]
                settings = kernel_settings()
    return Crowded(limit, killed[0], sum(killed[1:]), swapped_out_mib() - before, settings)


def limited(*, limit: bool) -> Crowded:
    """A service with a limit of its own needs more than that, while the machine has memory free."""
    subprocess.run(["swapoff", "-a"], check=True)
    subprocess.run(["swapon", "/dev/disk/by-id/virtio-swap"], check=True)
    before = swapped_out_mib()
    (SERVICE / "memory.max").write_text(str(700 * MIB))
    try:
        with a_builder(frees=Frees.PODS if limit else Frees.NOBODY, floor=True, hold_swap=limit):
            build = child(BUILD, hold, "200", "1000")
            with running(build):
                wait_held(build)
                grows = child(SERVICE, hold, "1000", "400")
                with running(grows):
                    wait_held(grows)
                    killed = [process.poll() is not None for process in (build, grows)]
                    settings = kernel_settings()
    finally:
        (SERVICE / "memory.max").write_text("max")
    return Crowded(limit, killed[0], sum(killed[1:]), swapped_out_mib() - before, settings, "limited")


def disk(
    *,
    limit: bool,
    build: bool,
    small: bool,
    other: bool,
    storage: Path | None,
    etcd: Path,
    store: Path,
    seconds: float = 10.0,
) -> Disk:
    device = disk_yield.device_of(store)
    if device is None:
        raise SystemExit(f"{store} is on no device")

    def written() -> int:
        return disk_yield.disk_stat((device / "stat").read_text()).bytes

    def small_files() -> int:
        return len(SMALL.read_text().splitlines())

    SAMPLES.write_text("")
    SMALL.write_text("")
    with a_builder(store=str(store) if limit else ""):
        processes = [child(SERVICE, sync, str(etcd))] if other else []
        if storage:
            processes.append(child(SERVICE, store_objects, str(storage)))
        if build:
            processes.append(child(BUILD, write_files, str(store)))
        if small:
            processes.append(child(BUILD, write_small, str(store)))
        with running(*processes):
            time.sleep(SETTLE)
            since, before, small_before = len(samples()), written(), small_files()
            limits, until = [], time.monotonic() + seconds
            while time.monotonic() < until:
                limits.append(ios_limit())
                time.sleep(disk_yield.SAMPLE_SECONDS)
            took, bytes_written, synced = samples(since), written() - before, small_files() - small_before
    os.sync()
    median = sorted(limits)[len(limits) // 2]
    return Disk(
        limit,
        build,
        other,
        storage is not None,
        len(took),
        percentile(took, 0.5) if other else 0.0,
        percentile(took, 0.99) if other else 0.0,
        round(bytes_written / MIB / seconds, 1),
        round(synced / seconds, 1),
        0.0 if median == math.inf else median,
        round(sum(one <= disk_yield.LEAST / disk_yield.PIECE for one in limits) / len(limits), 2),
    )


def ios_limit() -> float:
    """The builds' ``wiops``: ``8:0 rbps=max wbps=max riops=max wiops=120``, and no line without a limit."""
    found = [word.partition("=")[2] for word in (BUILDS / "io.max").read_text().split() if word.startswith("wiops=")]
    return math.inf if not found or found[0] == "max" else float(found[0])


def layout() -> None:
    shutil.rmtree(HELD, ignore_errors=True)
    HELD.mkdir()
    # In the leaf from its start, for the second builder: a cgroup that has given controllers on takes no process.
    for path in (LEAF, POD, SERVICE, BEHIND):
        path.mkdir(parents=True, exist_ok=True)
    # The container's own cgroup is pynixd's to divide (`cgroup._base`).
    burstable = KUBEPODS / "burstable"
    for path in (ROOT, KUBEPODS, burstable, burstable / "builder", KUBEPODS / "besteffort", BEHIND.parent):
        (path / "cgroup.subtree_control").write_text("+cpu +memory +io")
    (BEHIND.parent / "cpu.idle").write_text("1")
    for path, weight in WEIGHTS.items():
        (path / "cpu.weight").write_text(str(weight))


def main() -> None:
    if sys.argv[1] == "--role":
        role, where, *arguments = sys.argv[2:]
        enter(where)
        ROLES[role](*arguments)
        return
    layout()
    kind, *options = sys.argv[1:]
    before, begun = stolen_seconds(), time.monotonic()
    on = "on" in options
    match kind:
        case "cpu":
            report: Cpu | Memory | Crowded | Reserved | Outside | Disk = cpu(
                limit=on, beside=Beside(options[1]), behind="behind" in options
            )
        case "memory":
            report = memory(limit=on, eats=Eats(options[1]), data=Path(options[2]))
        case "crowded":
            report = crowded(limit=on, rate=options[1])
        case "reserved":
            report = reserved(frees=Frees(options[0]), data=Path(options[1]))
        case "outside":
            report = outside(build="build" in options, pods=Pods(options[0]), data=Path(options[-1]))
        case "limited":
            report = limited(limit=on)
        case "disk":
            report = disk(
                limit=on,
                build="build" in options,
                small="small" in options,
                other="other" in options,
                storage=next((Path(one.partition("=")[2]) for one in options if one.startswith("storage=")), None),
                etcd=Path(options[-2]),
                store=Path(options[-1]),
            )
        case _:
            raise SystemExit(__doc__)
    stolen = (stolen_seconds() - before) / (time.monotonic() - begun)
    print(json.dumps({**asdict(report), "cores": os.cpu_count(), "stolen_cores": round(stolen, 2)}))


if __name__ == "__main__":
    main()
