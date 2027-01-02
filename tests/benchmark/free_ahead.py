"""Whether page cache gives way in time for a build that grows fast (nixidae/nixidae#2522).

Runs as root in a guest of its own: ``tests/derivations/free-ahead``. Never on a machine that does other work.

The cgroups are those of ``best_effort.py``. The builder's pod has a second container, which runs the loop that frees
page cache of all pods (``machine_memory.serve``), as on a node. Both loops are pynixd's own, and this script writes
down each request that they make to the kernel. One case is one JSON object on stdout.
"""

from __future__ import annotations

import contextlib
import itertools
import json
import mmap
import os
import signal
import subprocess
import sys
import time
from dataclasses import asdict, dataclass
from enum import StrEnum
from pathlib import Path
from typing import TYPE_CHECKING, Any, Final

import anyio

from pynixd_store.builder import cgroup, machine_memory, memory_floor

from . import best_effort
from .best_effort import BUILD, BUILDS, KUBEPODS, LEAF, LRU_GEN, MIB, POD, SWAPPINESS

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator

HELPER: Final = KUBEPODS / "burstable/builder/helper"
LIMITED: Final = KUBEPODS / "besteffort/limited"
SOCKET: Final = Path("/run/free-ahead.sock")
SAVED: Final = Path("/run/free-ahead-saved")
READY: Final = Path("/run/free-ahead-ready")
FLOOR_MIB: Final = 2500
RATE_MIB_S: Final = 200
"""At this rate a build takes the floor in 12 s. So a pause of 16 s is too long, and one of a few seconds is not."""
TAKES_MIB: Final = 5200
"""Less than the limit of the builds beside each kind of work, so that nothing ends the build."""
COLD_MIB: Final = 7000
"""Page cache that nobody reads again."""
LIMITED_MIB: Final = 512
"""The ``memory.max`` of a pod that reads more files than that."""
SAMPLE: Final = 0.1
SERVICES: Final = [KUBEPODS / f"besteffort/service-{number}" for number in range(30)]
PROGRAM_MIB: Final = 50


class Work(StrEnum):
    """What runs beside the build that grows. Each adds one thing."""

    HOT = "hot"
    """A pod reads the same 1.5 GiB again and again."""
    STREAM = "stream"
    """A pod reads new data all the time, each byte once."""
    SERVICES = "services"
    """Thirty pods with a program of 50 MiB each, which they read every few seconds."""
    LIMITED = "limited"
    """A pod reads the same 1.5 GiB again and again below a limit of its own, so it loses pages whatever pynixd does."""
    BUILD_CACHE = "build-cache"
    """The build writes files."""
    OWN_CACHE = "own-cache"
    """pynixd itself read 3 GiB."""


@dataclass(frozen=True, slots=True)
class Case:
    beside: list[str]
    least_free_mib: int
    """The lowest ``MemFree`` while the build grew."""
    least_available_mib: int
    under_quarter_seconds: float
    """How long ``MemFree`` was below a quarter of the floor."""
    grew_mib: int
    grew_seconds: float
    kernel_mib: int
    """What the kernel freed by itself, in ``kswapd`` or in the process that wanted memory."""
    read_again_mib: int
    """What all pods read from the disk again."""
    asked_mib: int
    """What the kernel freed because pynixd asked."""
    pods: dict[str, Any]  # Any: counts and seconds of one cgroup's requests
    builds: dict[str, Any]
    own: dict[str, Any]
    pauses: list[float]
    longest_step: float
    """Of the loop that asks."""
    own_first: int
    """Steps that were short and did not ask for the page cache of the pods."""


# The processes ------------------------------------------------------------------------------------------------------


def record(log: Path) -> None:
    """Write each request to the kernel, each pause and each step of this process to *log*."""
    out = log.open("a", buffering=1)

    def say(what: str, **values: object) -> None:
        out.write(json.dumps({"what": what, "at": time.monotonic(), **values}) + "\n")

    asked, wait, step = memory_floor._asked, memory_floor.Cache._wait, memory_floor.Ahead.step
    tell = machine_memory.Request.free

    def timed(reclaim: Path, size: int) -> bool:
        begun = time.monotonic()
        done = asked(reclaim, size)
        say("request", path=str(reclaim.parent), mib=size // MIB, seconds=time.monotonic() - begun, done=done)
        return done

    def paused(self: memory_floor.Cache, now: float, missed: int) -> None:
        wait(self, now, missed)
        say("pause", path=str(self._reclaim.parent), seconds=self._pause, missed_mib=missed // MIB)

    told = False

    def told_of(self: machine_memory.Request, size: int) -> None:
        nonlocal told
        told = size > 0
        tell(self, size)

    def stepped(self: memory_floor.Ahead) -> None:
        nonlocal told
        told, short, begun = False, self._short(), time.monotonic()
        step(self)
        say("step", short_mib=short // MIB, seconds=time.monotonic() - begun, told=told)

    memory_floor._asked = timed
    memory_floor.Cache._wait = paused  # type: ignore[method-assign]  # this process only watches itself
    machine_memory.Request.free = told_of  # type: ignore[method-assign]  # the same
    memory_floor.Ahead.step = stepped  # type: ignore[method-assign]  # the same


def helper(log: str) -> None:
    record(Path(log))
    # No hold of the settings: the phase sets them, so that no case depends on when the hold began.
    machine_memory.serve(SOCKET, KUBEPODS / "memory.reclaim", FLOOR_MIB * MIB, None)


def builder(log: str) -> None:
    record(Path(log))
    if cgroup.builds() is None:
        raise SystemExit("no cgroup for the builds")
    READY.touch()
    anyio.run(memory_floor.keep, FLOOR_MIB * MIB, KUBEPODS, machine_memory.Request(SOCKET))


def read_once(path: str, mib: str, rate: str) -> None:
    """Read *mib* of a file with holes, or for ever with 0, at *rate*; 0: as fast as it goes."""
    with Path(path).open("rb", buffering=0) as file:
        begun = time.monotonic()
        for done in itertools.count(1):
            if not file.read(MIB) or done == int(mib):
                break
            if int(rate) and (ahead := done / int(rate) - (time.monotonic() - begun)) > 0:
                time.sleep(ahead)
    Path(f"{path}.read").touch()
    signal.pause()


def read_over(path: str) -> None:
    """Read a file from its start to its end, for ever."""
    with Path(path).open("rb", buffering=0) as file:
        while True:
            while file.read(MIB):
                time.sleep(0.005)
            file.seek(0)


def serve(path: str) -> None:
    """Read all of a program of its own every few seconds."""
    Path(path).write_bytes(os.urandom(PROGRAM_MIB * MIB))
    os.sync()
    with Path(path).open("rb") as file:
        os.posix_fadvise(file.fileno(), 0, 0, os.POSIX_FADV_DONTNEED)
        mapped = mmap.mmap(file.fileno(), 0, prot=mmap.PROT_READ)
        for times in itertools.count(1):
            for at in range(0, len(mapped), mmap.PAGESIZE):
                mapped[at]
            if times == 3:
                Path(f"{path}.read").touch()
            time.sleep(3)


def write_files(directory: str) -> None:
    """A compiler's output: 200 files of 4 MiB, each written and read again, and then the first once more."""
    page = os.urandom(4 * MIB)
    for number in itertools.count():
        path = Path(directory, f"object-{number % 200}")
        path.write_bytes(page)
        path.read_bytes()
        time.sleep(0.02)


ROLES: Final[dict[str, Callable[..., None]]] = {
    role.__name__: role
    for role in (helper, builder, read_once, read_over, serve, write_files, best_effort.hold, best_effort.read_again)
}


# The case -----------------------------------------------------------------------------------------------------------


def child(where: Path, role: Callable[..., None], *arguments: str) -> subprocess.Popen[bytes]:
    command = [sys.executable, "-m", "tests.benchmark.free_ahead", "--role", role.__name__, str(where), *arguments]
    return subprocess.Popen(command, stdout=sys.stderr)  # stdout is the report


def holes(path: Path, gib: int) -> str:
    path.unlink(missing_ok=True)
    path.with_name(f"{path.name}.read").unlink(missing_ok=True)
    with path.open("wb") as file:
        file.truncate(gib << 30)
    return str(path)


def wait_for(ready: Callable[[], bool], what: str, seconds: float = 120.0) -> None:
    until = time.monotonic() + seconds
    while not ready():
        if time.monotonic() > until:
            raise SystemExit(f"no {what} after {seconds} s")
        time.sleep(0.1)


@contextlib.contextmanager
def beside(works: set[Work], data: Path) -> Iterator[None]:
    """The work of *works*, once each has its page cache."""
    processes = []
    hot = data / "hot"
    if Work.HOT in works:
        best_effort.READ.write_text("")
        processes.append(child(POD, best_effort.read_again, str(hot), "0.5"))
    if Work.LIMITED in works:
        (LIMITED / "memory.max").write_text(str(LIMITED_MIB * MIB))
        processes.append(child(LIMITED, read_over, str(data / "limited")))
    programs = [data / one.name for one in SERVICES] if Work.SERVICES in works else []
    for where, program in zip(SERVICES, programs, strict=False):
        program.with_name(f"{program.name}.read").unlink(missing_ok=True)
        processes.append(child(where, serve, str(program)))
    if Work.OWN_CACHE in works:
        processes.append(child(LEAF, read_once, holes(data / "own", 3), "0", "0"))
    processes.append(child(POD, read_once, holes(data / "cold", 64), str(COLD_MIB), "0"))
    with best_effort.running(*processes):
        wait_for((data / "cold.read").exists, "cold page cache")
        if Work.HOT in works:
            wait_for(lambda: int(best_effort.READ.read_text() or 0) >= 3, "page cache in use")
        wait_for(lambda: all(one.with_name(f"{one.name}.read").exists() for one in programs), "services")
        if Work.STREAM not in works:
            yield
            return
        with best_effort.running(child(POD, read_once, holes(data / "stream", 1024), "0", "200")):
            yield


def stolen_mib() -> dict[str, int]:
    """What the kernel freed of page cache and other memory since its start, by who asked."""
    stat = cgroup.fields(Path("/proc/vmstat").read_text())
    return {who: stat[f"pgsteal_{who}"] * mmap.PAGESIZE // MIB for who in ("kswapd", "direct", "proactive")}


def requests(events: list[dict[str, Any]], path: Path) -> dict[str, Any]:
    mine = [one for one in events if one["what"] == "request" and one["path"] == str(path)]
    return {
        "count": len(mine),
        "failed": sum(not one["done"] for one in mine),
        "mib": sum(one["mib"] for one in mine),
        "seconds": round(sum(one["seconds"] for one in mine), 2),
        "longest": round(max((one["seconds"] for one in mine), default=0.0), 2),
    }


def measure(works: set[Work], data: Path, log: Path, before: float) -> Case:
    """Let a build run for *before* seconds, then have it grow."""
    log.unlink(missing_ok=True)
    SOCKET.unlink(missing_ok=True)
    READY.unlink(missing_ok=True)
    Path("/proc/sys/vm/drop_caches").write_text("3")
    with beside(works, data), best_effort.running(child(HELPER, helper, str(log))):
        wait_for(SOCKET.exists, "helper")
        with best_effort.running(child(LEAF, builder, str(log))):
            wait_for(READY.exists, "builder")
            BUILD.mkdir(exist_ok=True)
            steady = [child(BUILD, best_effort.hold, "50", "1000")]
            if Work.BUILD_CACHE in works:
                steady.append(child(BUILD, write_files, str(data)))
            with best_effort.running(*steady):
                time.sleep(before)
                free, available, slow = [], [], 0.0
                stolen, back, begun = stolen_mib(), best_effort.refaults(KUBEPODS), time.monotonic()
                eater = child(BUILD, best_effort.hold, str(TAKES_MIB), str(RATE_MIB_S))
                with best_effort.running(eater):
                    while eater.poll() is None and not (best_effort.HELD / str(eater.pid)).exists():
                        free.append(best_effort.free_mib())
                        available.append(best_effort.available_mib())
                        slow += SAMPLE if free[-1] < FLOOR_MIB / 4 else 0.0
                        time.sleep(SAMPLE)
                    ended = time.monotonic()
                    grew = memory_floor.held(BUILDS).kept // MIB if eater.poll() is None else 0
                now, back = stolen_mib(), best_effort.refaults(KUBEPODS) - back
    every = [json.loads(line) for line in log.read_text().splitlines()]
    events = [one for one in every if begun <= one["at"] <= ended]
    steps = [one for one in events if one["what"] == "step"]
    return Case(
        beside=sorted(works),
        least_free_mib=min(free),
        least_available_mib=min(available),
        under_quarter_seconds=round(slow, 1),
        grew_mib=grew,
        grew_seconds=round(ended - begun, 1),
        kernel_mib=sum(now[who] - stolen[who] for who in ("kswapd", "direct")),
        read_again_mib=back * mmap.PAGESIZE // MIB,
        asked_mib=now["proactive"] - stolen["proactive"],
        pods=requests(events, KUBEPODS),
        builds=requests(events, BUILDS),
        own=requests(events, BUILDS.parent),
        pauses=[one["seconds"] for one in every if one["what"] == "pause" and one["path"] == str(KUBEPODS)],
        longest_step=round(max((one["seconds"] for one in steps), default=0.0), 2),
        own_first=sum(one["short_mib"] > 0 and not one["told"] for one in steps),
    )


def main() -> None:
    if sys.argv[1] == "--role":
        role, where, *arguments = sys.argv[2:]
        best_effort.enter(where)
        ROLES[role](*arguments)
        return
    data, log, before, *works = sys.argv[1:]
    best_effort.layout()
    for path in (HELPER, LIMITED, *SERVICES):
        path.mkdir(exist_ok=True)
    # As the swap hold leaves them while builds run.
    SWAPPINESS.write_text("1")
    LRU_GEN.write_text("0")
    print(json.dumps(asdict(measure({Work(one) for one in works}, Path(data), Path(log), float(before)))))


if __name__ == "__main__":
    main()
