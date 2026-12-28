"""The limit that keeps memory free of builds (`builder/memory_floor.py`, nixidae/nixidae#1544)."""

from __future__ import annotations

import errno
import mmap
import time
from pathlib import Path
from typing import TYPE_CHECKING

import anyio
import pytest

from pynixd_store.builder import cgroup, memory_floor
from pynixd_store.builder.memory_floor import (
    BITE,
    OWN_CACHE,
    OWN_ROOM,
    Ahead,
    Cache,
    Held,
    builds_limit,
    keep,
    move,
    swapless,
)

if TYPE_CHECKING:
    from collections.abc import Callable

GIB = 1024**3


def test_a_growing_build_does_not_move_its_limit() -> None:
    """What the builds take, the machine loses: the limit holds between two samples, however fast the build eats."""
    before = builds_limit(Held(2 * GIB, 0), 30 * GIB, 4 * GIB)
    after = builds_limit(Held(27 * GIB, 0), 5 * GIB, 4 * GIB)
    assert before == after == 28 * GIB


def test_other_work_that_grows_takes_from_the_builds() -> None:
    assert builds_limit(Held(10 * GIB, 0), 12 * GIB, 4 * GIB) == 18 * GIB
    assert builds_limit(Held(10 * GIB, 0), 1 * GIB, 4 * GIB) == 7 * GIB


def test_the_builds_own_page_cache_is_not_counted_twice() -> None:
    """`MemAvailable` counts it as free already."""
    assert builds_limit(Held(10 * GIB, 6 * GIB), 12 * GIB, 4 * GIB) == 12 * GIB


def test_a_limited_pod_keeps_room_for_pynixd() -> None:
    """At the pod's own limit the kernel may take pynixd (nixidae/nixidae#1558)."""
    pod = (8 * GIB, Held(3 * GIB, GIB))
    assert builds_limit(Held(GIB, 0), 100 * GIB, 4 * GIB, [pod]) == 7 * GIB - OWN_ROOM


def test_the_limit_of_all_pods_counts_before_the_machines_memory() -> None:
    """A node keeps 10 of its 64 GiB for the system: 14 GiB are free, and the pods have 4 left."""
    pods = (54 * GIB, Held(60 * GIB, 10 * GIB))
    assert builds_limit(Held(10 * GIB, 0), 14 * GIB, 2 * GIB, shared=pods) == 12 * GIB


def test_no_room_is_no_negative_limit() -> None:
    assert builds_limit(Held(GIB, 0), 0, 4 * GIB) == 0


@pytest.fixture
def builds(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """The ``builds`` cgroup of a machine with 30 GiB free, whose builds hold 2 GiB."""
    path = tmp_path / "unit" / "builds"
    path.mkdir(parents=True)
    (path / "memory.current").write_text(f"{2 * GIB}\n")
    (path / "memory.stat").write_text("anon 1\nactive_file 0\ninactive_file 0\n")
    (path / "memory.swap.max").write_text("max\n")
    (path / "cgroup.events").write_text("populated 0\nfrozen 0\n")
    _reclaim(path.parent)
    meminfo = tmp_path / "meminfo"
    meminfo.write_text(f"MemTotal: {64 * 1024**2} kB\nMemFree: {1024**2} kB\nMemAvailable: {30 * 1024**2} kB\n")
    monkeypatch.setattr(memory_floor, "MEMINFO", meminfo)
    monkeypatch.setattr(cgroup, "ROOT", tmp_path)
    monkeypatch.setattr(cgroup, "builds", lambda: path)
    return path


def test_the_limit_follows_the_free_memory(builds: Path) -> None:
    move(builds, 4 * GIB)
    assert (builds / "memory.max").read_text() == str(28 * GIB)


def test_a_hidden_cgroup_is_read_from_its_mount(builds: Path, tmp_path: Path) -> None:
    pods = tmp_path / "kubepods"
    pods.mkdir()
    (pods / "memory.current").write_text(f"{20 * GIB}\n")
    (pods / "memory.stat").write_text(f"anon 1\nactive_file {GIB}\ninactive_file {GIB}\n")
    (pods / "memory.max").write_text(f"{24 * GIB}\n")
    move(builds, 4 * GIB, pods)
    assert (builds / "memory.max").read_text() == str(4 * GIB)
    (pods / "memory.max").write_text("max\n")
    move(builds, 4 * GIB, pods)
    assert (builds / "memory.max").read_text() == str(28 * GIB)


async def test_the_floor_goes_with_its_store(builds: Path) -> None:
    """A stopped pynixd's `KillMode=mixed` children, and a successor in the same unit, get no stale limit."""
    async with anyio.create_task_group() as tg:
        tg.start_soon(keep, 4 * GIB, None, None)
        with anyio.fail_after(5):
            # A file has no event to wait on.
            while not (builds / "memory.max").exists():
                await anyio.sleep(0.01)
        tg.cancel_scope.cancel()
    assert (builds / "memory.max").read_text() == "max"
    assert (builds / "memory.swap.max").read_text() == "0"


@pytest.mark.parametrize(("pods", "limit"), [(True, 4 * GIB), (False, 28 * GIB)])
async def test_the_floor_stays_free_below_the_limit_of_named_other_work(
    builds: Path, tmp_path: Path, *, pods: bool, limit: int
) -> None:
    """In a container the default is its own cgroup, whose limit counts as an ancestor's does already."""
    others = tmp_path / "kubepods" if pods else tmp_path
    others.mkdir(exist_ok=True)
    _reclaim(others)
    (others / "memory.current").write_text(f"{20 * GIB}\n")
    (others / "memory.max").write_text(f"{(26 if pods else 1000) * GIB}\n")
    async with anyio.create_task_group() as tg:
        tg.start_soon(keep, 4 * GIB, others, None)
        with anyio.fail_after(5):
            while not (builds / "memory.max").exists() or (builds / "memory.max").read_text() != str(limit):
                await anyio.sleep(0.01)
        tg.cancel_scope.cancel()


def test_page_cache_makes_room_and_nothing_is_swapped(builds: Path, tmp_path: Path) -> None:
    """The kernel swaps out idle work beside page cache when it makes room by itself."""
    machine = _reclaim(tmp_path)
    Ahead(builds, 4 * GIB, Cache(machine), builds.parent).step()
    assert machine.read_text() == f"{BITE} swappiness=0"
    assert not (builds / "memory.reclaim").exists(), "the builds have no page cache"
    assert not (builds.parent / "memory.reclaim").exists(), "pynixd has none to spare"


def test_what_pynixd_read_goes_too(builds: Path, tmp_path: Path) -> None:
    """The store that a builder fills is page cache of its pod, and no build's (nixidae/nixidae#2276)."""
    shared, own = _reclaim(tmp_path), _reclaim(builds.parent, cache=OWN_CACHE + 7)
    Ahead(builds, 4 * GIB, Cache(shared), builds.parent).step()
    assert own.read_text() == "7 swappiness=0"
    assert shared.read_text() == f"{BITE} swappiness=0", "it was not enough"
    own.unlink()
    Ahead(builds, 4 * GIB, None, builds.parent).step()
    assert own.exists(), "it asks nobody else for that"


@pytest.fixture
def clock(monkeypatch: pytest.MonkeyPatch) -> Callable[[float], None]:
    now = [1000.0]
    monkeypatch.setattr(time, "monotonic", lambda: now[0])

    def tick(seconds: float) -> None:
        now[0] += seconds

    return tick


def _requests(cache: Cache, reclaim: Path, clock: Callable[[float], None], seconds: float) -> int:
    """How many requests *cache* makes in *seconds*, asked ten times each second."""
    made = 0
    for _ in range(round(seconds * 10)):
        reclaim.unlink(missing_ok=True)
        cache.free(GIB)
        made += reclaim.exists()
        clock(0.1)
    return made


def test_page_cache_that_nobody_misses_is_taken_without_a_pause(tmp_path: Path, clock: Callable[[float], None]) -> None:
    reclaim = _reclaim(tmp_path)
    assert _requests(Cache(reclaim), reclaim, clock, 60) == 600


def test_page_cache_that_is_read_back_is_left_alone(tmp_path: Path, clock: Callable[[float], None]) -> None:
    """A node's services read their programs from the disk for an hour (nixidae/nixidae#2276)."""
    reclaim = _reclaim(tmp_path)
    cache, back = Cache(reclaim), 0
    made = 0
    for _ in range(6000):
        reclaim.unlink(missing_ok=True)
        cache.free(GIB)
        if reclaim.exists():
            made += 1
            back += BITE // mmap.PAGESIZE
            _stat(tmp_path, refaults=back)
        clock(0.1)
    assert made < 20, "in ten minutes"
    assert _requests(cache, reclaim, clock, 600) > 1000, "it tries again when nobody misses it"


def test_what_came_back_long_after_a_request_does_not_count(tmp_path: Path, clock: Callable[[float], None]) -> None:
    reclaim = _reclaim(tmp_path)
    cache = Cache(reclaim)
    assert _requests(cache, reclaim, clock, 1) == 10
    clock(3600)
    _stat(tmp_path, refaults=10 * GIB // mmap.PAGESIZE)
    assert _requests(cache, reclaim, clock, 1) == 10


def test_a_cgroup_with_nothing_to_give_is_left_alone(
    tmp_path: Path, clock: Callable[[float], None], monkeypatch: pytest.MonkeyPatch
) -> None:
    reclaim = _reclaim(tmp_path)
    made: list[str] = []

    def write(path: Path, text: str) -> int:
        made.append(f"{path}: {text}")
        raise OSError(errno.EAGAIN, "less than asked for")

    monkeypatch.setattr(Path, "write_text", write)
    cache = Cache(reclaim)
    for _ in range(6000):
        cache.free(GIB)
        clock(0.1)
    assert len(made) < 20, "in ten minutes"


def _stat(cgroup: Path, *, cache: int = 0, refaults: int = 0) -> None:
    text = f"active_file 0\ninactive_file {cache}\nworkingset_refault_file {refaults}\n"
    (cgroup / "memory.stat").write_text(text)


def _reclaim(cgroup: Path, *, cache: int = 0) -> Path:
    """The ``memory.reclaim`` of a cgroup with *cache* bytes of page cache, not written yet."""
    _stat(cgroup, cache=cache)
    (cgroup / "memory.current").write_text(f"{cache}\n")
    return cgroup / "memory.reclaim"


def test_other_work_keeps_its_last_page_cache(builds: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """But not while builds run, nor just after: what it reads back then would swap out idle work."""
    machine = _reclaim(tmp_path)
    memory_floor.MEMINFO.write_text(f"MemFree: {1024**2} kB\nMemAvailable: {2 * 1024**2} kB\n")
    ahead = Ahead(builds, 4 * GIB, Cache(machine), builds.parent)
    ahead.step()
    assert not machine.exists()
    (builds / "cgroup.events").write_text("populated 1\nfrozen 0\n")
    ahead.step()
    assert machine.exists()
    machine.unlink()
    (builds / "cgroup.events").write_text("populated 0\nfrozen 0\n")
    ahead.step()
    assert machine.exists()
    machine.unlink()
    later = time.monotonic() + memory_floor.AFTER_SECONDS
    monkeypatch.setattr(time, "monotonic", lambda: later)
    ahead.step()
    assert not machine.exists()


def test_a_kernel_that_may_swap_is_told_apart(tmp_path: Path) -> None:
    reclaim = tmp_path / "memory.reclaim"
    assert swapless(reclaim) is not None
    assert not reclaim.exists()
    reclaim.touch()
    assert swapless(reclaim) is None
