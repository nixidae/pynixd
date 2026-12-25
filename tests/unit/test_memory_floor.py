"""The limit that keeps memory free of builds (`builder/memory_floor.py`, nixidae/nixidae#1544)."""

from __future__ import annotations

import time
from typing import TYPE_CHECKING

import anyio
import pytest

from pynixd_store.builder import cgroup, memory_floor
from pynixd_store.builder.memory_floor import OWN_ROOM, Ahead, Held, builds_limit, keep, move, swapless

if TYPE_CHECKING:
    from pathlib import Path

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


def test_page_cache_makes_room_and_nothing_is_swapped(builds: Path, tmp_path: Path) -> None:
    """The kernel swaps out idle work beside page cache when it makes room by itself."""
    machine = tmp_path / "memory.reclaim"
    Ahead(builds, 4 * GIB, machine).step()
    assert machine.read_text() == f"{3 * GIB} swappiness=0"
    assert not (builds / "memory.reclaim").exists(), "the builds have no page cache"


def test_other_work_keeps_its_last_page_cache(builds: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """But not while builds run, nor just after: what it reads back then would swap out idle work."""
    machine = tmp_path / "memory.reclaim"
    memory_floor.MEMINFO.write_text(f"MemFree: {1024**2} kB\nMemAvailable: {2 * 1024**2} kB\n")
    ahead = Ahead(builds, 4 * GIB, machine)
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
    assert swapless(tmp_path / "memory.reclaim") is None
    assert swapless(tmp_path / "absent" / "memory.reclaim") is not None
