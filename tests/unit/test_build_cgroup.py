"""The readers of a build's cgroup files (`builder/cgroup.py`, nixidae/nixidae#1187)."""

from __future__ import annotations

import fcntl
import os
import shutil
from typing import TYPE_CHECKING

import anyio
import pytest

from pynixd_store.builder import cgroup, memory_floor, sibling
from pynixd_store.builder.cgroup import (
    cgroup_cores,
    io_bytes,
    own_cgroup,
    quota_cores,
    sample_every,
    since,
    stall_us,
)
from pynixd_store.builder.usage import BuildUsage, UsageSource, read_usage, write_usage

if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path

    from pynixd_store.builder.usage import UsageSample


@pytest.fixture
def base(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[Path]:
    """A directory in the place of pynixd's delegated cgroup."""
    monkeypatch.setattr(cgroup, "_base", lambda: tmp_path)
    (tmp_path / cgroup.BUILDS).mkdir()
    (tmp_path / cgroup.BUILDS / "cgroup.controllers").write_text("cpu io memory pids\n")
    cgroup._own_builds.cache_clear()
    yield tmp_path
    cgroup._own_builds.cache_clear()


def test_the_builds_get_the_least_cpu_and_io(base: Path) -> None:
    """Beside pynixd's own leaf, builds wait for CPU and I/O: a local Chromium build starved pynixd's loop."""
    made = cgroup._make()
    assert made is not None
    assert made.parent == base / cgroup.BUILDS
    assert (made.parent / "cgroup.subtree_control").read_text() == "+cpu +memory +io"
    assert {name: (made.parent / name).read_text() for name, _ in cgroup.LOWEST} == {
        "cpu.weight": "1",
        "cpu.idle": "1",
        "io.weight": "default 10",
    }


def test_the_oom_killer_takes_a_whole_build(base: Path) -> None:
    """A `configure` that lost one test program would go on, and build something else."""
    made = cgroup._make()
    assert made is not None
    assert (made / "memory.oom.group").read_text() == "1"


def test_a_memory_limit_counts_the_swap(base: Path) -> None:
    made = cgroup._make()
    assert made is not None and not (made / "memory.max").exists()
    (made / "memory.swap.max").write_text("max")
    cgroup._limit_memory(made, 100 << 20)
    assert (made / "memory.max").read_text() == str(100 << 20)
    assert (made / "memory.swap.max").read_text() == "0"


def test_a_build_on_a_kernel_without_swap_gets_its_limit(base: Path) -> None:
    """Such a cgroup has no file for swap. The kernel refuses to make one, with EACCES, and a plain directory does not."""
    made = cgroup._make(100 << 20)
    assert made is not None
    assert (made / "memory.max").read_text() == str(100 << 20)
    assert not (made / "memory.swap.max").exists()


def test_a_build_does_not_start_when_its_limit_cannot_be_written(base: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    write_text = type(base).write_text

    def refuse(path: Path, text: str) -> int:
        if path.name == "memory.max":
            raise PermissionError(13, "Permission denied")
        return write_text(path, text)

    monkeypatch.setattr(type(base), "write_text", refuse)
    monkeypatch.setattr(type(base), "rmdir", lambda path: [each.unlink() for each in path.iterdir()])
    with pytest.raises(cgroup.MemoryLimitError, match="Permission denied"):
        cgroup._make(100 << 20)


@pytest.mark.parametrize(
    ("limits", "swap"),
    [
        pytest.param({"unit/memory.max": "max", "unit/memory.high": "max"}, "0", id="no-limit"),
        pytest.param({"unit/memory.max": "4294967296"}, "max", id="memory.max"),
        pytest.param({"unit/memory.high": "4294967296"}, "max", id="memory.high"),
        pytest.param({"unit/memory.max": "max", "memory.max": "4294967296"}, "max", id="of-the-slice"),
        pytest.param({"unit/memory.max": "max", "memory.max": "max"}, "max", id="root-of-a-container"),
    ],
)
@pytest.mark.parametrize("before", ["max", "0"])
def test_pynixd_itself_swaps_only_below_a_limit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, limits: dict[str, str], swap: str, before: str
) -> None:
    """A collection of Python's memory reads a swapped heap back, and stops pynixd for seconds (#2169).

    The cgroup stays over a hand-over, with what the last pynixd wrote. In a container the limit can be out of sight:
    two test workers of 300 MB each were killed in a guest of 3 GB that had read "no limit".
    """
    unit = tmp_path / "unit"
    (unit / cgroup.LEAF).mkdir(parents=True)
    files = {"cgroup.controllers": "cpu io memory pids", "cgroup.procs": "", "cgroup.subtree_control": ""}
    for name, text in ({f"unit/{name}": text for name, text in files.items()} | limits).items():
        (tmp_path / name).write_text(text + "\n")
    of_pynixd = unit / cgroup.LEAF / "memory.swap.max"
    of_pynixd.write_text(before)
    monkeypatch.setattr(cgroup, "ROOT", tmp_path)
    monkeypatch.setattr(cgroup, "delegation", lambda _: unit)
    assert cgroup._base.__wrapped__() == unit
    assert of_pynixd.read_text() == swap
    assert not (unit / "memory.swap.max").exists()


def test_a_kernel_without_swap_has_no_such_file(tmp_path: Path) -> None:
    """The kernel refuses to make a file in a cgroup, and a plain directory does not."""
    cgroup._never_swap(tmp_path, tmp_path)
    memory_floor._no_swap(tmp_path)
    assert not (tmp_path / "memory.swap.max").exists()


def test_builds_keep_their_cgroup_when_the_swap_cannot_be_set(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    (tmp_path / "memory.swap.max").mkdir()
    monkeypatch.setattr(cgroup, "ROOT", tmp_path)
    cgroup._never_swap(tmp_path, tmp_path)


@pytest.mark.parametrize(
    ("count", "words"), [(16 << 30, "16 GiB"), (1536 << 20, "1536 MiB"), (65 << 10, "65 KiB"), (1000, "1000 bytes")]
)
def test_a_size_keeps_its_exact_value(count: int, words: str) -> None:
    assert cgroup.size_words(count) == words


@pytest.fixture
def parent(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[Path]:
    """A directory in the place of a unit that systemd delegates."""
    monkeypatch.setattr(cgroup, "_placed", None)
    monkeypatch.setattr(cgroup, "_lock", None)
    (tmp_path / "cgroup.controllers").write_text("cpu io memory pids\n")
    yield tmp_path
    if (lock := cgroup._lock) is not None:
        os.close(lock)


def test_builds_go_below_the_named_cgroup(parent: Path) -> None:
    placed = cgroup.place_below(parent)
    assert placed.parent == parent
    assert (cgroup.builds(), cgroup.placed()) == (placed, placed)
    for path in (parent, placed):
        assert (path / "cgroup.subtree_control").read_text() == "+cpu +memory +io"
    assert not (placed / "cpu.weight").exists(), "the administrator chose the weight, on the parent"
    assert cgroup.place_below(parent) == placed, "a second store of this process"
    made = cgroup._make()
    assert made is not None and made.parent == placed


@pytest.mark.parametrize(
    ("controllers", "words"), [(None, "can read no cgroup"), ("cpu memory pids\n", "does not have the controllers io")]
)
def test_a_parent_that_cannot_hold_builds_is_refused(parent: Path, controllers: str | None, words: str) -> None:
    """Builds with the weight of pynixd, and no word about it, is what the setting is there to prevent."""
    file = parent / "cgroup.controllers"
    file.unlink() if controllers is None else file.write_text(controllers)
    with pytest.raises(cgroup.CgroupParentError, match=words) as raised:
        cgroup.place_below(parent)
    assert str(parent) in str(raised.value)
    assert cgroup.placed() is None


def test_only_what_no_pynixd_holds_is_removed(parent: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """An update runs two builders at once, and the older one still builds."""
    removed: list[str] = []

    def remove(path: Path) -> bool:
        removed.append(path.name)
        return True

    monkeypatch.setattr(cgroup, "_remove_tree", remove)
    for name in ("holder", "pynixd-left", "pynixd-lives"):
        (parent / name).mkdir()
    lives = os.open(parent / "pynixd-lives", os.O_RDONLY | os.O_DIRECTORY)
    try:
        fcntl.flock(lives, fcntl.LOCK_EX)
        cgroup.place_below(parent)
    finally:
        os.close(lives)
    assert removed == ["pynixd-left"]


def _populated(path: Path, count: int) -> None:
    path.mkdir(exist_ok=True)
    (path / "cgroup.events").write_text(f"populated {count}\nfrozen 0\n")


def test_a_service_whose_process_is_gone_has_stopped(parent: Path) -> None:
    placed = cgroup.place_below(parent)
    _populated(parent / "holder", 1)
    _populated(placed, 1)
    assert cgroup._make() is not None, "the service's process may come after pynixd"
    assert cgroup.stopped_service() is None, "the service runs, so the build failed by itself"
    _populated(parent / "holder", 0)
    assert cgroup.stopped_service() == parent, "another pynixd's builds are no process of the service"


def test_a_service_that_came_back_had_stopped(parent: Path) -> None:
    """`Restart=always`: the service runs again before pynixd looks, in a new cgroup without pynixd's."""
    _populated(parent / "holder", 1)
    shutil.rmtree(cgroup.place_below(parent))
    assert cgroup.stopped_service() == parent


def test_a_cgroup_that_never_had_a_process_has_not_stopped(parent: Path) -> None:
    """One that an administrator made by hand: nothing in it tells of a stop but its end. Or a process beside the builds
    that ended long ago, which says nothing of a later build."""
    _populated(parent / "other", 1)
    cgroup.place_below(parent)
    cgroup._make()
    _populated(parent / "other", 0)
    cgroup._make()
    assert cgroup.stopped_service() is None


async def test_a_sample_of_a_cgroup_that_went_away_ends_nothing(tmp_path: Path) -> None:
    samples: list[UsageSample] = []
    with anyio.move_on_after(0.05):
        await sample_every(tmp_path / "gone", 0.01, samples, in_thread=False)
    assert samples == []


def test_builds_below_pynixd_itself_have_no_service(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(cgroup, "_placed", None)
    assert cgroup.stopped_service() is None


@pytest.mark.parametrize(("populated", "sampled"), [(0, False), (1, True)])
async def test_an_empty_cgroup_gives_no_sample(tmp_path: Path, populated: int, sampled: bool) -> None:
    """After the build's last process exits, `memory.current` reads 0: a sample then would say nothing true."""
    (tmp_path / "cgroup.events").write_text(f"populated {populated}\nfrozen 0\n")
    (tmp_path / "cpu.stat").write_text("usage_usec 10\nuser_usec 6\nsystem_usec 4\n")
    (tmp_path / "memory.current").write_text("4096\n")
    samples: list[UsageSample] = []
    with anyio.move_on_after(0.05):
        await sample_every(tmp_path, 0.01, samples, in_thread=False)

    assert bool(samples) is sampled


def test_the_v2_line_names_the_cgroup() -> None:
    assert own_cgroup("12:pids:/old\n0::/system.slice/pynixd.service\n") == "/system.slice/pynixd.service"
    assert own_cgroup("12:pids:/old\n") is None


def test_the_tightest_quota_of_the_ancestors_gives_the_cores() -> None:
    """A pod's limit sits on an ancestor; pynixd's own leaf says `max` (`getMaxCPU`, `current-process.cc:27`)."""
    assert quota_cores(["max 100000\n", "250000 100000\n", "800000 100000\n"]) == 3
    assert quota_cores(["max 100000\n", "max 100000\n"]) is None
    assert quota_cores([]) is None


def test_the_quota_of_an_ancestor_limits_a_leaf_without_one(tmp_path: Path) -> None:
    """pynixd runs in its `pynixd` leaf, whose `cpu.max` is `max`; the pod's quota is two levels up."""
    leaf = tmp_path / "kubepods" / "pod" / "pynixd"
    leaf.mkdir(parents=True)
    (leaf / "cpu.max").write_text("max 100000\n")
    (tmp_path / "kubepods" / "pod" / "cpu.max").write_text("max 100000\n")
    (tmp_path / "kubepods" / "cpu.max").write_text("400000 100000\n")
    (tmp_path / "cpu.max").write_text("max 100000\n")
    assert cgroup_cores(tmp_path, "/kubepods/pod/pynixd") == 4
    assert cgroup_cores(tmp_path / "kubepods" / "pod", "/pynixd") is None


def test_io_bytes_sum_over_devices() -> None:
    text = "8:0 rbytes=100 wbytes=10 rios=1 wios=1 dbytes=0 dios=0\n253:1 rbytes=5 wbytes=7 rios=1 wios=1\n"
    assert io_bytes(text) == (105, 17)


def test_a_stall_is_the_some_total() -> None:
    text = "some avg10=0.00 avg60=0.00 avg300=0.00 total=1234\nfull avg10=0.00 avg60=0.00 avg300=0.00 total=99\n"
    assert stall_us(text) == 1234


def test_a_pressure_file_without_some_is_refused() -> None:
    with pytest.raises(ValueError, match="no 'some' line"):
        stall_us("full avg10=0.00 avg60=0.00 avg300=0.00 total=99\n")


def _cgroup(path: Path, *, user: int, peak: int, oom: int = 0) -> Path:
    path.mkdir(exist_ok=True)
    (path / "cpu.stat").write_text(f"usage_usec {user + 1}\nuser_usec {user}\nsystem_usec 1\n")
    (path / "memory.peak").write_text(f"{peak}\n")
    (path / "memory.events").write_text(f"oom 0\noom_kill {oom}\n")
    (path / "memory.events.local").write_text(f"oom 0\noom_kill {oom}\n")
    return path


def test_a_cgroup_s_use_between_two_reads_is_its_counters_growth() -> None:
    before = BuildUsage(UsageSource.CGROUP, 100, 10, 50, 1, 2, cpu_stall_us=5, oom_kills=1)
    after = BuildUsage(UsageSource.CGROUP, 400, 30, 70, 11, 22, cpu_stall_us=None, oom_kills=3)

    used = since(before, after)

    assert (used.cpu_user_us, used.cpu_system_us, used.io_read_bytes, used.io_write_bytes) == (300, 20, 10, 20)
    assert (used.peak_memory_bytes, used.oom_kills, used.cpu_stall_us) == (70, 2, None)


def test_a_sibling_pod_records_its_container_s_cgroup_not_wait4(tmp_path: Path) -> None:
    """`wait4` gives the largest process's memory, which does not grow with the cores a pod gets."""
    cgroup = _cgroup(tmp_path / "container", user=1_000, peak=10)
    before = sibling.read_cgroup(cgroup)
    usage_file = tmp_path / "usage.json"
    write_usage(usage_file, BuildUsage(UsageSource.RUSAGE, 7, 7, 7, 0, 0))
    _cgroup(cgroup, user=9_000, peak=4 * 2**30, oom=1)

    sibling.measured_by_the_container(usage_file, before, cgroup)

    used = read_usage(usage_file)
    assert used is not None
    assert (used.source, used.cpu_user_us, used.peak_memory_bytes, used.oom_kills) == (
        UsageSource.CGROUP,
        8_000,
        4 * 2**30,
        1,
    )


def test_a_sibling_pod_keeps_wait4_without_a_readable_cgroup(tmp_path: Path) -> None:
    usage_file = tmp_path / "usage.json"
    write_usage(usage_file, BuildUsage(UsageSource.RUSAGE, 7, 7, 7, 0, 0))

    assert sibling.read_cgroup(tmp_path / "none") is None
    sibling.measured_by_the_container(usage_file, None, tmp_path / "none")

    used = read_usage(usage_file)
    assert used is not None and used.source == UsageSource.RUSAGE
