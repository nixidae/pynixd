"""The limits that make builds give way to the machine's other work (nixidae/nixidae#1544).

What they do to a machine: ``tests/derivations/best-effort``.
"""

from __future__ import annotations

import os
import time
from dataclasses import replace
from typing import TYPE_CHECKING, Any

import anyio
import pytest

from pynixd.config import LocalSocketStoreSpec
from pynixd.serde import StoreId
from pynixd.store.no_daemon import NoDaemonStore
from pynixd_store.builder import cpu_yield
from pynixd_store.builder.cpu_yield import LEAST_CORES, Cpu, quota
from pynixd_store.builder.disk_yield import (
    LEAST,
    RISE,
    UNLIMITED,
    DiskStat,
    DiskYield,
    Give,
    bottoms,
    disk_stat,
    neighbours,
    next_limit,
    waited_ms,
)
from pynixd_store.builder.steer import Limit, steer

if TYPE_CHECKING:
    from pathlib import Path

MIB = 1024 * 1024


def _next(idle: float, builds: float, last: float, cores: int = 2) -> float:
    return round(quota(Cpu(10, 100, 50), Cpu(10.1, 100 + idle / 10, 50 + builds / 10), last, cores), 3)


def test_builds_get_what_is_idle_and_leave_a_little() -> None:
    assert _next(idle=1.5, builds=0.4, last=0.5) == 1.8


def test_builds_give_way_until_the_machine_has_idle_time() -> None:
    assert _next(idle=0, builds=0.8, last=2) == 0.4
    assert _next(idle=0, builds=0.4, last=0.4) == 0.2
    assert _next(idle=0, builds=0, last=0.06) == LEAST_CORES


def test_what_builds_run_over_their_limit_does_not_lift_it() -> None:
    assert _next(idle=0.06, builds=1.5, last=0.14) == 0.1


def test_many_cores_leave_more_idle() -> None:
    """On 64 cores, a tenth of one is within the noise of the counters."""
    assert _next(idle=2, builds=60, last=64, cores=64) == 60.72


def test_a_disk_with_no_other_work_has_no_limit() -> None:
    limit = float(LEAST)
    for _ in range(20):
        limit = next_limit(limit, 0, slow=True, others=False)
    assert limit == UNLIMITED


def test_builds_give_way_when_the_disk_answers_others_slowly() -> None:
    assert next_limit(UNLIMITED, 200 * MIB, slow=True, others=True) == 100 * MIB
    assert next_limit(LEAST, 0, slow=True, others=True) == LEAST


def test_a_limit_rises_only_when_the_builds_reach_it() -> None:
    assert next_limit(100 * MIB, 90 * MIB, slow=False, others=True) == pytest.approx(105 * MIB)
    assert next_limit(100 * MIB, 10 * MIB, slow=False, others=True) == 100 * MIB


def test_a_disks_stat_counts_its_flushes() -> None:
    line = "10 0 80 5 20 0 160 40 2 0 0 0 0 0 0 3 6"
    assert disk_stat(line) == DiskStat(ios=33, bytes=240 * 512, wait_ms=51, in_flight=2, flushes=3, flush_ms=6)
    assert disk_stat("10 0 80 5 20 0 160 40 0 0 0") == DiskStat(ios=30, bytes=240 * 512, wait_ms=45, in_flight=0)


def test_an_io_that_does_not_end_is_a_wait() -> None:
    """Else work that waits 0.7 s for the disk looks gone, and the limit goes up just then."""
    before = DiskStat(ios=5, bytes=0, wait_ms=5, in_flight=1)
    assert waited_ms(before, before, 200) == 200
    assert waited_ms(before, DiskStat(ios=7, bytes=0, wait_ms=25, in_flight=0), 200) == 10
    assert waited_ms(replace(before, in_flight=0), before, 200) is None


@pytest.fixture
def lvm(tmp_path: Path) -> dict[str, Path]:
    """``/sys/devices`` of a disk with a boot partition, and two volumes on LUKS on the other partition."""
    disk = tmp_path / "nvme0n1"
    found = {
        "disk": disk,
        "boot": disk / "nvme0n1p1",
        "part": disk / "nvme0n1p2",
        "luks": tmp_path / "dm-0",
        "etcd": tmp_path / "dm-1",
        "store": tmp_path / "dm-2",
    }
    for number, path in enumerate(found.values()):
        (path / "holders").mkdir(parents=True)
        (path / "dev").write_text(f"252:{number}\n")
        (path / "stat").write_text("0 0 0 0 0 0 0 0 0 0 0\n")
    for one in ("boot", "part"):
        (found[one] / "partition").write_text("1\n")
    for upper, lower in (("luks", "part"), ("etcd", "luks"), ("store", "luks")):
        (found[upper] / "slaves").mkdir()
        (found[upper] / "slaves" / found[lower].name).symlink_to(found[lower])
        (found[lower] / "holders" / found[upper].name).symlink_to(found[upper])
    return found


def test_the_neighbours_of_a_volume_on_luks(lvm: dict[str, Path]) -> None:
    assert bottoms(lvm["store"]) == {lvm["disk"]}
    assert neighbours(lvm["store"]) == {lvm["etcd"], lvm["boot"]}


@pytest.fixture
def builds(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    path = tmp_path / "builds"
    path.mkdir()
    (path / "cgroup.events").write_text("populated 1\nfrozen 0\n")
    (path / "cpu.stat").write_text("usage_usec 1000\n")
    (path / "cpu.max").write_text("max 100000\n")
    (path / "io.max").write_text("")
    stat = tmp_path / "stat"
    stat.write_text("cpu 0 0 0 100 0 0 0 0 0 0\n")
    monkeypatch.setattr(cpu_yield, "STAT", stat)
    return path


def test_a_limit_that_stays_is_not_written_again(tmp_path: Path) -> None:
    """The kernel forgives builds what they ran over ``cpu.max``, and starts their wait for ``io.max`` again."""
    file = tmp_path / "cpu.max"
    limit = Limit(file)
    limit.write("1000 20000")
    file.write_text("as the kernel has it")
    limit.write("1000 20000")
    assert file.read_text() == "as the kernel has it"
    limit.write("max")
    assert file.read_text() == "max"


def test_one_tick_of_idle_time_gives_builds_nothing(builds: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    now, ticks = 100.0, 100
    monkeypatch.setattr(time, "monotonic", lambda: now)
    monkeypatch.setattr(os, "cpu_count", lambda: 4)
    limit = cpu_yield.CpuYield(builds)
    least = f"{int(LEAST_CORES * cpu_yield.PERIOD_US)} {cpu_yield.PERIOD_US}"
    for sample in range(30):
        now += cpu_yield.SAMPLE_SECONDS
        ticks += sample == 20
        cpu_yield.STAT.write_text(f"cpu 0 0 0 {ticks} 0 0 0 0 0 0\n")
        limit.step()
        if sample >= 10:
            assert (builds / "cpu.max").read_text() == least


@pytest.mark.parametrize("apart", [False, True])
async def test_the_disk_limit_is_where_builds_write(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, *, apart: bool
) -> None:
    """On a store that others write, the limit is on the volume of ``build-dir``."""
    configured = tmp_path / "volume/builds" if apart else None
    host = NoDaemonStore(LocalSocketStoreSpec(store_id=StoreId("local"), monitor=False, managed=True))

    async def config() -> dict[str, Any]:
        return {"build-dir": {"value": None if configured is None else str(configured)}}

    monkeypatch.setattr(host, "read_nix_config", config)
    assert await host.builds_write_to() == (configured or host.layout.real_store_dir)
    assert configured is None or configured.is_dir()


async def test_a_limit_goes_with_its_store(builds: Path) -> None:
    """A successor in the same unit gets no stale limit."""
    limit = cpu_yield.CpuYield(builds)
    moved = anyio.Event()

    def step() -> None:
        limit.step()
        anyio.from_thread.run_sync(moved.set)

    async with anyio.create_task_group() as tg:
        tg.start_soon(steer, builds, step, limit.lift, 0.01, 0.01)
        with anyio.fail_after(5):
            await moved.wait()
        assert (builds / "cpu.max").read_text() != "max"
        tg.cancel_scope.cancel()
    assert (builds / "cpu.max").read_text() == "max"


def test_the_limit_is_on_the_volume_and_its_neighbours_decide(builds: Path, lvm: dict[str, Path]) -> None:
    limit = DiskYield(builds, lvm["store"], Give(2))
    lvm["store"].joinpath("stat").write_text(f"0 0 0 0 100 0 {100 * 2048} 90000 0 0 0")
    limit.step()
    assert (builds / "io.max").read_text() == "252:5 rbps=max wbps=max riops=max wiops=max"
    lvm["store"].joinpath("stat").write_text(f"0 0 0 0 200 0 {200 * 2048} 180000 0 0 0")
    lvm["etcd"].joinpath("stat").write_text("0 0 0 0 10 0 80 500 0 0 0")
    limit.step()
    assert "max" not in (builds / "io.max").read_text()


def test_a_partition_does_not_count_its_flushes(builds: Path, tmp_path: Path) -> None:
    """Its writes end at once in the disk's cache, and its ``fdatasync`` waits for a flush that only the disk counts."""
    disk = tmp_path / "vdb"
    for number, path in enumerate((disk, disk / "vdb1", disk / "vdb2")):
        path.mkdir()
        (path / "dev").write_text(f"254:{number}\n")
        (path / "stat").write_text("0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0")
        if number:
            (path / "partition").write_text(f"{number}\n")
    limit = DiskYield(builds, disk / "vdb1", Give(2))
    (disk / "stat").write_text("0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 5 1000")
    limit.step()
    assert "wbps=max" in (builds / "io.max").read_text(), "with no other work, the flushes are the builds' own"
    (disk / "vdb2/stat").write_text("0 0 0 0 5 0 40 1 0 0 0 0 0 0 0 0 0")
    (disk / "stat").write_text("0 0 0 0 5 0 40 1 0 0 0 0 0 0 0 10 2000")
    (disk / "vdb1/stat").write_text(f"0 0 0 0 100 0 {100 * 2048} 100 0 0 0 0 0 0 0 0 0")
    limit.step()
    assert "max" not in (builds / "io.max").read_text()


def test_a_volume_that_goes_is_no_error(builds: Path, lvm: dict[str, Path]) -> None:
    limit = DiskYield(builds, lvm["store"], Give(2))
    lvm["etcd"].joinpath("stat").unlink()
    limit.step()
    assert (builds / "io.max").read_text() == "252:5 rbps=max wbps=max riops=max wiops=max"


class Clock:
    """Two volumes, a sample every 0.2 s. The neighbour does ten I/Os in each, and the builds *own* of 8 KiB."""

    def __init__(
        self, builds: Path, lvm: dict[str, Path], monkeypatch: pytest.MonkeyPatch, give: Give | None = None
    ) -> None:
        self.now, self.ios, self.waited, self.own = 100.0, 0, 0, 0
        self._lvm = lvm
        monkeypatch.setattr(time, "monotonic", lambda: self.now)
        self.limit = DiskYield(builds, lvm["store"], give or Give(2))

    def samples(self, number: int, *, wait_ms: int, own: int) -> None:
        for _ in range(number):
            self.now += 0.2
            self.ios, self.waited, self.own = self.ios + 10, self.waited + 10 * wait_ms, self.own + own
            self._lvm["etcd"].joinpath("stat").write_text(f"0 0 0 0 {self.ios} 0 80 {self.waited} 0 0 0")
            self._lvm["store"].joinpath("stat").write_text(f"0 0 0 0 {self.own} 0 {self.own * 16} 0 0 0 0")
            self.limit.step()


def test_a_neighbour_that_is_always_slow_does_not_hold_builds(
    builds: Path, lvm: dict[str, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Builds at the least cannot make it faster (nixidae/nixidae#2247)."""
    clock = Clock(builds, lvm, monkeypatch)
    clock.samples(30, wait_ms=5, own=4)
    clock.samples(15, wait_ms=5, own=1000)
    assert clock.limit.limit > 20 * LEAST


def test_without_a_normal_wait_a_limit_rises_slowly(
    builds: Path, lvm: dict[str, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Builds that are never quiet leave the fixed time alone. A fast rise would end where the neighbour waits again."""
    clock = Clock(builds, lvm, monkeypatch)
    clock.samples(1, wait_ms=3, own=1000)
    first = clock.limit.limit
    clock.samples(10, wait_ms=1, own=1000)
    assert clock.limit.limit == pytest.approx(first * RISE**10)


def test_a_neighbour_whose_wait_varies_does_not_hold_builds(
    builds: Path, lvm: dict[str, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = Clock(builds, lvm, monkeypatch)
    for own in (0, 1000):
        for _ in range(8):
            clock.samples(4, wait_ms=20, own=own)
            clock.samples(1, wait_ms=90, own=own)
    assert clock.limit.limit > 20 * LEAST


def test_one_long_wait_of_a_slow_neighbour_does_not_hold_builds(
    builds: Path, lvm: dict[str, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    """A chance one just after the normal wait is known made the limit rise slowly from the least."""
    clock = Clock(builds, lvm, monkeypatch)
    clock.samples(30, wait_ms=5, own=4)
    clock.samples(1, wait_ms=11, own=30)
    clock.samples(15, wait_ms=5, own=1000)
    assert clock.limit.limit > 20 * LEAST


def test_a_long_wait_beside_idle_builds_does_not_lower_the_limit(
    builds: Path, lvm: dict[str, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    """A neighbour with an I/O now and then has no normal wait. The next build began at the least."""
    clock = Clock(builds, lvm, monkeypatch)
    clock.samples(1, wait_ms=8, own=0)
    assert clock.limit.limit == UNLIMITED


def test_idle_builds_stay_at_the_least_until_the_normal_wait_is_known(
    builds: Path, lvm: dict[str, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = Clock(builds, lvm, monkeypatch)
    clock.samples(1, wait_ms=8, own=1000)
    clock.samples(20, wait_ms=8, own=1000)
    clock.samples(3, wait_ms=8, own=4)
    assert clock.limit.limit == LEAST


def test_builds_give_way_to_a_slow_neighbour_that_they_slow_down(
    builds: Path, lvm: dict[str, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = Clock(builds, lvm, monkeypatch)
    clock.samples(30, wait_ms=5, own=0)
    clock.samples(30, wait_ms=9, own=1000)
    assert clock.limit.limit == LEAST


def test_waits_beside_a_working_build_are_not_normal(
    builds: Path, lvm: dict[str, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Else each rise of the builds makes the next one normal, and the neighbour waits longer and longer."""
    clock = Clock(builds, lvm, monkeypatch)
    clock.samples(30, wait_ms=40, own=0)
    clock.samples(200, wait_ms=43, own=1000)
    assert clock.limit.limit > 20 * LEAST
    clock.samples(30, wait_ms=46, own=1000)
    assert clock.limit.limit == LEAST


def test_builds_keep_what_the_settings_say(builds: Path, lvm: dict[str, Path], monkeypatch: pytest.MonkeyPatch) -> None:
    clock = Clock(builds, lvm, monkeypatch, Give(2, least_bytes=50 * MIB, least_ios=500))
    clock.samples(1, wait_ms=1, own=1000)
    clock.samples(30, wait_ms=9, own=1000)
    size = 50 * MIB
    assert (builds / "io.max").read_text() == f"252:5 rbps={size} wbps={size} riops=500 wiops=500"
    assert quota(Cpu(10, 100, 50), Cpu(10.1, 100, 50), 0.5, 2, least=1.5) == 1.5


def test_a_larger_slowdown_lets_a_slow_neighbour_wait_longer(
    builds: Path, lvm: dict[str, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = Clock(builds, lvm, monkeypatch, Give(2, slowdown=1))
    clock.samples(30, wait_ms=5, own=0)
    clock.samples(30, wait_ms=9, own=1000)
    assert clock.limit.limit > 20 * LEAST


def test_a_build_with_small_ios_gets_out_of_its_limit(
    builds: Path, lvm: dict[str, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    """The limit on their number holds them, so their bytes never come near the limit."""
    now = 100.0
    monkeypatch.setattr(time, "monotonic", lambda: now)
    limit = DiskYield(builds, lvm["store"], Give(2))
    ios = 1000
    lvm["store"].joinpath("stat").write_text(f"{ios} 0 {ios * 8} {ios} 0 0 0 0 0 0 0")
    lvm["etcd"].joinpath("stat").write_text("0 0 0 0 10 0 80 500 0 0 0")
    now += 0.2
    limit.step()
    first = limit.limit
    for sample in range(1, 20):
        now += 0.2
        ios += 1000
        lvm["store"].joinpath("stat").write_text(f"{ios} 0 {ios * 8} {ios} 0 0 0 0 0 0 0")
        lvm["etcd"].joinpath("stat").write_text(f"0 0 0 0 {10 + sample * 10} 0 80 {500 + sample} 0 0 0")
        limit.step()
    assert limit.limit > 2 * first
