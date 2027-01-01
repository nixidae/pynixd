"""The room and pressure of a store's builds come from the cgroup they run in. nixidae/nixidae#1568.

sg1-n1, 2026-11-22: `nix-daemon.service` has `MemoryHigh=20G`, `MemoryMax=24G` and holds 21.5 GB, nearly all of it
anonymous; its `memory.pressure` reads `full avg10=59.85`. The host has 57 of 125 GB free, so the host's figures
read as room, and the build limit held at `steady` while 7-11 builds thrashed in the cap.
"""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace
from typing import TYPE_CHECKING

import pytest

from nix_daemon_protocol.ids import LOCAL_STORE_ID
from pynixd.allocator import memory_room
from pynixd.config import PressureSettings, PynixdSettings
from pynixd.daemon_extensions.pynixd_host_health import HEALTH_JSON
from pynixd.metrics import StorePressureCollector
from pynixd.monitor import GenericResourcePoller, cgroup_memory
from pynixd.pressure import BuildLimit, LimitReason
from pynixd.psi import CgroupMemory, MemInfo, PsiMetric, PsiSnapshot, SystemHealth
from pynixd_store.builder.cgroup import delegation

if TYPE_CHECKING:
    from collections.abc import Callable, Coroutine

GIB = 1024**3
UNIT = Path("/sys/fs/cgroup/system.slice/nix-daemon.service")
SLICE = UNIT.parent
PRESSURE = "some avg10=59.87 avg60=60.55 avg300=61.09 total=1\nfull avg10=59.85 avg60=60.52 avg300=61.04 total=1\n"
QUIET = "some avg10=0.00 avg60=0.00 avg300=0.00 total=1\nfull avg10=0.00 avg60=0.00 avg300=0.00 total=1\n"


def _stat(file: int = 13705216, shmem: int = 0, slab_reclaimable: int = 9313168) -> str:
    return f"anon 21402742784\nfile {file}\nshmem {shmem}\nslab_reclaimable {slab_reclaimable}\n"


SG1 = {
    f"{UNIT}/memory.high": "21474836480\n",
    f"{UNIT}/memory.max": "25769803776\n",
    f"{UNIT}/memory.current": "21507383296\n",
    f"{UNIT}/memory.stat": _stat(),
    f"{UNIT}/memory.pressure": PRESSURE,
    f"{SLICE}/memory.high": "max\n",
    f"{SLICE}/memory.max": "max\n",
}


def _reader(files: dict[str, str]) -> Callable[[str], Coroutine[None, None, str | None]]:
    async def read(path: str) -> str | None:
        return files.get(path)

    return read


async def test_sg1_s_daemon_cgroup_has_no_room() -> None:
    memory = await cgroup_memory(UNIT, _reader(SG1))

    assert memory is not None
    assert memory.limit_bytes == 20 * GIB
    assert memory.available_bytes == 20 * GIB - (21507383296 - 13705216 - 9313168)
    assert memory.pressure is not None
    assert memory.pressure.full_avg10 == pytest.approx(59.85)


async def test_page_cache_is_room() -> None:
    """A cgroup at `memory.high` that holds page cache is not full: reclaim frees the cache. `shmem` stays."""
    files = {**SG1, f"{UNIT}/memory.stat": _stat(file=19 * GIB, shmem=1 * GIB), f"{UNIT}/memory.pressure": QUIET}

    memory = await cgroup_memory(UNIT, _reader(files))

    assert memory is not None
    assert memory.available_bytes == 20 * GIB - (21507383296 - 18 * GIB - 9313168)


async def test_a_tighter_ancestor_decides() -> None:
    files = {
        **SG1,
        f"{SLICE}/memory.high": f"{16 * GIB}\n",
        f"{SLICE}/memory.current": f"{12 * GIB}\n",
        f"{SLICE}/memory.stat": _stat(file=0, slab_reclaimable=0),
        f"{UNIT}/memory.high": "max\n",
        f"{UNIT}/memory.max": "max\n",
    }

    memory = await cgroup_memory(UNIT, _reader(files))

    assert memory is not None
    assert (memory.limit_bytes, memory.available_bytes) == (16 * GIB, 4 * GIB)


async def test_no_limit_leaves_the_host_s_room_and_keeps_the_cgroup_s_pressure() -> None:
    files = {**SG1, f"{UNIT}/memory.high": "max\n", f"{UNIT}/memory.max": "max\n"}

    memory = await cgroup_memory(UNIT, _reader(files))

    assert memory == CgroupMemory(limit_bytes=None, available_bytes=None, pressure=PsiMetric(**_PRESSURE_FIELDS))
    host = MemInfo(mem_total=64 * 1024 * 1024, mem_available=30 * 1024 * 1024)
    assert SystemHealth(meminfo=host, build_memory=memory).room == host


async def test_no_limit_and_no_pressure_file_is_no_cgroup() -> None:
    files = {f"{UNIT}/memory.high": "max\n", f"{UNIT}/memory.max": "max\n"}

    assert await cgroup_memory(UNIT, _reader(files)) is None


_PRESSURE_FIELDS = {
    "some_avg10": 59.87,
    "some_avg60": 60.55,
    "some_avg300": 61.09,
    "full_avg10": 59.85,
    "full_avg60": 60.52,
    "full_avg300": 61.04,
}


def _sg1(build_memory: CgroupMemory | None) -> SystemHealth:
    """sg1-n1's host: 57 of 125 GB free, with some host-wide `full` beside the cgroup's."""
    return SystemHealth(
        psi=PsiSnapshot(memory=PsiMetric(full_avg10=1.5)),
        meminfo=MemInfo(mem_total=125 * 1024 * 1024, mem_available=57 * 1024 * 1024),
        cores=48.0,
        build_memory=build_memory,
    )


def _limit() -> BuildLimit:
    return BuildLimit("sg1-n1", 32, PressureSettings(settle=10.0))


def test_builds_that_thrash_in_their_cap_lower_the_limit() -> None:
    limit = _limit()
    limit.observe(_sg1(None), running=0, now=0.0)

    thrashing = CgroupMemory(limit_bytes=20 * GIB, available_bytes=-1 * GIB, pressure=PsiMetric(full_avg10=59.85))
    limit.observe(_sg1(thrashing), running=11, now=10.0)

    assert (limit.limit, limit.reason) == (5, LimitReason.memory_pressure)


def test_a_cap_full_of_cache_lets_the_limit_rise() -> None:
    limit = _limit()
    limit.observe(_sg1(None), running=0, now=0.0)

    cached = CgroupMemory(limit_bytes=20 * GIB, available_bytes=18 * GIB, pressure=PsiMetric())
    limit.observe(_sg1(cached), running=32, now=10.0)

    assert (limit.limit, limit.reason) == (32, LimitReason.slow_start)


def _starved(build_full: float) -> SystemHealth:
    """Pods outside the build cgroup starve the host: 2 of 125 GB free, host `full avg10` 30 %."""
    return SystemHealth(
        psi=PsiSnapshot(memory=PsiMetric(full_avg10=30.0)),
        meminfo=MemInfo(mem_total=125 * 1024 * 1024, mem_available=2 * 1024 * 1024),
        cores=48.0,
        build_memory=CgroupMemory(
            limit_bytes=20 * GIB, available_bytes=18 * GIB, pressure=PsiMetric(full_avg10=build_full)
        ),
    )


def test_a_starved_host_lowers_the_limit_once_its_builds_stall() -> None:
    """The cgroup's PSI counts its builds' stalls whatever the cause, so a starved host shows there when it costs them."""
    limit = _limit()
    limit.observe(_sg1(None), running=0, now=0.0)
    limit.observe(_starved(build_full=30.0), running=8, now=10.0)

    assert (limit.limit, limit.reason) == (4, LimitReason.memory_pressure)


def test_a_starved_host_whose_builds_do_not_stall_does_not_lower_the_limit() -> None:
    limit = _limit()
    limit.observe(_sg1(None), running=0, now=0.0)
    limit.observe(_starved(build_full=0.0), running=8, now=10.0)

    assert limit.limit == 32


def test_host_stalls_outside_the_build_cgroup_do_not_lower_the_limit() -> None:
    """dynhetz, 2026-12-02 14:52 UTC: host `full avg10` 2.39 % at 10 of 61 GB free, from sessions swapping in idle
    pages; the build cgroup (no memory limit) read 0.01 %. The limit fell 16 to 3 to 1. nixidae/nixidae#1808."""
    limit = BuildLimit("local", 48, PressureSettings(settle=10.0))
    dynhetz = SystemHealth(
        psi=PsiSnapshot(memory=PsiMetric(full_avg10=2.39)),
        meminfo=MemInfo(mem_total=61 * 1024 * 1024, mem_available=10 * 1024 * 1024),
        cores=16.0,
        build_memory=CgroupMemory(limit_bytes=None, available_bytes=None, pressure=PsiMetric(full_avg10=0.01)),
    )
    limit.observe(dynhetz, running=0, now=0.0)
    limit.observe(dynhetz, running=16, now=10.0)

    assert (limit.limit, limit.reason) == (32, LimitReason.slow_start)


def _io_bound(build_io_full: float | None) -> SystemHealth:
    """Host `io` `full avg10` at 25 %, the high mark, from tasks outside the build cgroup."""
    return SystemHealth(
        psi=PsiSnapshot(io=PsiMetric(full_avg10=25.0)),
        meminfo=MemInfo(mem_total=61 * 1024 * 1024, mem_available=40 * 1024 * 1024),
        cores=16.0,
        build_memory=CgroupMemory(
            limit_bytes=None,
            available_bytes=None,
            pressure=PsiMetric(),
            io_pressure=None if build_io_full is None else PsiMetric(full_avg10=build_io_full),
        ),
    )


def test_host_io_stalls_outside_the_build_cgroup_do_not_lower_the_limit() -> None:
    """dynhetz, 2026-12-02 16:31 UTC: host IO pressure dropped the limit from 32 to 1. nixidae/nixidae#1808."""
    limit = BuildLimit("local", 48, PressureSettings(settle=10.0))
    limit.observe(_io_bound(0.4), running=0, now=0.0)
    limit.observe(_io_bound(0.4), running=16, now=10.0)

    assert (limit.limit, limit.reason) == (32, LimitReason.slow_start)


def test_builds_that_stall_on_io_lower_the_limit() -> None:
    limit = BuildLimit("local", 48, PressureSettings(settle=10.0))
    limit.observe(_io_bound(0.4), running=0, now=0.0)
    limit.observe(_io_bound(25.0), running=16, now=10.0)

    assert (limit.limit, limit.reason) == (8, LimitReason.io_pressure)


def test_without_the_cgroup_s_io_pressure_the_host_s_decides() -> None:
    limit = BuildLimit("local", 48, PressureSettings(settle=10.0))
    limit.observe(_io_bound(0.4), running=0, now=0.0)
    limit.observe(_io_bound(None), running=16, now=10.0)

    assert (limit.limit, limit.reason) == (8, LimitReason.io_pressure)


async def test_the_cgroup_s_io_pressure_is_read() -> None:
    io = "some avg10=1.00 avg60=0.00 avg300=0.00 total=1\nfull avg10=0.40 avg60=0.00 avg300=0.00 total=1\n"
    files = {f"{UNIT}/memory.high": "max\n", f"{UNIT}/memory.max": "max\n", f"{UNIT}/io.pressure": io}

    memory = await cgroup_memory(UNIT, _reader(files))

    assert memory == CgroupMemory(
        limit_bytes=None, available_bytes=None, io_pressure=PsiMetric(some_avg10=1.0, full_avg10=0.4)
    )
    assert SystemHealth(psi=PsiSnapshot(io=PsiMetric(full_avg10=25.0)), build_memory=memory).io_full == 0.4


def test_a_peer_sends_the_build_cgroup_s_io_pressure() -> None:
    sent = _io_bound(3.5)

    got = HEALTH_JSON.validate_json(HEALTH_JSON.dump_json(sent))

    assert got.io_full == pytest.approx(3.5)


def test_placement_sizes_builds_to_the_cap() -> None:
    """`choose_cores` reads this room: the host's 57 GB would give a build far more cores than the cap holds."""
    capped = CgroupMemory(limit_bytes=20 * GIB, available_bytes=3 * GIB)
    store = SimpleNamespace(monitor=SimpleNamespace(health=_sg1(capped)))

    assert memory_room(store, reserved_bytes=1 * GIB) == 2 * GIB  # type: ignore[arg-type]  # reads the monitor alone


class _SampledStore:
    """What the collector reads of a store. A plain class, because the collector keeps weak references."""

    store_id = "sg1"
    build_slots = 1
    build_limit = SimpleNamespace(reason="steady", sampled_at=0.0)

    def __init__(self, health: SystemHealth) -> None:
        self.monitor = SimpleNamespace(health=health)


def _memory_series(health: SystemHealth) -> dict[str, float]:
    collector = StorePressureCollector()
    store = _SampledStore(health)
    collector.register(store)
    return {
        sample.name: sample.value
        for family in collector.collect()
        for sample in family.samples
        if "memory" in sample.name
    }


def test_the_metrics_tell_the_builds_memory_from_the_host_s() -> None:
    """A build that starved under its cgroup's limit ran on a host with much free memory (nixidae/nixidae#2502)."""
    capped = _sg1(CgroupMemory(limit_bytes=20 * GIB, available_bytes=3 * GIB))
    host = capped.meminfo
    assert host is not None

    assert _memory_series(capped) == {
        "pynixd_store_memory_available_bytes": host.mem_available * 1024,
        "pynixd_store_build_memory_available_bytes": 3 * GIB,
        "pynixd_store_build_memory_bytes": 20 * GIB,
    }


def test_without_a_cgroup_limit_the_metrics_give_the_host_s_memory_to_the_builds() -> None:
    free = _sg1(None)
    host = free.meminfo
    assert host is not None

    assert _memory_series(free) == {
        "pynixd_store_memory_available_bytes": host.mem_available * 1024,
        "pynixd_store_build_memory_available_bytes": host.mem_available * 1024,
        "pynixd_store_build_memory_bytes": host.mem_total * 1024,
    }


def test_the_module_s_setting_reaches_the_local_store() -> None:
    """sg1's settings as its NixOS module renders them: a top-level `pressure`, and `stores.local` without one."""
    local = {"type": "local-socket", "managed": True, "monitor": False, "gc_target_usage": 0.5}
    rendered = {"unix_path": None, "pressure": {"build_cgroup": str(UNIT)}, "stores": {"local": local}}

    client = PynixdSettings.model_validate(rendered).to_stores()[LOCAL_STORE_ID].daemon_client

    assert client is not None
    assert client.build_memory_sampler() is not None


def test_a_peer_sends_the_build_cgroup() -> None:
    """A reverse builder's own pynixd reads the cgroup; the controller gets it in the health stream."""
    sent = _sg1(CgroupMemory(limit_bytes=20 * GIB, available_bytes=0, pressure=PsiMetric(full_avg10=59.85)))

    got = HEALTH_JSON.validate_json(HEALTH_JSON.dump_json(sent))

    assert got.build_memory == sent.build_memory
    assert got.memory_full == pytest.approx(59.85)


async def test_each_sample_carries_the_build_cgroup() -> None:
    seen: list[SystemHealth] = []
    poller = GenericResourcePoller(PressureSettings(), seen.append, _reader({}))

    async def sample() -> CgroupMemory | None:
        return await cgroup_memory(UNIT, _reader(SG1))

    poller.build_memory_fn = sample
    await poller._publish_sample(SystemHealth())  # noqa: SLF001 -- the sample hook is the unit

    assert [h.build_memory.limit_bytes for h in seen if h.build_memory] == [20 * GIB]
    assert seen[0].memory_full == pytest.approx(59.85)


@pytest.mark.parametrize(
    ("proc_self_cgroup", "expected"),
    [
        ("0::/system.slice/pynixd.service\n", "/sys/fs/cgroup/system.slice/pynixd.service"),
        ("0::/system.slice/pynixd.service/pynixd\n", "/sys/fs/cgroup/system.slice/pynixd.service"),
        ("0::/\n", "/sys/fs/cgroup"),
        ("0::/pynixd\n", "/sys/fs/cgroup"),
        ("0::/system.slice/pynixd.service/.control\n", "/sys/fs/cgroup/system.slice/pynixd.service"),
    ],
    ids=["systemd", "systemd-leaf", "pod", "pod-leaf", "hand-over-successor"],
)
def test_a_daemonless_pynixd_s_builds_run_below_its_delegation(proc_self_cgroup: str, expected: str) -> None:
    """Under systemd the unit's cgroup; in a pod's cgroup namespace the root, which is the container's cgroup."""
    assert delegation(proc_self_cgroup) == Path(expected)


ROOT = Path("/sys/fs/cgroup")


async def test_a_pod_s_limit_sits_on_the_namespace_root() -> None:
    pod = {
        f"{ROOT}/memory.high": "max\n",
        f"{ROOT}/memory.max": str(8 * GIB),
        f"{ROOT}/memory.current": str(6 * GIB),
        f"{ROOT}/memory.stat": "anon 6442450944\nfile 0\nshmem 0\nslab_reclaimable 0\n",
        f"{ROOT}/memory.pressure": QUIET,
    }

    memory = await cgroup_memory(ROOT, _reader(pod))

    assert memory == CgroupMemory(limit_bytes=8 * GIB, available_bytes=2 * GIB, pressure=PsiMetric())


async def test_the_host_s_root_adds_no_limit() -> None:
    """The real root has `memory.pressure` and `memory.stat`, and no `memory.max`."""
    files = {**SG1, f"{UNIT}/memory.high": "max\n", f"{UNIT}/memory.max": "max\n", f"{ROOT}/memory.pressure": PRESSURE}

    memory = await cgroup_memory(UNIT, _reader(files))

    assert memory is not None
    assert (memory.limit_bytes, memory.available_bytes) == (None, None)
