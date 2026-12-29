"""A store's build limit follows the pressure of its host. Issue #98.

The gate this replaces held every pool acquire, reads included, on one
threshold, and failed the operation after 5 s. The limit moves between 1 and
the build pool size, holds inside a band so one sample cannot flap it, and
gates only the start of a build.
"""

from __future__ import annotations

import time

import anyio

from nix_daemon_protocol.ids import LOCAL_STORE_ID, RequestId, StoreId
from pynixd import state as state_collector
from pynixd.config import PressureSettings, PynixdSettings
from pynixd.context import PynixdContext
from pynixd.monitor import DummyResourceMonitor, GenericResourcePoller
from pynixd.pressure import BuildLimit, LimitReason
from pynixd.psi import MemInfo, PsiMetric, PsiSnapshot, SystemHealth
from pynixd.scheduler import Scheduler
from pynixd_store.memory_model import MemoryModel
from tests.functional.mock_store import MockStore
from tests.unit.test_local_build_slots import _options, _request

GIB_KB = 1024 * 1024


def _health(
    cpu_some: float = 0.0,
    memory_full: float = 0.0,
    io_full: float = 0.0,
    available_gib: float = 32.0,
    cores: float = 8.0,
) -> SystemHealth:
    return SystemHealth(
        psi=PsiSnapshot(
            cpu=PsiMetric(some_avg10=cpu_some),
            memory=PsiMetric(full_avg10=memory_full),
            io=PsiMetric(full_avg10=io_full),
        ),
        meminfo=MemInfo(mem_total=64 * GIB_KB, mem_available=int(available_gib * GIB_KB)),
        cores=cores,
    )


def _limit(ceiling: int = 64, **settings: float) -> BuildLimit:
    return BuildLimit("builder", ceiling, PressureSettings(settle=10.0, **settings))  # type: ignore[arg-type]  # floats only


def _steady(limit: BuildLimit, value: int) -> None:
    """*limit* past slow start at *value*, set here so that the type checker does not narrow it at the caller."""
    limit.limit, limit.slow_start = value, False


def test_no_signal_leaves_the_ceiling() -> None:
    limit = _limit()
    limit.observe(SystemHealth(), running=0, now=0.0)
    assert (limit.limit, limit.reason) == (64, LimitReason.unmonitored)


def test_a_build_in_the_lane_counts_against_the_ceiling_alone() -> None:
    limit = _limit(ceiling=16)
    assert limit.has_room(15)
    assert not limit.has_room(16, in_lane=1)
    limit.limit = 8
    assert limit.has_room(8, in_lane=1)
    assert not limit.has_room(8)


def test_a_short_silence_keeps_the_limit() -> None:
    """A pause of central silences every builder at once: the ceiling would fill each one with builds."""
    limit = _limit()
    limit.observe(_health(cores=8.0), running=0, now=0.0)
    limit.observe(_health(available_gib=0.5), running=8, now=1.0)
    fallen = limit.limit

    limit.observe(SystemHealth(), running=1, now=7.0)
    assert limit.limit == fallen
    limit.observe(_health(), running=1, now=9.0)
    assert limit.limit == fallen


def test_a_long_silence_leaves_the_ceiling() -> None:
    limit = _limit()
    limit.observe(_health(cores=8.0), running=0, now=0.0)
    limit.observe(SystemHealth(), running=0, now=61.0)
    assert (limit.limit, limit.reason) == (64, LimitReason.unmonitored)


def test_disabled_leaves_the_ceiling_under_pressure() -> None:
    limit = BuildLimit("builder", 64, PressureSettings(enabled=False))
    limit.observe(_health(memory_full=50.0), running=10, now=0.0)
    assert limit.limit == 64


def test_slow_start_begins_at_the_core_count_and_doubles_once_per_settle() -> None:
    limit = _limit()
    limit.observe(_health(cores=8.0), running=0, now=0.0)
    assert (limit.limit, limit.reason) == (8, LimitReason.slow_start)

    assert not limit.observe(_health(), running=8, now=5.0), "a rise before the settle time"
    assert limit.observe(_health(), running=8, now=10.0)
    assert limit.limit == 16
    assert not limit.observe(_health(), running=10, now=25.0), "free slots: nothing to grow for"
    assert limit.limit == 16


def test_memory_stall_halves_the_running_builds_and_ends_slow_start() -> None:
    limit = _limit()
    limit.observe(_health(), running=0, now=0.0)
    limit.observe(_health(), running=8, now=10.0)
    limit.observe(_health(memory_full=5.0, available_gib=8.0), running=12, now=11.0)
    assert (limit.limit, limit.reason) == (6, LimitReason.memory_pressure)
    assert not limit.slow_start

    limit.observe(_health(memory_full=5.0, available_gib=8.0), running=12, now=15.0)
    assert limit.limit == 6, "a second fall before avg10 can show the first"
    limit.observe(_health(memory_full=5.0, available_gib=8.0), running=6, now=21.0)
    assert limit.limit == 3


def test_the_band_between_the_marks_holds() -> None:
    """One mark would flap at every sample that crosses it."""
    limit = _limit()
    limit.observe(_health(), running=0, now=0.0)
    for t, memory_full in enumerate((1.0, 1.9, 0.6, 1.5), start=20):
        limit.observe(_health(memory_full=memory_full, available_gib=8.0), running=8, now=float(t * 10))
        assert (limit.limit, limit.reason) == (8, LimitReason.memory_pressure)


def test_a_memory_stall_with_memory_to_spare_leaves_the_limit_to_rise() -> None:
    """Swap-in of idle pages reads as host-wide `full`; with most memory free, builds did not cause it."""
    limit = _limit()
    limit.observe(_health(), running=0, now=0.0)
    limit.observe(_health(memory_full=5.0, available_gib=38.0), running=8, now=10.0)
    assert (limit.limit, limit.reason) == (16, LimitReason.slow_start)


def test_a_memory_stall_counts_on_a_host_that_gives_no_meminfo() -> None:
    limit = _limit()
    limit.observe(_health(), running=0, now=0.0)
    stalled = SystemHealth(psi=_health(memory_full=5.0).psi, cores=8.0)
    limit.observe(stalled, running=8, now=10.0)
    assert (limit.limit, limit.reason) == (4, LimitReason.memory_pressure)


def test_cpu_pressure_holds_but_never_falls() -> None:
    limit = _limit()
    limit.observe(_health(), running=0, now=0.0)
    limit.observe(_health(cpu_some=99.0), running=8, now=20.0)
    assert (limit.limit, limit.reason) == (8, LimitReason.cpu_pressure)


def test_low_memory_falls_and_the_floor_is_one() -> None:
    limit = _limit()
    limit.observe(_health(), running=0, now=0.0)
    for t in range(10):
        limit.observe(_health(available_gib=0.5), running=1, now=float(t * 10))
    assert (limit.limit, limit.reason) == (1, LimitReason.low_memory)
    assert limit.has_room(0)


def test_after_a_fall_the_limit_grows_one_at_a_time() -> None:
    limit = _limit()
    limit.observe(_health(), running=0, now=0.0)
    limit.observe(_health(io_full=40.0), running=8, now=1.0)
    assert limit.limit == 4
    limit.observe(_health(), running=4, now=11.0)
    limit.observe(_health(), running=5, now=21.0)
    assert (limit.limit, limit.reason) == (6, LimitReason.steady)


def test_a_build_that_waited_is_demand_with_every_slot_free_at_the_sample() -> None:
    """Builds of 1.5 s end between samples of 2 s: the count at the sample missed every one that waited."""
    limit = _limit()
    limit.observe(_health(), running=0, now=0.0)
    limit.observe(_health(io_full=40.0), running=8, now=1.0)
    assert limit.limit == 4

    assert not limit.observe(_health(), running=0, now=11.0)
    limit.note_waiting()
    assert limit.observe(_health(), running=0, now=21.0)
    assert limit.limit == 5
    assert not limit.observe(_health(), running=0, now=31.0), "a wait counts for one sample"


def test_after_a_fall_the_limit_doubles_back_to_half_of_what_it_was() -> None:
    """dynhetz, 2026-12-28: one 24 GiB build cut 48 to 1, and one build a step held it under 10 for 16 minutes."""
    limit = _limit()
    limit.observe(_health(), running=0, now=0.0)
    _steady(limit, 48)
    limit.observe(_health(memory_full=3.0, available_gib=8.0), running=2, now=1.0)
    assert limit.limit == 1

    seen = []
    for t in range(2, 9):
        limit.note_waiting()
        limit.observe(_health(), running=0, now=t * 10.0)
        seen.append(limit.limit)
    assert seen == [2, 4, 8, 16, 24, 25, 26]
    assert limit.reason == LimitReason.steady


def test_pressure_during_the_recovery_falls_again() -> None:
    limit = _limit()
    limit.observe(_health(), running=0, now=0.0)
    _steady(limit, 48)
    limit.observe(_health(memory_full=3.0, available_gib=8.0), running=2, now=1.0)
    for t in (2, 3, 4):
        limit.note_waiting()
        limit.observe(_health(), running=0, now=t * 10.0)
    assert limit.limit == 8

    limit.observe(_health(memory_full=3.0, available_gib=8.0), running=8, now=41.0)
    assert limit.limit == 4
    limit.note_waiting()
    limit.observe(_health(), running=4, now=51.0)
    assert limit.limit == 5, "after the second fall, half of 8 is the limit already: one at a time"


def test_load_holds_a_builder_without_psi() -> None:
    limit = _limit()
    health = SystemHealth(load1=24.0, cores=8.0)
    limit.observe(health, running=0, now=0.0)
    limit.observe(health, running=8, now=20.0)
    assert (limit.limit, limit.reason) == (8, LimitReason.load)


async def test_the_poller_reads_a_host_without_psi_or_cgroups() -> None:
    files = {"/proc/meminfo": "MemTotal: 1000 kB\nMemAvailable: 400 kB\n", "/proc/loadavg": "3.5 2 1 1/2 3\n"}

    async def read(path: str) -> str | None:
        return files.get(path)

    seen: list[SystemHealth] = []
    poller = GenericResourcePoller(PressureSettings(), seen.append, read)
    health = await poller.sample()
    assert health.psi is None
    assert health.meminfo is not None and health.meminfo.mem_available == 400
    assert health.load1 == 3.5
    assert health.has_signal


async def test_a_store_at_its_limit_holds_the_build_and_says_why() -> None:
    store = MockStore("local", feature_matrix={"x86_64-linux": set()})
    ctx = PynixdContext(settings=PynixdSettings(), _stores={LOCAL_STORE_ID: store})
    ctx.scheduler = scheduler = Scheduler(ctx)
    store.build_limit.limit = 0
    await scheduler.queue.enqueue(_request("1"), from_goal_path=True, goal_request_id=RequestId(7), options=_options(4))

    await scheduler.schedule()

    builds = state_collector.collect(ctx, ["builds"]).builds
    assert builds is not None
    assert [(row.state, row.waits_for) for row in builds] == [("pending", "pressure")]


async def test_a_build_held_at_the_limit_is_demand_for_the_next_sample() -> None:
    store = MockStore("local", feature_matrix={"x86_64-linux": set()})
    ctx = PynixdContext(settings=PynixdSettings(), _stores={LOCAL_STORE_ID: store})
    ctx.scheduler = scheduler = Scheduler(ctx)
    limit = store.build_limit
    limit.observe(_health(), running=0, now=0.0)
    _steady(limit, 0)
    await scheduler.queue.enqueue(_request("1"), from_goal_path=True, goal_request_id=RequestId(7), options=_options(4))

    await scheduler.schedule()

    assert limit.observe(_health(), running=0, now=20.0)
    assert limit.limit == 1


async def test_the_state_names_a_small_build_and_its_lane() -> None:
    store = MockStore("local", feature_matrix={"x86_64-linux": set()})
    ctx = PynixdContext(settings=PynixdSettings(), _stores={LOCAL_STORE_ID: store})
    ctx.scheduler = scheduler = Scheduler(ctx)
    for name in ("1", "2"):
        build_id, _ = await scheduler.queue.enqueue(_request(name), from_goal_path=True, goal_request_id=RequestId(7))
        build = scheduler.queue.by_id[build_id]
        build.assigned_store_id = LOCAL_STORE_ID
        build.worker = anyio.CancelScope()
    build.expected_duration, build.memory_model = 1000, MemoryModel(2**20, 0.0)
    build.lane_since = time.monotonic()

    builds = state_collector.collect(ctx, ["builds"]).builds

    assert builds is not None
    assert [(row.small, row.lane) for row in builds] == [(False, False), (True, True)]
    assert scheduler.running_on(LOCAL_STORE_ID) == 1


async def test_a_build_killed_for_memory_waits_for_room_and_says_why() -> None:
    """It is no demand for a machine of a pool: that is `held_by_pressure`, which the provisioner reads."""
    store = MockStore("local", feature_matrix={"x86_64-linux": set()})
    store.monitor = DummyResourceMonitor(PressureSettings(), store.on_pressure_sample)
    store.monitor.health = _health(available_gib=1.0)
    ctx = PynixdContext(settings=PynixdSettings(), _stores={LOCAL_STORE_ID: store})
    ctx.scheduler = scheduler = Scheduler(ctx)
    build_id, _ = await scheduler.queue.enqueue(
        _request("1"), from_goal_path=True, goal_request_id=RequestId(7), options=_options(4)
    )
    scheduler.queue.by_id[build_id].was_killed_for_room(1024**3)

    await scheduler.schedule()

    builds = state_collector.collect(ctx, ["builds"]).builds
    assert builds is not None
    assert [(row.state, row.waits_for) for row in builds] == [("pending", "pressure")]
    assert scheduler.held_by_pressure == set()


async def test_a_build_that_prefers_the_full_local_store_says_so_beside_a_store_with_room() -> None:
    full = MockStore("local", feature_matrix={"x86_64-linux": set()})
    full.build_limit.limit = 0
    idle = MockStore("idle", feature_matrix={"x86_64-linux": set()})
    ctx = PynixdContext(settings=PynixdSettings(), _stores={LOCAL_STORE_ID: full, StoreId("idle"): idle})
    ctx.scheduler = scheduler = Scheduler(ctx)
    request = _request("1")
    request.derivation.env["preferLocalBuild"] = "1"
    await scheduler.queue.enqueue(request, from_goal_path=True, goal_request_id=RequestId(7), options=_options(4))

    await scheduler.schedule()

    builds = state_collector.collect(ctx, ["builds"]).builds
    assert builds is not None
    assert [(row.state, row.waits_for) for row in builds] == [("pending", "pressure")]


async def test_reads_never_wait_for_the_build_limit() -> None:
    store = MockStore("lanes-limit", feature_matrix={"x86_64-linux": set()})
    store.build_limit.limit = 0
    with anyio.fail_after(1):
        async with store.transfer_conn():
            pass


async def test_a_rising_limit_runs_a_scheduling_pass() -> None:
    store = MockStore("local", feature_matrix={"x86_64-linux": set()})
    ctx = PynixdContext(settings=PynixdSettings(), _stores={LOCAL_STORE_ID: store})
    scheduler = Scheduler(ctx)
    store.build_limit = BuildLimit("local", 64, PressureSettings(initial_limit=1, settle=0.0))
    store.on_pressure_sample(_health())
    assert store.build_limit.limit == 1
    scheduler.trigger_event = anyio.Event()

    await _run_builds(scheduler, 1)
    store.on_pressure_sample(_health())

    assert store.build_limit.limit == 2
    assert scheduler.trigger_event.is_set()


async def _run_builds(scheduler: Scheduler, count: int) -> None:
    """Put *count* builds on the local store as a worker runs them, with no connection open."""
    for name in "0123456789abcd"[:count]:
        build_id, _ = await scheduler.queue.enqueue(
            _request(name), from_goal_path=True, goal_request_id=RequestId(7), options=_options(64)
        )
        build = scheduler.queue.by_id[build_id]
        build.assigned_store_id = LOCAL_STORE_ID
        build.worker = anyio.CancelScope()


async def test_the_limit_counts_the_builds_the_scheduler_runs_not_connections() -> None:
    """A daemonless local store has no build pool, so it saw 0 builds.

    Then one fall took the limit from 16 to 1, and no rise ever came: a rise
    needs every slot in use. dynhetz held 1 slot for an hour. nixidae/nixidae#1808.
    """
    store = MockStore("local", feature_matrix={"x86_64-linux": set()})
    ctx = PynixdContext(settings=PynixdSettings(), _stores={LOCAL_STORE_ID: store})
    scheduler = Scheduler(ctx)
    store.build_limit = BuildLimit("local", 64, PressureSettings(initial_limit=16, settle=0.0))
    store.on_pressure_sample(_health())
    await _run_builds(scheduler, 12)
    assert store.build_pool.active_connections == 0

    store.on_pressure_sample(_health(memory_full=5.0, available_gib=8.0))
    assert store.build_limit.limit == 6, "a fall halves the 12 builds that run"

    store.on_pressure_sample(_health())
    assert store.build_limit.limit == 8, "12 builds fill 6 slots, so a quiet sample doubles it, to half of 16 at most"


async def test_a_store_no_scheduler_watches_still_samples() -> None:
    """`pynixd state` shows its limit and reason; no scheduler places builds there, so none run."""
    store = MockStore("unscheduled", feature_matrix={"x86_64-linux": set()})
    store.build_limit = BuildLimit("unscheduled", 64, PressureSettings(initial_limit=4, settle=0.0))
    store.on_pressure_sample(_health())
    assert (store.build_limit.limit, store.build_limit.sampled_at is not None) == (4, True)
