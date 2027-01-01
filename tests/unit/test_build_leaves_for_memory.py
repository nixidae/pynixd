"""A build that gets nowhere leaves its store while another one has the room. nixidae/nixidae#2502,
``docs/design/builds-that-get-nowhere.md``."""

from __future__ import annotations

import time
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

import anyio

from nix_daemon_protocol.ids import LOCAL_STORE_ID, RequestId, StoreId
from pynixd.allocator import RankedStore
from pynixd.blocked import ROOM_WAIT
from pynixd.build_queue import BuildQueue
from pynixd.config import PressureSettings, PynixdSettings
from pynixd.context import PynixdContext
from pynixd.monitor import DummyResourceMonitor
from pynixd.psi import MemInfo, StuckBuild, SystemHealth
from pynixd.read_watch import PART_SECONDS
from pynixd.scheduler import Scheduler
from pynixd.serde import BuildMode
from pynixd.system_features import with_terms
from pynixd.terms import Terms
from tests._conftest.execution import queued
from tests._conftest.placement import FakeMonitor, FakeStore, FixedRanking, Spawned, fake_placer, options
from tests.functional.mock_store import MockStore
from tests.unit.test_local_build_slots import _options, _request

if TYPE_CHECKING:
    import pytest

    from pynixd.build_queue import QueuedBuild
    from pynixd.store.base import Store

GIB = 2**30
SMALL = StoreId("small")
LARGE = StoreId("large")
STUCK = StuckBuild(read_bytes=400 * GIB, could_hold_bytes=4 * GIB)


def _health(available: int, **stuck: StuckBuild) -> SystemHealth:
    return SystemHealth(
        meminfo=MemInfo(mem_total=64 * GIB // 1024, mem_available=available // 1024),
        stuck=dict(stuck.items()),
    )


def _store(name: StoreId, available: int, **more: Any) -> MockStore:
    store = MockStore(name, **{"feature_matrix": {"x86_64-linux": set()}, **more})
    store.monitor = DummyResourceMonitor(PressureSettings(), store.on_pressure_sample)
    store.monitor.health = _health(available)
    return store


@dataclass
class Farm:
    """A build that runs on a store with 4 GiB, and another store."""

    scheduler: Scheduler
    small: MockStore
    large: MockStore
    spawned: Spawned
    build: QueuedBuild
    worker: anyio.CancelScope

    @classmethod
    async def of(cls, *, large: int = 8 * GIB, jobs: int = 4, here: StoreId = SMALL, **more: Any) -> Farm:
        small, other = _store(here, GIB), _store(LARGE, large, **more)
        stores: dict[StoreId, Store] = {store.store_id: store for store in (small, other)}
        if here != LOCAL_STORE_ID:
            stores[LOCAL_STORE_ID] = MockStore(LOCAL_STORE_ID, feature_matrix={"riscv64-linux": set()})
        scheduler = Scheduler(PynixdContext(settings=PynixdSettings(), _stores=stores))
        scheduler.placer.spawn = spawned = Spawned()  # type: ignore[assignment]  # it starts nothing
        build = await cls.runs(scheduler, "1", here, jobs)
        assert build.worker is not None
        return cls(scheduler, small, other, spawned, build, build.worker)

    @staticmethod
    async def runs(scheduler: Scheduler, name: str, on: StoreId, jobs: int = 4) -> QueuedBuild:
        build_id, _ = await scheduler.queue.enqueue(
            _request(name), from_goal_path=True, goal_request_id=RequestId(7), options=_options(jobs)
        )
        build = scheduler.queue.by_id[build_id]
        build.assigned_store_id, build.started_at = on, time.monotonic()
        build.worker = anyio.CancelScope()
        return build

    def sample(self, *builds: QueuedBuild) -> None:
        """A sample of the small store that names *builds*, or the one of this farm."""
        named = {build.request.drv_path.base_name(): STUCK for build in builds or (self.build,)}
        self.small.on_pressure_sample(_health(GIB, **named))

    @property
    def left(self) -> bool:
        gone = self.worker.cancel_called
        assert gone == (SMALL in self.build.left_for_memory or LOCAL_STORE_ID in self.build.left_for_memory)
        return gone


async def test_it_goes_to_the_store_with_twice_the_memory() -> None:
    farm = await Farm.of()

    farm.sample()

    assert farm.left
    assert farm.build.is_pending
    assert farm.build.assigned_store_id is None
    assert not farm.build.store_failures, "no store failed"
    assert farm.build.needs_room_bytes == 8 * GIB, "else it may go to another small one"
    await farm.scheduler.schedule()
    assert farm.spawned.stores == [LARGE]
    said = b"small has too little memory for this build: it read 400 GiB from the disk in 30 minutes"
    assert said in farm.build.log_bytes()


async def test_with_one_byte_less_there_it_runs_on() -> None:
    farm = await Farm.of(large=8 * GIB - 1024)
    farm.sample()
    assert not farm.left


async def test_it_leaves_later_when_the_room_comes_later() -> None:
    farm = await Farm.of(large=GIB)
    farm.sample()
    assert not farm.left
    assert farm.large.monitor is not None
    farm.large.monitor.health = _health(9 * GIB)
    farm.sample()
    assert farm.left


async def test_a_store_that_is_full_or_cannot_build_it_is_no_reason() -> None:
    full = await Farm.of()
    full.large.build_limit.limit = 0
    full.sample()
    assert not full.left

    other_system = await Farm.of(feature_matrix={"aarch64-linux": set()})
    other_system.sample()
    assert not other_system.left

    silent = await Farm.of()
    assert silent.large.monitor is not None
    silent.large.monitor.silent = True
    silent.sample()
    assert not silent.left


async def test_a_store_that_failed_it_is_no_reason() -> None:
    farm = await Farm.of()
    farm.build.store_failures[LARGE] = 1
    farm.sample()
    assert not farm.left


async def test_a_sample_that_does_not_name_it_ends_nothing() -> None:
    farm = await Farm.of()
    farm.small.on_pressure_sample(_health(GIB))
    farm.large.on_pressure_sample(_health(8 * GIB, **{farm.build.request.drv_path.base_name(): STUCK}))
    assert not farm.left


async def test_it_leaves_a_store_once_and_ranks_it_last() -> None:
    farm = await Farm.of()
    farm.build.left_for_memory.add(SMALL)
    farm.sample()
    assert not farm.worker.cancel_called

    farm.build.worker = None
    farm.build.was_killed_for_room(4 * GIB)
    farm.build.room_wanted_since = time.monotonic() - ROOM_WAIT
    farm.small.priority, farm.large.priority = 100.0, 0.01
    await farm.scheduler.schedule()
    assert farm.spawned.stores == [LARGE]


async def test_an_earlier_kill_says_how_much_it_needs() -> None:
    """Placement asks for twice the most that it ever held. Ended for less, it would wait, or start here again."""
    farm = await Farm.of(large=10 * GIB)
    farm.build.was_killed_for_room(20 * GIB)
    farm.sample()
    assert not farm.left


async def test_it_does_not_start_again_on_the_store_that_it_left() -> None:
    """A build that outgrew a machine may take any store that runs nothing. Here that is the one that it left."""
    farm = await Farm.of()
    farm.build.outgrew = True
    farm.sample()
    assert farm.left
    assert farm.large.monitor is not None
    farm.large.monitor.health = _health(5 * GIB)
    await farm.scheduler.schedule()
    assert farm.spawned.stores == []


async def test_the_store_that_it_left_stays_last_for_a_build_with_no_history() -> None:
    farm = await Farm.of(here=LOCAL_STORE_ID)
    farm.sample()
    assert farm.left
    assert farm.small.monitor is not None
    assert farm.large.monitor is not None
    farm.small.monitor.health, farm.large.monitor.health = _health(9 * GIB), _health(5 * GIB)
    farm.build.room_wanted_since = time.monotonic() - ROOM_WAIT
    assert farm.build.is_unseen
    await farm.scheduler.schedule()
    assert farm.spawned.stores == [LARGE]


async def test_a_store_outside_the_pool_that_claims_it_is_no_reason() -> None:
    """The pass that follows gives it to none but the pool's."""
    farm = await Farm.of()
    farm.scheduler.claim = lambda *_: "pool"
    farm.sample()
    assert not farm.left


async def test_a_build_that_waited_long_enough_holds_nobody_back() -> None:
    farm = await Farm.of()
    waits = await Farm.runs(farm.scheduler, "2", SMALL)
    waits.worker = None
    waits.was_killed_for_room(4 * GIB)
    waits.room_wanted_since = time.monotonic() - ROOM_WAIT
    farm.sample()
    assert farm.left


async def test_the_memory_of_a_build_that_ran_there_for_a_while_is_in_the_figures() -> None:
    farm = await Farm.of(large=15 * GIB)
    there = await Farm.runs(farm.scheduler, "2", LARGE)
    there.was_killed_for_room(4 * GIB)
    there.started_at = time.monotonic() - ROOM_WAIT
    farm.sample()
    assert farm.left


async def test_a_store_that_goes_takes_its_rest_with_it() -> None:
    """A builder can come back under its old id."""
    farm = await Farm.of()
    farm.sample()
    assert farm.left
    farm.scheduler.forget_store(SMALL)
    assert not farm.scheduler._rests_until


async def test_exploration_does_not_go_back() -> None:
    queue = BuildQueue()
    build = await queued(queue)
    small, large = (RankedStore(name, 0.0, FakeStore(name)) for name in (SMALL, LARGE))
    placer = fake_placer(queue, FixedRanking.of(large.store, small.store), Spawned())
    assert [c.store_id for c in placer._to_measure(build, [small, large], large)] == [SMALL, LARGE]
    build.left_for_memory.add(SMALL)
    assert [c.store_id for c in placer._to_measure(build, [small, large], large)] == [LARGE]


async def test_one_leaves_and_the_others_get_time(monkeypatch: pytest.MonkeyPatch) -> None:
    """Under one limit each of them reads much, and what stays may fit."""
    farm = await Farm.of(large=60 * GIB)
    beside = await Farm.runs(farm.scheduler, "2", SMALL)
    worker = beside.worker
    assert worker is not None
    farm.sample(farm.build, beside)
    assert farm.left != worker.cancel_called
    await farm.scheduler.schedule()
    farm.sample(farm.build, beside)
    assert [farm.worker.cancel_called, worker.cancel_called].count(True) == 1

    later = time.monotonic() + 2 * PART_SECONDS + 1
    monkeypatch.setattr(time, "monotonic", lambda: later)
    farm.sample(farm.build, beside)
    assert farm.worker.cancel_called
    assert worker.cancel_called


async def test_the_one_that_read_most_leaves_first() -> None:
    farm = await Farm.of(large=60 * GIB)
    beside = await Farm.runs(farm.scheduler, "2", SMALL)
    assert beside.worker is not None
    most = StuckBuild(900 * GIB, 4 * GIB)
    names = farm.build.request.drv_path.base_name(), beside.request.drv_path.base_name()
    worker = beside.worker
    farm.small.on_pressure_sample(_health(GIB, **{names[0]: STUCK, names[1]: most}))
    assert worker.cancel_called
    assert not farm.left


async def test_none_leaves_while_another_build_waits_for_the_memory() -> None:
    farm = await Farm.of()
    waits = await Farm.runs(farm.scheduler, "2", SMALL)
    waits.worker = None
    waits.was_killed_for_room(4 * GIB)
    farm.sample()
    assert not farm.left


async def test_the_memory_that_a_build_there_will_take_is_not_free() -> None:
    farm = await Farm.of(large=15 * GIB)
    there = await Farm.runs(farm.scheduler, "2", LARGE)
    there.was_killed_for_room(4 * GIB)
    farm.sample()
    assert not farm.left


async def test_a_build_squeezed_before_needs_more_beside_others() -> None:
    """Placement asks the same: else the build is ended, and waits."""
    farm = await Farm.of(large=15 * GIB)
    await Farm.runs(farm.scheduler, "2", LARGE)
    farm.build.kills_in_company = 2
    farm.sample()
    assert not farm.left


async def test_a_build_with_a_limit_of_its_own_stays() -> None:
    farm = await Farm.of(feature_matrix={"x86_64-linux": {"pynixd-memory-limit"}})
    farm.build.request = with_terms(farm.build.request, Terms(memory=4 * GIB))
    farm.sample()
    assert not farm.left

    farm.build.request = with_terms(farm.build.request, Terms(memory=6 * GIB))
    farm.sample()
    assert farm.left


async def test_a_check_and_a_build_that_prefers_the_local_store_stay() -> None:
    check = await Farm.of()
    check.build.request.build_mode = BuildMode.CHECK
    check.sample()
    assert not check.left

    local = await Farm.of(here=LOCAL_STORE_ID)
    local.build.request.derivation.env["preferLocalBuild"] = "1"
    local.sample()
    assert not local.left


async def test_a_build_leaves_the_local_store_too() -> None:
    farm = await Farm.of(here=LOCAL_STORE_ID)
    farm.sample()
    assert farm.left


async def test_it_stays_while_only_its_outputs_are_on_their_way() -> None:
    farm = await Farm.of()
    farm.build.note_that_it_only_sends()
    farm.sample()
    assert not farm.left


async def test_it_stays_while_a_new_process_takes_over() -> None:
    """The successor takes each queued build before any ranking, and can put it back on this machine."""
    farm = await Farm.of()
    farm.scheduler.handoff = farm.scheduler.builder_for(farm.large, farm.large)
    farm.sample()
    assert not farm.left


async def _roomier(store: FakeStore, *, jobs: int = 4, running: int = 0) -> bool:
    """Whether *store*, with 8 GiB free, is a reason for a build to leave."""
    store.monitor = FakeMonitor(_health(8 * GIB))
    queue = BuildQueue()
    build = await queued(queue, options=options(jobs))
    build.assigned_store_id, build.worker = SMALL, anyio.CancelScope()
    local = store if store.store_id == LOCAL_STORE_ID else None
    placer = fake_placer(queue, FixedRanking.of(store), Spawned(), stores={store.store_id: store}, local=local)
    return placer.has_roomier_store(build, 8 * GIB, {store.store_id: running})


async def test_memory_that_got_free_on_its_own_store_is_no_reason() -> None:
    assert await _roomier(FakeStore(LARGE), running=1)
    assert not await _roomier(FakeStore(SMALL), running=1)


async def test_the_local_store_is_no_reason_for_a_client_that_forbids_it() -> None:
    assert await _roomier(FakeStore(LOCAL_STORE_ID))
    assert not await _roomier(FakeStore(LOCAL_STORE_ID), jobs=0)


async def test_build_pods_are_no_reason() -> None:
    """Their node has the memory only on paper: the scheduler of Kubernetes counts requests."""
    assert await _roomier(FakeStore(LARGE))
    assert not await _roomier(FakeStore(LARGE, own_pods=True))


async def test_a_rented_machine_is_a_reason_only_while_no_build_runs_there() -> None:
    assert await _roomier(FakeStore(LARGE), running=1)
    assert await _roomier(FakeStore(LARGE, pool="large"))
    assert not await _roomier(FakeStore(LARGE, pool="large"), running=1)
