"""Why no builder takes a build, since when, and when a build pod does (``docs/design/liveness.md``, part H)."""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from typing import TYPE_CHECKING

import pytest

from nix_daemon_protocol.ids import LOCAL_STORE_ID, StoreId
from pynixd.allocator import BuildAllocator, TelemetryStoreRanker
from pynixd.blocked import ROOM_WAIT, Blocked
from pynixd.build_queue import BuildQueue
from pynixd.config import PressureSettings, StoreRankingSettings
from pynixd.placement import StartFailure
from pynixd.pressure import BuildLimit
from pynixd.psi import CgroupMemory, DiskSpace, MemInfo, SystemHealth
from pynixd.serde import BuildMode
from tests._conftest.execution import queued
from tests._conftest.placement import FakeMonitor, FakeStore, Spawned, fake_placer, options

if TYPE_CHECKING:
    from nix_daemon_protocol.logs import LogMessage
    from pynixd.build_queue import QueuedBuild
    from pynixd.placement import Placer

pytestmark = pytest.mark.anyio

GIB = 2**30
MIB = 2**20
NODE = StoreId("node")
OTHER = StoreId("other")
PODS = StoreId("pods")
BORROWED = StoreId("borrowed")


def _health(*, disk: int = 100 * GIB, memory: int = 8 * GIB) -> SystemHealth:
    return SystemHealth(
        disk=DiskSpace(free_bytes=disk, total_bytes=100 * GIB),
        build_memory=CgroupMemory(limit_bytes=memory, available_bytes=memory),
    )


def _set(store: FakeStore, how: str) -> None:
    """Make *store* a builder in the state that *how* names."""
    store.is_healthy = how != "unreachable"
    store.node_wait = "node n1 is cordoned" if how == "cordoned" else None
    store.build_limit = BuildLimit(str(store.store_id), 0 if how == "full" else 100, PressureSettings())
    if how == "silent":
        # As the monitor publishes it: a silent store has no figures.
        store.monitor = FakeMonitor(silent=True)
    else:
        disk, memory = (0 if how == "disk" else 100 * GIB), (0 if how == "memory" else 8 * GIB)
        store.monitor = FakeMonitor(_health(disk=disk, memory=memory))


@dataclass
class Farm:
    """A build, the builders that could take it, and one placer for each pass."""

    build: QueuedBuild
    queue: BuildQueue
    stores: dict[StoreId, FakeStore]
    machines: bool = False
    """Whether a pool may rent a machine for the build."""
    drains: bool = False
    """Whether a new process takes over, so this one rents nothing."""
    starts: dict[StoreId, StartFailure[FakeStore]] = field(default_factory=dict)
    successor: FakeStore | None = None
    local: FakeStore = field(default_factory=lambda: FakeStore(LOCAL_STORE_ID, systems=set()))
    placer: Placer[FakeStore] | None = field(default=None, init=False)

    @classmethod
    async def of(cls, *names: StoreId, machines: bool = False) -> Farm:
        queue = BuildQueue()
        stores = {name: FakeStore(name, last_resort=name in {PODS, BORROWED}, own_pods=name == PODS) for name in names}
        return cls(await queued(queue), queue, stores, machines)

    async def look(self, **states: str) -> list[StoreId]:
        """Run a pass with each named store in a state; answer where the build went."""
        for name, how in states.items():
            _set(self.stores[StoreId(name)], how)
        spawned = Spawned()
        self.placer = fake_placer(
            self.queue,
            BuildAllocator(self.stores, self.local, TelemetryStoreRanker(StoreRankingSettings())),
            spawned,
            stores=self.stores,
            local=self.local,
            start_failures=self.starts,
            handoff=self.successor,
        )
        self.placer.starts_no_machines = lambda: self.drains
        self.placer.launchable = lambda _build: self.machines
        before = time.monotonic()
        await self.placer.assign([self.build], {})
        wake = self.placer.next_wake
        assert wake is None or wake > before, "a wake in the past spins the scheduler"
        return spawned.stores

    def pass_time(self, seconds: float) -> None:
        """Move the clocks of the build back."""
        build = self.build
        if build.no_candidate_since is not None:
            build.no_candidate_since -= seconds
        if build.last_resort_from is not None:
            build.last_resort_from -= seconds

    @property
    def wake(self) -> float | None:
        assert self.placer is not None
        return self.placer.next_wake


@pytest.mark.parametrize("why", [Blocked.UNREACHABLE, Blocked.CORDONED, Blocked.SILENT, Blocked.DISK, Blocked.MEMORY])
async def test_a_blocked_builder_is_named_with_its_reason(why: Blocked) -> None:
    farm = await Farm.of(NODE)
    before = time.monotonic()

    assert await farm.look(node=why.value) == []

    assert farm.build.blocked_by == {NODE: why}
    since = farm.build.no_candidate_since
    assert since is not None
    assert before <= since <= time.monotonic()


@pytest.mark.parametrize("why", ["unreachable", "silent"])
async def test_the_client_reads_which_builder_does_not_answer(why: str) -> None:
    farm = await Farm.of(NODE)

    await farm.look(node=why)

    assert farm.build.told_wait == "waits for store 'node', which does not answer"


async def test_a_builder_that_goes_from_silent_to_unreachable_prints_one_line(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    farm = await Farm.of(NODE)
    told: list[LogMessage] = []

    async def note(message: LogMessage) -> None:
        told.append(message)

    monkeypatch.setattr(farm.build, "post_log_and_fanout", note)

    for how in ("silent", "unreachable", "silent"):
        await farm.look(node=how)

    assert len(told) == 1


async def test_a_build_that_waits_for_a_rented_machine_has_no_clock_and_no_line() -> None:
    """17 builds in a week waited over 600 s for a machine of a pool."""
    farm = await Farm.of(NODE, machines=True)

    assert await farm.look(node="silent") == []

    assert farm.build.no_candidate_since is None
    assert farm.build.told_wait is None


async def test_the_clock_runs_on_through_other_reasons_and_ends_with_a_full_builder() -> None:
    farm = await Farm.of(NODE)
    await farm.look(node="silent")
    since = farm.build.no_candidate_since
    for how in ("disk", "memory", "unreachable", "silent"):
        await farm.look(node=how)
        assert farm.build.no_candidate_since == since

    await farm.look(node="full")
    assert farm.build.no_candidate_since is None


async def test_one_full_builder_beside_a_silent_one_starts_no_clock() -> None:
    farm = await Farm.of(NODE, OTHER, PODS)

    assert await farm.look(node="full", other="silent") == []

    assert farm.build.blocked_by == {OTHER: Blocked.SILENT}
    assert farm.build.no_candidate_since is None
    assert farm.build.last_resort_from is None


async def test_a_borrowed_machine_that_may_not_help_stops_no_clock() -> None:
    farm = await Farm.of(NODE, BORROWED)

    assert await farm.look(node="disk", borrowed="well") == []

    assert farm.build.no_candidate_since is not None


@pytest.mark.parametrize("why", ["silent", "disk", "memory"])
async def test_a_build_pod_takes_the_build_after_the_wait(why: str) -> None:
    farm = await Farm.of(NODE, PODS)

    assert await farm.look(node=why) == []
    assert farm.wake == farm.build.last_resort_from
    farm.pass_time(ROOM_WAIT - 5)
    assert await farm.look() == []
    farm.pass_time(5)
    assert await farm.look() == [PODS]


@pytest.mark.parametrize("how", ["unreachable", "a small disk"])
async def test_a_full_last_resort_in_the_place_of_an_absent_builder_starts_no_clock(how: str) -> None:
    """The ranking gives it the build once it has room."""
    farm = await Farm.of(NODE, BORROWED)
    _set(farm.stores[NODE], how)
    if how == "a small disk":
        farm.stores[NODE].monitor = FakeMonitor(SystemHealth(disk=DiskSpace(free_bytes=GIB, total_bytes=GIB)))

    assert await farm.look(borrowed="full") == []

    assert farm.build.no_candidate_since is None


async def test_a_build_that_outgrew_its_pod_gets_the_larger_one_at_once() -> None:
    farm = await Farm.of(NODE, PODS)
    await farm.look(node="memory")
    farm.pass_time(ROOM_WAIT)
    assert await farm.look() == [PODS]
    farm.build.reset_for_disruption()

    assert await farm.look() == [PODS]


async def test_a_build_that_a_hand_off_gives_back_waits_anew() -> None:
    farm = await Farm.of(NODE, PODS)
    await farm.look(node="disk")
    farm.pass_time(ROOM_WAIT)
    farm.successor = FakeStore(OTHER)
    _set(farm.successor, "full")
    assert await farm.look() == []
    assert (farm.build.blocked_by, farm.build.no_candidate_since) == ({}, None)
    farm.successor = None

    assert await farm.look() == []


async def test_a_local_store_that_the_client_forbids_holds_a_pod_back_for_the_wait_alone() -> None:
    """With ``max-jobs 0`` the build waited for ever: the ranking counts the local store as one that can do it."""
    farm = await Farm.of(PODS)
    farm.build.options = options(0)
    farm.stores[LOCAL_STORE_ID] = farm.local
    farm.local.systems = None

    assert await farm.look(pods="well") == []
    assert farm.build.no_candidate_since is not None
    farm.pass_time(ROOM_WAIT)
    assert await farm.look() == [PODS]


async def test_a_local_build_that_the_client_forbids_waits_for_the_blocked_builder() -> None:
    farm = await Farm.of(NODE)
    farm.build.options = options(0)
    farm.build.request.derivation.env["preferLocalBuild"] = "1"
    assert farm.build.request.derivation.build_local
    farm.stores[LOCAL_STORE_ID] = farm.local
    farm.local.systems = None

    assert await farm.look(node="disk", local="well") == []


async def test_an_unhealthy_local_store_is_named() -> None:
    farm = await Farm.of(NODE)
    farm.stores[LOCAL_STORE_ID] = farm.local
    farm.local.systems = None

    assert await farm.look(node="silent", local="unreachable") == []

    assert farm.build.blocked_by == {NODE: Blocked.SILENT, LOCAL_STORE_ID: Blocked.UNREACHABLE}


async def test_a_disk_that_no_build_fits_leaves_the_build_to_a_last_resort() -> None:
    """The build failed at once, beside a pod that could take it."""
    farm = await Farm.of(NODE, PODS)
    _set(farm.stores[NODE], "well")
    farm.stores[NODE].monitor = FakeMonitor(SystemHealth(disk=DiskSpace(free_bytes=GIB, total_bytes=GIB)))

    assert await farm.look() == [PODS]


async def test_a_pass_is_due_when_the_wait_after_a_kill_ends() -> None:
    farm = await Farm.of(NODE)
    farm.build.was_killed_for_room(50 * GIB)
    _set(farm.stores[NODE], "well")
    health = SystemHealth(meminfo=MemInfo(mem_total=8 * MIB, mem_available=4 * MIB))
    farm.stores[NODE].monitor = FakeMonitor(health)

    assert await farm.look() == []

    assert farm.build.room_wanted_since is not None
    assert farm.wake == farm.build.room_wanted_since + ROOM_WAIT


@pytest.mark.parametrize("why", ["silent", "disk", "memory"])
async def test_a_borrowed_machine_never_takes_it(why: str) -> None:
    """Capability, never offload. nixidae/nixidae#1018."""
    farm = await Farm.of(NODE, BORROWED)
    await farm.look(node=why)
    farm.pass_time(10 * ROOM_WAIT)

    assert await farm.look() == []


async def test_a_queue_that_is_only_long_does_not_go_to_pods() -> None:
    """A node builder short of memory for one moment, and full since, sent its whole queue to pods."""
    farm = await Farm.of(NODE, PODS)
    await farm.look(node="memory")
    await farm.look(node="full")
    farm.pass_time(2 * ROOM_WAIT)

    assert await farm.look() == []
    assert farm.build.last_resort_from is None


async def test_a_builder_that_is_only_full_now_keeps_its_build_although_the_wait_had_ended() -> None:
    """The pass that finds the builder full reads no clock of an earlier pass."""
    farm = await Farm.of(NODE, PODS)
    await farm.look(node="memory")
    farm.pass_time(2 * ROOM_WAIT)

    assert await farm.look(node="full") == []


async def test_a_silent_builder_beside_one_short_of_disk_waits_as_one() -> None:
    farm = await Farm.of(NODE, OTHER, PODS)
    await farm.look(node="silent", other="disk")
    farm.pass_time(ROOM_WAIT - 5)
    assert await farm.look(node="disk", other="silent") == []
    farm.pass_time(5)

    assert await farm.look() == [PODS]


async def test_a_process_that_starts_no_machines_counts_on_no_pool() -> None:
    farm = await Farm.of(NODE, machines=True)
    farm.drains = True

    await farm.look(node="silent")

    assert farm.build.no_candidate_since is not None


async def test_a_store_that_starts_is_named() -> None:
    farm = await Farm.of()
    farm.starts = {OTHER: StartFailure(FakeStore(OTHER), "is starting", unreachable=True, starting=True)}

    assert await farm.look() == []

    assert farm.build.blocked_by == {OTHER: Blocked.STARTING}
    assert farm.build.no_candidate_since is not None


@pytest.mark.parametrize("how", ["it failed the build", "it leaves", "it takes no builds", "it has another system"])
async def test_a_builder_that_could_not_do_it_anyway_changes_no_clock(how: str) -> None:
    farm = await Farm.of(NODE, OTHER)
    other = farm.stores[OTHER]
    _set(other, "well")
    match how:
        case "it failed the build":
            farm.build.store_failures[OTHER] = 3
        case "it leaves":
            other.draining = True
        case "it takes no builds":
            other.no_schedule = True
        case _:
            other.systems = {"aarch64-linux"}

    assert await farm.look(node="disk") == []

    assert farm.build.blocked_by == {NODE: Blocked.DISK}
    assert farm.build.no_candidate_since is not None


async def test_a_check_waits_for_the_local_store_alone() -> None:
    """A check acts on this store, so another builder's room does not end its clock."""
    farm = await Farm.of(OTHER)
    farm.build.request.build_mode = BuildMode.CHECK
    farm.stores[LOCAL_STORE_ID] = farm.local
    farm.local.systems = None

    assert await farm.look(other="well", local="memory") == []

    assert farm.build.blocked_by == {LOCAL_STORE_ID: Blocked.MEMORY}
    assert farm.build.no_candidate_since is not None


async def test_a_check_builds_on_a_short_disk() -> None:
    """It has no other place, and Nix starts it too."""
    farm = await Farm.of(OTHER)
    farm.build.request.build_mode = BuildMode.CHECK
    farm.stores[LOCAL_STORE_ID] = farm.local
    farm.local.systems = None

    assert await farm.look(other="well", local="disk") == [LOCAL_STORE_ID]
    assert farm.build.no_candidate_since is None


@pytest.mark.parametrize("why", ["unreachable", "cordoned"])
async def test_an_absent_builder_leaves_the_build_to_a_last_resort_at_once(why: str) -> None:
    farm = await Farm.of(NODE, PODS)

    assert await farm.look(node=why) == [PODS]


async def test_an_absent_builder_beside_a_silent_one_does_not_shorten_the_wait() -> None:
    farm = await Farm.of(NODE, OTHER, PODS)

    assert await farm.look(node="unreachable", other="silent") == []
    farm.pass_time(ROOM_WAIT)
    assert await farm.look() == [PODS]
