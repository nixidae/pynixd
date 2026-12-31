"""A build that the OOM killer ended beside other builds goes again when there is room, and counts no failure.

Builds under a memory floor share one limit, so a kill says that all of them together were too large. On a 7 GiB node
beside a pod that grew and shrank, 16 of 24 builds of 1 GiB failed when each kill counted (nixidae/nixidae#1544).
"""

from __future__ import annotations

import time
from typing import TYPE_CHECKING

import anyio
import pytest

from nix_daemon_protocol.build_resources import BuildResources
from nix_daemon_protocol.ids import StoreId
from pynixd.blocked import ROOM_WAIT
from pynixd.build_queue import BuildQueue
from pynixd.placement import takes_after_kill
from pynixd.psi import CgroupMemory, MemInfo, SystemHealth
from pynixd.serde import BuildDerivationResponse, BuildResult, BuildResultStatus
from pynixd.tracing import BuildTrace
from tests._conftest.execution import FakeSandbox, fake_executor, queued
from tests._conftest.placement import FakeMonitor, FakeStore, FixedRanking, Spawned, fake_placer

if TYPE_CHECKING:
    from nix_daemon_protocol.wire_ops import WireRequest
    from pynixd.build_queue import QueuedBuild
    from pynixd_store.build_stats import BuildObservation

GIB = 2**30
NODE = StoreId("node")
PODS = StoreId("pods")
KILLED = "builder for '/nix/store/x-llvm.drv' failed due to signal 9 (Killed)"


def _node(free: int) -> FakeStore:
    """A machine that had 6 GiB for its builds at its best."""
    meminfo = MemInfo(mem_total=8 * GIB // 1024, mem_available=free // 1024)
    return FakeStore(NODE, monitor=FakeMonitor(SystemHealth(meminfo=meminfo), most_room_bytes=6 * GIB))


class _Costs(BuildTrace):
    def __init__(self) -> None:
        self.seen: list[tuple[str, int | None, int | None]] = []

    def observed(self, observation: BuildObservation, observation_id: int | None) -> None:
        del observation_id
        self.seen.append((observation.store_id, observation.peak_memory_bytes, observation.oom_kills))


async def test_a_killed_attempt_says_what_it_cost() -> None:
    """It writes no row in the build history, and its span is all that says so."""
    queue = BuildQueue()
    build = await queued(queue)
    build.trace = costs = _Costs()
    await _killed(queue, had_company=True, build=build)
    assert costs.seen == [(str(NODE), GIB, 1)]


async def _killed(
    queue: BuildQueue, *, had_company: bool, held: int = GIB, pods: bool = False, build: QueuedBuild | None = None
) -> QueuedBuild:
    """A build that held *held* on the node when the OOM killer ended it; with *pods*, a pod could take it too."""
    store = _node(GIB)

    async def answer(request: WireRequest) -> BuildDerivationResponse:
        del request
        used = BuildResources(measured=1, source="cgroup", cores=1, peak_memory_bytes=held, oom_kills=1)
        return BuildDerivationResponse(
            result=BuildResult(status=int(BuildResultStatus.TRANSIENT_FAILURE), error_msg=KILLED, resources=used)
        )

    store.conn.answer = answer
    build = build or await queued(queue)
    build.had_company = had_company
    stores = {NODE: store} | ({PODS: FakeStore(PODS, own_pods=True)} if pods else {})
    await fake_executor(queue, stores, here=FakeSandbox()).run(build, store)
    return build


async def _placed(queue: BuildQueue, build: QueuedBuild, store: FakeStore, running: int = 0) -> bool:
    spawned = Spawned()
    placer = fake_placer(queue, FixedRanking.of(store), spawned, stores={store.store_id: store}, local_builder=False)
    await placer.assign([build], {store.store_id: running})
    return spawned.stores == [store.store_id]


@pytest.mark.parametrize(("had_company", "failures"), [(True, {}), (False, {})])
async def test_a_squeezed_build_waits_for_twice_what_it_held(had_company: bool, failures: dict[StoreId, int]) -> None:
    queue = BuildQueue()
    build = await _killed(queue, had_company=had_company, pods=True)

    assert not build.is_done
    assert build.store_failures == failures
    for running in (0, 1):
        assert not await _placed(queue, build, _node(GIB), running)
    assert await _placed(queue, build, _node(3 * GIB), running=1)


async def test_a_squeezed_build_does_not_go_around_the_wait_in_a_pod() -> None:
    """The scheduler counts requests: a pod takes the memory that the node's other pods use."""
    queue = BuildQueue()
    build = await _killed(queue, had_company=False, pods=True)

    assert not await _placed(queue, build, FakeStore(PODS, own_pods=True))


async def test_a_build_that_outgrew_the_machine_goes_to_a_pod_at_once() -> None:
    queue = BuildQueue()
    build = await _killed(queue, had_company=False, held=4 * GIB, pods=True)

    assert not build.is_done
    assert await _placed(queue, build, FakeStore(PODS, own_pods=True))


async def test_a_build_that_outgrew_the_only_machine_fails_at_once() -> None:
    build = await _killed(BuildQueue(), had_company=False, held=4 * GIB)

    assert build.is_done


async def test_a_large_build_killed_beside_others_runs_alone_next() -> None:
    queue = BuildQueue()
    build = await _killed(queue, had_company=True, held=4 * GIB)

    assert not build.is_done
    assert not await _placed(queue, build, _node(5 * GIB), running=1)
    assert await _placed(queue, build, _node(5 * GIB), running=0)


async def test_each_kill_beside_others_asks_for_more_room_beside_others_only() -> None:
    queue = BuildQueue()
    build = await _killed(queue, had_company=True)
    await _killed(queue, had_company=True, build=build)

    assert not await _placed(queue, build, _node(3 * GIB), running=1)
    assert await _placed(queue, build, _node(3 * GIB), running=0)


@pytest.mark.parametrize(("had_company", "kills"), [(False, 11), (True, 11)])
async def test_a_build_that_is_always_killed_ends(had_company: bool, kills: int) -> None:
    queue = BuildQueue()
    build = await _killed(queue, had_company=had_company)
    count = 1
    while not build.is_done and count < 20:
        await _killed(queue, had_company=had_company, build=build)
        count += 1

    assert count == kills


async def test_after_the_wait_any_store_may_take_the_build() -> None:
    build = await _killed(BuildQueue(), had_company=True)
    assert build.room_wanted_since is not None
    # (since + ROOM_WAIT) - since is less than ROOM_WAIT here, as for one clock value in seven of a host just booted.
    since = build.room_wanted_since = 992.031381458

    for store in (_node(GIB), FakeStore(PODS, own_pods=True)):
        assert not takes_after_kill(store, build, 1, 0, now=since + ROOM_WAIT - 1)
        assert takes_after_kill(store, build, 1, 0, now=since + ROOM_WAIT)


@pytest.mark.parametrize(("limit", "starts"), [(100 * 2**20, False), (GIB, True), (None, True)])
async def test_no_build_starts_where_other_pods_left_builds_nothing(limit: int | None, starts: bool) -> None:
    queue = BuildQueue()
    build = await queued(queue)
    memory = CgroupMemory(limit_bytes=limit, available_bytes=limit)
    store = FakeStore(NODE, monitor=FakeMonitor(SystemHealth(build_memory=memory)))

    assert await _placed(queue, build, store) == starts


async def test_a_build_that_finds_no_memory_anywhere_gets_the_last_resort_after_the_wait() -> None:
    """The second node of a cluster was full of other pods, so the build waited for ever and got no build pod."""
    queue = BuildQueue()
    build = await queued(queue)
    memory = CgroupMemory(limit_bytes=0, available_bytes=0)
    full = FakeStore(NODE, monitor=FakeMonitor(SystemHealth(build_memory=memory)))

    before = time.monotonic()
    assert not await _placed(queue, build, full)
    first = build.last_resort_from
    assert first is not None
    assert first >= before + ROOM_WAIT
    assert not await _placed(queue, build, full)
    assert build.last_resort_from == first
    assert await _placed(queue, build, _node(4 * GIB))
    assert build.last_resort_from is None


async def test_both_builds_of_a_store_have_company() -> None:
    queue = BuildQueue()
    first, second = await queued(queue, "a"), await queued(queue, "b")
    first.worker, first.assigned_store_id = anyio.CancelScope(), NODE

    assert await _placed(queue, second, _node(4 * GIB), running=1)
    assert first.had_company
    assert second.had_company


async def test_builds_in_pods_of_their_own_have_no_company() -> None:
    queue = BuildQueue()
    first, second = await queued(queue, "a"), await queued(queue, "b")
    first.worker, first.assigned_store_id = anyio.CancelScope(), PODS

    assert await _placed(queue, second, FakeStore(PODS, own_pods=True), running=1)
    assert not second.had_company
