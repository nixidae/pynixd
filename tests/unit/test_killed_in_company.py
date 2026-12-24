"""A build that the OOM killer ended beside other builds goes again when there is room, and counts no failure.

Builds under a memory floor share one limit, so a kill says that all of them together were too large. On a 7 GiB node
beside a pod that grew and shrank, 16 of 24 builds of 1 GiB failed when each kill counted (nixidae/nixidae#1544).
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import anyio
import pytest

from nix_daemon_protocol.build_resources import BuildResources
from nix_daemon_protocol.ids import StoreId
from pynixd.build_queue import BuildQueue
from pynixd.placement import ROOM_WAIT, takes_after_kill
from pynixd.psi import MemInfo, SystemHealth
from pynixd.serde import BuildDerivationResponse, BuildResult, BuildResultStatus
from tests._conftest.execution import FakeSandbox, fake_executor, queued
from tests._conftest.placement import FakeMonitor, FakeStore, FixedRanking, Spawned, fake_placer

if TYPE_CHECKING:
    from nix_daemon_protocol.wire_ops import WireRequest
    from pynixd.build_queue import QueuedBuild

GIB = 2**30
NODE = StoreId("node")
KILLED = "builder for '/nix/store/x-llvm.drv' failed due to signal 9 (Killed)"


def _node(free: int) -> FakeStore:
    meminfo = MemInfo(mem_total=8 * GIB // 1024, mem_available=free // 1024)
    return FakeStore(NODE, monitor=FakeMonitor(SystemHealth(meminfo=meminfo)))


async def _killed_once(queue: BuildQueue, *, had_company: bool, held: int = GIB) -> QueuedBuild:
    """A build that held *held* on the node when the OOM killer ended it."""
    store = _node(GIB)

    async def answer(request: WireRequest) -> BuildDerivationResponse:
        del request
        used = BuildResources(measured=1, source="cgroup", cores=1, peak_memory_bytes=held, oom_kills=1)
        return BuildDerivationResponse(
            result=BuildResult(status=int(BuildResultStatus.TRANSIENT_FAILURE), error_msg=KILLED, resources=used)
        )

    store.conn.answer = answer
    build = await queued(queue)
    build.had_company = had_company
    await fake_executor(queue, {NODE: store}, here=FakeSandbox()).run(build, store)
    return build


async def _placed(queue: BuildQueue, build: QueuedBuild, free: int, running: int) -> list[StoreId]:
    store, spawned = _node(free), Spawned()
    placer = fake_placer(queue, FixedRanking.of(store), spawned, stores={NODE: store}, local_builder=False)
    await placer.assign([build], {NODE: running})
    return spawned.stores


async def test_a_kill_beside_other_builds_counts_no_failure() -> None:
    build = await _killed_once(BuildQueue(), had_company=True)

    assert not build.is_done
    assert build.store_failures == {}


async def test_a_kill_alone_counts_a_failure_and_the_build_waits_for_room() -> None:
    """Another pod on the node grew: the build held 1 GiB of 8, so the node can hold it later."""
    build = await _killed_once(BuildQueue(), had_company=False)

    assert not build.is_done
    assert build.store_failures == {NODE: 1}


async def test_a_build_that_held_most_of_the_machine_fails() -> None:
    build = await _killed_once(BuildQueue(), had_company=False, held=5 * GIB)

    assert build.is_done


@pytest.mark.parametrize("running", [0, 1])
async def test_the_build_waits_until_there_is_twice_what_it_held(running: int) -> None:
    queue = BuildQueue()
    build = await _killed_once(queue, had_company=True)

    assert await _placed(queue, build, free=GIB, running=running) == []
    assert await _placed(queue, build, free=3 * GIB, running=running) == [NODE]


async def test_each_kill_beside_others_asks_for_more_room_beside_others_only() -> None:
    queue = BuildQueue()
    build = await _killed_once(queue, had_company=True)
    build.reset_for_room()

    assert await _placed(queue, build, free=3 * GIB, running=1) == []
    assert await _placed(queue, build, free=3 * GIB, running=0) == [NODE]


async def test_after_the_wait_the_build_goes_alone_whatever_the_room() -> None:
    """No build waits for ever for memory that never comes back."""
    build = await _killed_once(BuildQueue(), had_company=True)
    since = build.room_wanted_since
    assert since is not None

    assert not takes_after_kill(_node(GIB), build, 0, 0, now=since + ROOM_WAIT - 1)
    assert takes_after_kill(_node(GIB), build, 0, 0, now=since + ROOM_WAIT)
    assert not takes_after_kill(_node(GIB), build, 1, 0, now=since + ROOM_WAIT)


async def test_both_builds_of_a_store_have_company() -> None:
    queue = BuildQueue()
    first, second = await queued(queue, "a"), await queued(queue, "b")
    first.worker, first.assigned_store_id = anyio.CancelScope(), NODE

    assert await _placed(queue, second, free=4 * GIB, running=1) == [NODE]
    assert first.had_company
    assert second.had_company


async def test_builds_in_pods_of_their_own_have_no_company() -> None:
    """No memory figure: each pod has its own limit, and a kill there is the build's."""
    queue = BuildQueue()
    first, second = await queued(queue, "a"), await queued(queue, "b")
    first.worker, first.assigned_store_id = anyio.CancelScope(), NODE
    store, spawned = FakeStore(NODE), Spawned()
    placer = fake_placer(queue, FixedRanking.of(store), spawned, stores={NODE: store}, local_builder=False)

    await placer.assign([second], {NODE: 1})

    assert spawned.stores == [NODE]
    assert not second.had_company
