"""A build that the OOM killer ended beside other builds goes again when there is room, and counts no failure.

Builds under a memory floor share one limit, so a kill says that all of them together were too large. On a 7 GiB node
beside a pod that grew and shrank, 16 of 24 builds of 1 GiB failed when each kill counted (nixidae/nixidae#1544).
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import anyio

from nix_daemon_protocol.build_resources import BuildResources
from nix_daemon_protocol.ids import StoreId
from pynixd.build_queue import BuildQueue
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


async def _killed_once(queue: BuildQueue, *, had_company: bool) -> QueuedBuild:
    """A build that held 1 GiB on the node when the OOM killer ended it."""
    store = _node(GIB)

    async def answer(request: WireRequest) -> BuildDerivationResponse:
        del request
        used = BuildResources(measured=1, source="cgroup", cores=1, peak_memory_bytes=GIB, oom_kills=1)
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
    assert build.needs_room_bytes == 2 * GIB


async def test_a_kill_alone_fails_the_build_when_no_other_store_is_there() -> None:
    build = await _killed_once(BuildQueue(), had_company=False)

    assert build.is_done
    assert build.needs_room_bytes is None


async def test_the_build_waits_beside_others_until_there_is_twice_what_it_held() -> None:
    queue = BuildQueue()
    build = await _killed_once(queue, had_company=True)

    assert await _placed(queue, build, free=GIB, running=1) == []
    assert await _placed(queue, build, free=3 * GIB, running=1) == [NODE]


async def test_the_build_goes_alone_whatever_the_room() -> None:
    """Alone, a second kill is the build's own failure: it never waits for a node that cannot come."""
    queue = BuildQueue()
    build = await _killed_once(queue, had_company=True)

    assert await _placed(queue, build, free=GIB // 2, running=0) == [NODE]
    assert not build.had_company


async def test_both_builds_of_a_store_have_company() -> None:
    queue = BuildQueue()
    first, second = await queued(queue, "a"), await queued(queue, "b")
    first.worker, first.assigned_store_id = anyio.CancelScope(), NODE

    assert await _placed(queue, second, free=4 * GIB, running=1) == [NODE]
    assert first.had_company
    assert second.had_company
