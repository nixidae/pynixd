"""The only machine that can take a build gets it, however busy: its build limit is what holds builds back.

nixidae/nixidae#2023. The guest test `busy-machine` shows the same with real load.
"""

from __future__ import annotations

import time
from dataclasses import dataclass

import pytest

from nix_daemon_protocol.ids import LOCAL_STORE_ID, BuildId, StoreId
from pynixd.allocator import BuildAllocator, TelemetryStoreRanker
from pynixd.build_queue import BuildQueue
from pynixd.config import PressureSettings, StoreRankingSettings
from pynixd.placement import Placer
from pynixd.pressure import BuildLimit
from pynixd.provisioning.demand import wants
from pynixd.psi import PsiMetric, PsiSnapshot, SystemHealth
from pynixd.serde import BasicDerivation, BuildDerivationRequest, BuildMode, StorePath
from tests._conftest.placement import FakeMonitor, FakeStore, Spawned, cpu, fake_placer

CORES = 8
AS_SHIPPED = StoreRankingSettings()
WITH_A_MINIMUM = StoreRankingSettings(min_schedule_score=0.0)


def _machine(*, utilization: float, cpu_psi: float) -> FakeStore:
    """A local store of :data:`CORES` cores whose build limit has read one sample of the same figures."""
    store = FakeStore(LOCAL_STORE_ID)
    store.cpu_util = cpu(utilization)
    health = SystemHealth(psi=PsiSnapshot(cpu=PsiMetric(some_avg10=cpu_psi)), cores=float(CORES))
    store.monitor = FakeMonitor(health)
    store.build_limit = BuildLimit(str(LOCAL_STORE_ID), 48, PressureSettings())
    store.build_limit.observe(health, 0, time.monotonic())
    return store


@dataclass
class Pass:
    """One scheduling pass over a queue of new builds."""

    queue: BuildQueue
    placer: Placer[FakeStore]
    spawned: list[StoreId]
    waiting: set[BuildId]


async def _pass(store: FakeStore, builds: int, settings: StoreRankingSettings) -> Pass:
    queue = BuildQueue()
    for number in range(builds):
        await queue.enqueue(
            BuildDerivationRequest(
                drv_path=StorePath(path=f"/nix/store/{number:032d}-small.drv"),
                derivation=BasicDerivation(platform="x86_64-linux", builder="/bin/sh"),
                build_mode=BuildMode.NORMAL,
            )
        )
    stores = {LOCAL_STORE_ID: store}
    spawned = Spawned()
    placer = fake_placer(
        queue,
        BuildAllocator(stores, store, TelemetryStoreRanker(settings)),
        spawned,
        local=store,
        stores=stores,
        settings=settings,
    )
    waiting = await placer.assign(list(queue.queue), {})
    return Pass(queue, placer, spawned.stores, {build.build_id for build in waiting})


@pytest.mark.anyio
async def test_a_machine_with_every_core_busy_takes_a_build() -> None:
    done = await _pass(_machine(utilization=100.0, cpu_psi=70.0), 1, AS_SHIPPED)

    assert done.spawned == [LOCAL_STORE_ID]


@pytest.mark.anyio
async def test_an_idle_machine_takes_a_build_for_each_core_at_once() -> None:
    """The rest wait for room under the build limit, which a provisioner counts as demand after its `pressure_wait`."""
    done = await _pass(_machine(utilization=2.0, cpu_psi=0.0), CORES + 2, AS_SHIPPED)

    assert len(done.spawned) == CORES
    assert len(done.waiting) == 2
    assert done.placer.held_by_pressure == done.waiting
    assert done.placer.no_candidate == set()
    demand = wants(done.queue.queue, done.placer.held_by_pressure, time.monotonic())
    assert [want.held_for is not None for want in demand] == [True, True]


@pytest.mark.anyio
@pytest.mark.parametrize(("utilization", "cpu_psi", "builds"), [(100.0, 70.0, 1), (2.0, 0.0, CORES)])
async def test_a_minimum_score_still_holds_builds_back(utilization: float, cpu_psi: float, builds: int) -> None:
    """Who sets one gets it: the machine drops out, with room under its build limit."""
    done = await _pass(_machine(utilization=utilization, cpu_psi=cpu_psi), builds, WITH_A_MINIMUM)

    assert len(done.spawned) < builds
    assert done.placer.no_candidate == done.waiting != set()
    assert done.placer.held_by_pressure == set()
