"""A pool starts its machine when pynixd decides to build, not when the inputs are there: docs/design/rent-early.md."""

from __future__ import annotations

import contextlib
import dataclasses
import os
import time
from typing import TYPE_CHECKING

import pytest

from nix_daemon_protocol.ids import LOCAL_STORE_ID, RequestId, StoreId
from pynixd.ahead import Early
from pynixd.config import PynixdSettings
from pynixd.context import PynixdContext
from pynixd.provisioning.decide import Pool
from pynixd.provisioning.demand import early_wants
from pynixd.provisioning.provider import MachineState
from pynixd.reach import Reach
from pynixd.scheduler import Scheduler
from pynixd.serde import BasicDerivation, BuildDerivationRequest, BuildMode, StorePath
from pynixd_store.create_store import open_local_store
from pynixd_store.local_store_db import LocalStoreDB
from pynixd_store.store_layout import StoreLayout
from tests.functional.mock_store import MockStore
from tests.unit.test_local_build_slots import _options
from tests.unit.test_provisioner import _join, _Provider, _World

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Callable
    from pathlib import Path

    from pynixd.build_queue import QueuedBuild

ARM = frozenset({"aarch64-linux"})
ENGINE = "/nix/store/00000000000000000000000000000000-engine.drv"
ONLY_ARM = Reach(frozenset(), ("arm",), not_here=True, share=True)
AHEAD = 300.0


def _early(name: str, pools: tuple[str, ...] = ("arm",), *, alone: bool = False, since: float = 0.0) -> Early:
    return Early(name, "aarch64-linux", frozenset(), pools, alone, since=since)


def _pool(name: str = "arm", ahead: float = AHEAD) -> Pool:
    return Pool(name, ARM, launch_ahead_seconds=ahead)


def test_the_oldest_build_ahead_counts_for_its_pool() -> None:
    """The builds of one request often need each other: side by side they would rent machines that wait in turn."""
    found = early_wants([_pool()], [_early("a", alone=True), _early("b")], frozenset(), 10.0)
    assert [(want.pools, want.alone, want.waited) for want in found] == [(("arm",), True, 0.0)]


def test_a_build_in_the_queue_does_not_count_twice() -> None:
    [found] = early_wants([_pool()], [_early("a", alone=True), _early("b")], {"a"}, 10.0)
    assert not found.alone, "b counts"


def test_a_build_ahead_counts_for_as_long_as_the_pool_says() -> None:
    pools, build = [_pool("arm", 300), _pool("other", 100)], _early("a", ("other", "arm"))
    assert [early_wants(pools, [build], frozenset(), at)[0].pools for at in (99, 100)] == [("other", "arm"), ("arm",)]
    assert early_wants(pools, [build], frozenset(), 300) == []


def test_a_pool_that_starts_none_early_has_no_build_ahead() -> None:
    assert early_wants([_pool(ahead=0)], [_early("a")], frozenset(), 0.0) == []


@contextlib.asynccontextmanager
async def _pool_world(tmp_path: Path, ahead: float = AHEAD, slots: int = 1) -> AsyncIterator[_World]:
    layout = StoreLayout.chroot(tmp_path)
    os.close(open_local_store(layout, {}, "2.35.0"))
    db = await LocalStoreDB.open(layout)
    local = MockStore("local", feature_matrix={"x86_64-linux": set()})
    ctx = PynixdContext(settings=PynixdSettings(), _stores={LOCAL_STORE_ID: local})
    ctx.scheduler = scheduler = Scheduler(ctx)
    async with db:
        world = _World(db, scheduler, _Provider(), launch_ahead_seconds=ahead, slots=slots)
        world.provisioner.attach()
        yield world


@pytest.fixture
async def world(tmp_path: Path) -> AsyncIterator[_World]:
    async with _pool_world(tmp_path) as world:
        yield world


async def _announce(
    world: _World, route: Reach = ONLY_ARM, mode: BuildMode = BuildMode.NORMAL, heard: list[str] | None = None
) -> Callable[[], None] | None:
    async def tell(line: str) -> None:
        if heard is not None:
            heard.append(line)

    derivation = BasicDerivation(platform="aarch64-linux", builder="")
    return await world.scheduler.expect(ENGINE, derivation, mode, [], route, tell=tell)


async def _enqueue(world: _World) -> QueuedBuild:
    request = BuildDerivationRequest(
        drv_path=StorePath(path=ENGINE),
        derivation=BasicDerivation(platform="aarch64-linux", builder=""),
        build_mode=BuildMode.NORMAL,
    )
    build_id, _ = await world.scheduler.queue.enqueue(
        request, from_goal_path=True, goal_request_id=RequestId(7), options=_options(4), reach=ONLY_ARM
    )
    return world.scheduler.queue.by_id[build_id]


def _live(world: _World) -> int:
    return sum(one.state is not MachineState.ENDED for one in world.provider.machines_.values())


async def test_the_machine_starts_before_the_build_is_in_the_queue_and_is_the_only_one(world: _World) -> None:
    heard: list[str] = []
    release = await _announce(world, heard=heard)
    assert release is not None
    assert heard == ["pynixd: asks pool 'arm' for a machine for 'engine' now, while its inputs come\n"]
    await world.provisioner.step()
    assert world.provider.launches == 1
    await _enqueue(world)
    await world.provisioner.step()
    release()
    await world.provisioner.step()
    await world.scheduler.schedule()
    await world.provisioner.step()
    assert world.provider.launches == 1


async def test_a_machine_that_is_up_is_not_announced(world: _World) -> None:
    await _announce(world)
    await world.provisioner.step()
    await _join(world)
    heard: list[str] = []
    await _announce(world, heard=heard)
    assert heard == []


async def test_a_machine_past_its_idle_time_waits_for_the_build_ahead_and_no_longer(world: _World) -> None:
    release = await _announce(world)
    assert release is not None
    await world.provisioner.step()
    await _join(world)
    await world.provisioner.step()
    world.now += 200.0
    until = await world.provisioner.step()
    assert _live(world) == 1, "its pool ends an idle one after 60 s"
    assert until > 1.0, "an idle time that is past must not wake the next step at once"
    world.scheduler.ahead.early[0].since -= AHEAD
    await world.provisioner.step()
    assert _live(world) == 0
    await world.provisioner.step()
    assert world.provider.launches == 1, "the build had its time"
    release()
    await _enqueue(world)
    await world.provisioner.step()
    assert world.provider.launches == 2, "its inputs are there"


async def test_a_machine_stays_between_the_queue_and_the_next_pass(world: _World) -> None:
    """The goal let go, and no pass has said yet that the build has no store."""
    release = await _announce(world)
    assert release is not None
    await world.provisioner.step()
    await _join(world)
    await world.provisioner.step()
    world.now += 200.0
    await _enqueue(world)
    release()
    assert not world.scheduler.no_candidate
    await world.provisioner.step()
    assert _live(world) == 1


async def test_a_build_ahead_that_ends_leaves_nothing(world: _World) -> None:
    release = await _announce(world)
    assert release is not None
    release()
    assert world.scheduler.ahead.early == []
    await world.provisioner.step()
    assert world.provider.launches == 0


@pytest.mark.parametrize(
    ("route", "mode"),
    [
        (Reach(None, ("arm",)), BuildMode.NORMAL),
        (Reach(frozenset(), ("arm",)), BuildMode.NORMAL),
        (Reach(frozenset({StoreId("other")}), ("arm",), not_here=True), BuildMode.NORMAL),
        (Reach(frozenset({StoreId("other")}), not_here=True), BuildMode.NORMAL),
        (ONLY_ARM, BuildMode.CHECK),
    ],
)
async def test_a_build_that_may_run_elsewhere_rents_nothing_early(world: _World, route: Reach, mode: BuildMode) -> None:
    assert await _announce(world, route, mode) is None
    await world.provisioner.step()
    assert world.provider.launches == 0


async def test_a_pool_without_the_setting_is_as_before(tmp_path: Path) -> None:
    async with _pool_world(tmp_path, ahead=0.0) as world:
        assert await _announce(world) is None


async def test_a_build_ahead_takes_the_free_slot_of_a_machine_at_work(tmp_path: Path) -> None:
    async with _pool_world(tmp_path, slots=2) as world:
        await _announce(world)
        await world.provisioner.step()
        await _join(world)
        await _announce(world, dataclasses.replace(ONLY_ARM, share=None))
        await world.provisioner.step()
        assert world.provider.launches == 1


async def test_the_guard_of_the_machine_waits_as_long(world: _World) -> None:
    await _announce(world)
    await world.provisioner.step()
    [booting] = world.provider.machines_.values()
    joined = await world.provisioner.join(world.ticket(booting.provider_id).token)
    assert joined is not None
    assert joined.lease is not None
    assert joined.lease.idle_seconds == AHEAD


async def test_the_provisioner_wakes_for_a_build_ahead(world: _World) -> None:
    woken: list[float] = []
    world.scheduler.ahead.on_early = lambda: woken.append(time.monotonic())
    await _announce(world)
    assert len(woken) == 1
