"""The provisioner launches builders for waiting builds and ends the ones it holds idle. nixidae/nixidae#1198."""

from __future__ import annotations

import contextlib
import dataclasses
import itertools
import json
import os
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, cast

import anyio
import pytest
from structlog.testing import capture_logs

from nix_daemon_protocol.ids import LOCAL_STORE_ID, RequestId, StoreId
from pynixd.ahead import Ahead, AheadKind, Tally
from pynixd.build_job import Job
from pynixd.coming_builders import ComingBuilders
from pynixd.config import (
    BuiltinPluginSpec,
    GhaSettings,
    GhaTemplateSettings,
    ImpureCacheBucketSpec,
    ImpureCachePluginSpec,
    ProvisioningPoolSettings,
    ProvisioningSettings,
    PynixdSettings,
)
from pynixd.context import PynixdContext
from pynixd.pressure import BuildLimit
from pynixd.provisioning.decide import Backlog, EndReason, pool_of
from pynixd.provisioning.demand import backlogs
from pynixd.provisioning.provider import (
    INSTANCE_TAG,
    OWNER_TAG,
    Machine,
    MachineState,
    NoCapacity,
    ProviderError,
    StillHeld,
)
from pynixd.provisioning.provisioner import Provisioner, store_id_of, token_sha256
from pynixd.provisioning.ticket import JoinTicket, Lease
from pynixd.psi import HousekeepingState, SystemHealth
from pynixd.scheduler import Scheduler
from pynixd.serde import BasicDerivation, BuildDerivationRequest, BuildMode, BuildResultStatus, StorePath
from pynixd.system_features import with_terms
from pynixd.terms import TERM_FEATURES, Terms
from pynixd_store.build_stats import StoreEstimate
from pynixd_store.create_store import open_local_store
from pynixd_store.database import DatabaseError
from pynixd_store.instance_state import InstanceState
from pynixd_store.local_store_db import LocalStoreDB
from pynixd_store.store_layout import StoreLayout
from tests._conftest.execution import answering
from tests._conftest.placement import FakeConn
from tests.functional.mock_store import MockStore
from tests.unit.test_local_build_slots import _options

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Mapping, Sequence
    from pathlib import Path

    from nix_daemon_protocol.ids import BuildId
    from pynixd.build_queue import QueuedBuild


class _Provider:
    name = "vivarium"

    def __init__(self) -> None:
        self.machines_: dict[str, Machine] = {}
        self.user_data: dict[str, str] = {}
        self.capacity = 10
        self.refusal: ProviderError = NoCapacity("full")
        self.launches = 0
        self.terminated: list[str] = []
        self.converged: list[list[str]] = []
        """The provider ids of each :meth:`converge` call."""
        self.converge_answer: float | None = None

    async def launch(self, template: str, tags: Mapping[str, str], user_data: str) -> Machine:
        self.launches += 1
        live = [m for m in self.machines_.values() if m.state is not MachineState.ENDED]
        if len(live) >= self.capacity:
            raise self.refusal
        provider_id = f"{template}-{len(self.machines_) + 1}"
        self.machines_[provider_id] = Machine(provider_id, MachineState.PENDING, dict(tags))
        self.user_data[provider_id] = user_data
        return self.machines_[provider_id]

    async def terminate(self, provider_id: str) -> None:
        self.terminated.append(provider_id)
        machine = self.machines_[provider_id]
        self.machines_[provider_id] = Machine(provider_id, MachineState.ENDED, machine.tags)

    async def machines(self, tags: Mapping[str, str]) -> list[Machine]:
        return [m for m in self.machines_.values() if all(m.tags.get(k) == v for k, v in tags.items())]

    async def converge(self, machines: Sequence[Machine]) -> float | None:
        self.converged.append([m.provider_id for m in machines])
        return self.converge_answer

    async def close(self) -> None:
        pass


class _World:
    def __init__(
        self,
        db: LocalStoreDB,
        scheduler: Scheduler,
        provider: _Provider,
        mandatory_features: list[str] | None = None,
        claim_weight: float | None = None,
        features: list[str] | None = None,
        derivation_plugins: list[BuiltinPluginSpec] | None = None,
        fetch_fixed_inputs_from: int | None = None,
        deferred_optimise: bool = False,
        enforce_sandbox: bool = False,
        single_use: bool = False,
        allow_no_chroot: bool = False,
        slots: int = 1,
        max_instances: int = 2,
        launch_ahead_seconds: float = 0.0,
    ) -> None:
        self.db = db
        self.records = InstanceState(db)
        self.scheduler = scheduler
        self.provider = provider
        self.now = 1000.0
        self.removed: list[StoreId] = []
        self.waits: list[float] = []
        """How long each removal waits for the builds there."""
        settings = ProvisioningSettings(
            owner="controller",
            acceptor_host="10.0.0.1",
            acceptor_port=2235,
            heartbeat=30.0,
            pools=[
                ProvisioningPoolSettings(
                    name="arm",
                    template="worker",
                    systems=["aarch64-linux"],
                    features=features or mandatory_features or [],
                    derivation_plugins=derivation_plugins or [],
                    mandatory_features=mandatory_features or [],
                    fetch_fixed_inputs_from=fetch_fixed_inputs_from,
                    deferred_optimise=deferred_optimise,
                    pressure_wait=60.0,
                    slots=slots,
                    max_instances=max_instances,
                    launch_ahead_seconds=launch_ahead_seconds,
                    idle_seconds=60.0,
                    launch_timeout=120.0,
                    claim_weight=claim_weight,
                    boot_seconds=30.0,
                    single_use=single_use,
                    allow_no_chroot=allow_no_chroot,
                )
            ],
        )
        self.provisioner = Provisioner(
            settings,
            [provider],
            self.records.provisioned,
            scheduler,
            self._remove,
            controller_key="ssh-ed25519 AAAA controller",
            clock=lambda: self.now,
            enforce_sandbox=enforce_sandbox,
        )

    async def _remove(self, store_id: StoreId, drain_timeout: float) -> None:
        self.removed.append(store_id)
        self.waits.append(drain_timeout)

    async def wait_for(self, name: str, features: str = "", request_id: int = 7) -> None:
        request = BuildDerivationRequest(
            drv_path=StorePath(path=f"/nix/store/0000000000000000000000000000000{name}-{name}.drv"),
            derivation=BasicDerivation(
                platform="aarch64-linux", builder="", env={"requiredSystemFeatures": features} if features else {}
            ),
            build_mode=BuildMode.NORMAL,
        )
        await self.scheduler.queue.enqueue(
            request, from_goal_path=True, goal_request_id=RequestId(request_id), options=_options(4)
        )
        await self.scheduler.schedule()

    async def want(
        self, name: str, seconds: float, env: Mapping[str, str] | None = None, request_id: int = 7
    ) -> QueuedBuild:
        """Queue an aarch64 build whose history says it runs *seconds*, and run a pass."""
        request = BuildDerivationRequest(
            drv_path=StorePath(path=f"/nix/store/0000000000000000000000000000000{name}-{name}.drv"),
            derivation=BasicDerivation(platform="aarch64-linux", builder="", env=dict(env or {})),
            build_mode=BuildMode.NORMAL,
        )
        build_id, _ = await self.scheduler.queue.enqueue(
            request, from_goal_path=True, goal_request_id=RequestId(request_id), options=_options(4)
        )
        build = self.scheduler.queue.by_id[build_id]
        build.estimates[LOCAL_STORE_ID] = StoreEstimate(build_ms=int(seconds * 1000))
        await self.scheduler.schedule()
        return build

    async def finish_all(self) -> None:
        for build in list(self.scheduler.queue.queue):
            await self.scheduler.queue.fail(build.build_id, "the test ends it")

    def ticket(self, provider_id: str) -> JoinTicket:
        return JoinTicket.model_validate_json(self.provider.user_data[provider_id])


def _reasons(build: QueuedBuild) -> bytes:
    """What the clients of *build* read, without the line that comes before the first launch
    (:func:`test_a_client_reads_that_pynixd_asks_for_a_machine`)."""
    return build.log_bytes().replace(b"pynixd: waits for a machine of pool 'arm': pynixd asks for one now\n", b"")


@pytest.fixture
async def world(tmp_path: Path) -> AsyncIterator[_World]:
    layout = StoreLayout.chroot(tmp_path)
    os.close(open_local_store(layout, {}, "2.35.0"))
    db = await LocalStoreDB.open(layout)
    store = MockStore("local", feature_matrix={"x86_64-linux": set()})
    ctx = PynixdContext(settings=PynixdSettings(), _stores={LOCAL_STORE_ID: store})
    ctx.scheduler = scheduler = Scheduler(ctx)
    async with db:
        world = _World(db, scheduler, _Provider())
        scheduler.add_dynamic_feature("aarch64-linux")
        yield world


async def test_a_waiting_build_launches_a_builder_whose_ticket_joins_once(world: _World) -> None:
    await world.wait_for("1")

    await world.provisioner.step()

    [launched] = world.provider.machines_.values()
    ticket = world.ticket(launched.provider_id)
    assert (ticket.acceptor_host, ticket.acceptor_port, ticket.controller_key) == (
        "10.0.0.1",
        2235,
        "ssh-ed25519 AAAA controller",
    )
    assert launched.tags[OWNER_TAG] == "controller"
    [row] = await world.records.provisioned.live()
    assert (row.id, row.provider_id, row.token_sha256) == (
        launched.tags[INSTANCE_TAG],
        launched.provider_id,
        token_sha256(ticket.token),
    )

    await world.provisioner.step()
    assert world.provider.launches == 1, "a booting builder's slot counts"

    joined = await world.provisioner.join(ticket.token)
    assert joined is not None
    assert joined.store_id == store_id_of(row.id)
    assert joined.mandatory_features == frozenset(), "a pool with no mandatory features sets none"
    assert joined.fetch_fixed_inputs_from is None, "a builder fetches no input itself unless its pool says so"
    assert await world.provisioner.join(ticket.token) is None, "a token joined twice"
    assert await world.provisioner.join("not-a-token") is None


async def test_a_step_the_database_refuses_is_tried_again(world: _World, monkeypatch: pytest.MonkeyPatch) -> None:
    """A locked `db.sqlite` under a burst of builds must not end the daemon through this loop. nixidae/nixidae#1582."""
    failed = anyio.Event()
    stepped_again = anyio.Event()

    async def step() -> float:
        if not failed.is_set():
            failed.set()
            raise DatabaseError("database is locked")
        stepped_again.set()
        return 60.0

    monkeypatch.setattr(world.provisioner, "step", step)
    with anyio.fail_after(10):
        async with anyio.create_task_group() as group:
            group.start_soon(world.provisioner.run)
            await failed.wait()
            world.provisioner.wake()
            await stepped_again.wait()
            group.cancel_scope.cancel()


async def test_an_idle_builder_ends_after_its_idle_time(world: _World) -> None:
    await world.provisioner.step()
    assert world.provider.launches == 0, "nothing waits, so nothing launches"
    await world.wait_for("1")
    await world.provisioner.step()
    [launched] = world.provider.machines_.values()
    joined = await world.provisioner.join(world.ticket(launched.provider_id).token)
    assert joined is not None
    store_id = joined.store_id
    await world.finish_all()

    await world.provisioner.step()
    world.now += 59
    await world.provisioner.step()
    assert world.provider.terminated == []
    world.now += 2
    await world.provisioner.step()

    assert world.provider.terminated == [launched.provider_id]
    assert world.removed == [store_id]
    assert await world.records.provisioned.live() == []


@pytest.fixture
async def working(tmp_path: Path) -> AsyncIterator[_Working]:
    """A pool whose machines work after their builds, with one machine that ran its build."""
    layout = StoreLayout.chroot(tmp_path)
    os.close(open_local_store(layout, {}, "2.35.0"))
    db = await LocalStoreDB.open(layout)
    store = MockStore("local", feature_matrix={"x86_64-linux": set()})
    ctx = PynixdContext(settings=PynixdSettings(), _stores={LOCAL_STORE_ID: store})
    ctx.scheduler = scheduler = Scheduler(ctx)
    bucket = ImpureCacheBucketSpec(url="s3://cache/pool?region=eu-north-1", publish_from=1000)
    plugins: list[BuiltinPluginSpec] = [ImpureCachePluginSpec(kind="impure-cache", bucket=bucket)]
    async with db:
        world = _World(db, scheduler, _Provider(), derivation_plugins=plugins)
        scheduler.add_dynamic_feature("aarch64-linux")
        await world.wait_for("1")
        await world.provisioner.step()
        [launched] = world.provider.machines_.values()
        joined = await world.provisioner.join(world.ticket(launched.provider_id).token)
        assert joined is not None
        assert joined.lease is not None
        assert joined.lease.housekeeping_seconds == 600.0
        machine = MockStore(joined.store_id, feature_matrix={"aarch64-linux": set()})
        builder = SimpleNamespace(
            store_id=joined.store_id, store=machine, pool="arm", feature_matrix={"aarch64-linux": set()}
        )
        world.provisioner.attach()
        world.provisioner._joined_store(cast("Any", builder))
        await world.finish_all()
        await world.provisioner.step()
        yield _Working(world, machine)


@dataclasses.dataclass
class _Working:
    world: _World
    machine: MockStore

    async def says(self, state: HousekeepingState | None, said: str = "") -> None:
        """One sample of the machine, then a step."""
        for listener in tuple(self.machine.sample_listeners):
            listener(SystemHealth(housekeeping=state, housekeeping_said=said))
        await self.world.provisioner.step()

    async def after(self, seconds: float) -> bool:
        """Whether the machine has ended *seconds* later."""
        self.world.now += seconds
        await self.world.provisioner.step()
        return bool(self.world.provider.terminated)


async def test_a_machine_ends_when_it_is_idle_and_says_that_its_work_is_done(working: _Working) -> None:
    await working.says(HousekeepingState.WORKING)
    assert not await working.after(61)
    [row] = working.world.provisioner.report()
    assert row.housekeeping == "working"
    with capture_logs() as logs:
        await working.says(HousekeepingState.DONE, "put big into the bucket")
    assert working.world.provider.terminated, "it waits for nothing more"
    [entry] = [entry for entry in logs if entry["event"] == "provisioning_housekeeping"]
    assert entry["said"] == "put big into the bucket"


async def test_a_machine_that_ended_leaves_nothing_behind(working: _Working) -> None:
    """Also when a last sample comes after its end."""
    working.world.now += 2
    await working.says(HousekeepingState.DONE)
    assert await working.after(61)
    assert working.world.provisioner._after == {}
    await working.says(HousekeepingState.WORKING)
    assert working.world.provisioner._after == {}


async def test_the_work_adds_no_time_to_the_idle_time(working: _Working) -> None:
    await working.says(HousekeepingState.WORKING)
    working.world.now += 5
    await working.says(HousekeepingState.DONE)
    assert not await working.after(54)
    assert await working.after(2)


async def test_the_change_wakes_the_provisioner(working: _Working) -> None:
    await working.says(HousekeepingState.WORKING)
    await working.after(61)
    working.world.provisioner._wake = anyio.Event()
    for state in (HousekeepingState.WORKING, HousekeepingState.DONE):
        assert not working.world.provisioner._wake.is_set()
        for listener in tuple(working.machine.sample_listeners):
            listener(SystemHealth(housekeeping=state))
    assert working.world.provisioner._wake.is_set()


async def test_a_word_from_before_the_answer_does_not_count(working: _Working) -> None:
    """The machine said that it is done, and then a build left a note: the next sample tells."""
    await working.says(HousekeepingState.DONE)
    assert not await working.after(61)
    await working.says(HousekeepingState.DONE)
    assert working.world.provider.terminated


async def test_a_word_counts_a_second_after_the_last_build(working: _Working) -> None:
    await working.world.provisioner.step()
    working.world.now += 0.9
    await working.says(HousekeepingState.DONE)
    assert not await working.after(61), "it can be from before the note"
    await working.says(HousekeepingState.DONE)
    assert working.world.provider.terminated


async def test_a_word_a_second_after_the_last_build_is_enough(working: _Working) -> None:
    await working.world.provisioner.step()
    working.world.now += 1.0
    await working.says(HousekeepingState.DONE)
    assert await working.after(60)


async def test_a_build_that_waits_for_a_working_machine_reads_that_the_pool_is_full(working: _Working) -> None:
    """The machine takes no more builds. Without a word the client would think that one comes."""
    world = working.world
    world.provisioner._proofs["arm"].predicted = dataclasses.replace(
        world.provisioner._proofs["arm"].predicted, max_instances=1
    )
    await working.says(HousekeepingState.WORKING)
    [row] = await world.records.provisioned.live()
    world.provisioner._retiring.add(row.id)
    build = await world.want("2", 100, request_id=8)
    await world.provisioner.step()
    assert world.provider.launches == 1
    assert b"it may have 1 at once, and each one is at work" in build.log_bytes()


async def test_a_short_build_that_no_step_saw_makes_an_earlier_word_old(working: _Working) -> None:
    """A step can hang in a launch or a listing while the build starts and ends, or read its clock before the end."""
    world = working.world
    world.now += 2
    await working.says(HousekeepingState.DONE)
    world.now += 60
    world.scheduler.pool_build(working.machine.store_id, 1)
    world.now += 0.5
    world.scheduler.pool_build(working.machine.store_id, -1)
    assert not await working.after(1), "the note of that build is lost"
    world.now += 1
    await working.says(HousekeepingState.DONE)
    assert world.provider.terminated


async def test_a_build_whose_worker_has_not_ended_keeps_the_machine(working: _Working) -> None:
    """The queue forgets a build shortly before its worker ends."""
    world = working.world
    world.now += 2
    await working.says(HousekeepingState.DONE)
    world.scheduler.pool_build(working.machine.store_id, 1)
    assert not await working.after(61)
    await working.says(HousekeepingState.DONE)
    assert not world.provider.terminated


async def test_a_new_machine_that_has_not_spoken_yet_counts_as_one_that_works(working: _Working) -> None:
    """It may upload late as soon as it has its lease, and its first sample can come after its first build."""
    working.machine.works_after_builds = True
    builder = SimpleNamespace(
        store_id=working.machine.store_id, store=working.machine, pool="arm", feature_matrix={"aarch64-linux": set()}
    )
    working.world.provisioner._joined_store(cast("Any", builder))
    assert not await working.after(61)
    await working.says(HousekeepingState.DONE)
    assert working.world.provider.terminated


async def test_a_pool_whose_machine_works_and_takes_no_build_claims_none(working: _Working) -> None:
    """The build would wait for a place of the pool while a store outside it is free."""
    provisioner = working.world.provisioner
    weighted = dataclasses.replace(provisioner._proofs["arm"].predicted, max_instances=1, claim_weight=1.0)
    provisioner._proofs["arm"].predicted = weighted
    provisioner._boots["arm"] = 30.0
    build = await working.world.want("2", 1000, request_id=8)
    await working.says(HousekeepingState.WORKING)
    assert provisioner.claim(build, 1000.0, {}, frozenset()) == "arm"
    [row] = await working.world.records.provisioned.live()
    provisioner._retiring.add(row.id)
    await provisioner.step()
    assert provisioner.claim(build, 1000.0, {}, frozenset()) is None


async def test_the_scheduler_tells_the_start_and_the_end_of_each_worker(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    told: list[tuple[StoreId, int]] = []
    world.scheduler.pool_build = lambda store_id, change: told.append((store_id, change))
    build = await world.want("1", 1)
    store = StoreId("rented")

    async def fails(*_: object) -> None:
        assert told == [(store, 1)]
        raise OSError("the build is lost")

    async def placed(*_: object) -> None:
        pass

    monkeypatch.setattr(world.scheduler.executor, "run", fails)
    monkeypatch.setattr(build, "tell_placed", placed)
    async with world.scheduler.workers():
        world.scheduler._spawn_worker(build, cast("Any", SimpleNamespace(store_id=store, pool="arm")))
        with anyio.fail_after(5):
            while len(told) < 2:
                await anyio.sleep(0.005)
    assert told == [(store, 1), (store, -1)]


async def test_samples_that_stop_keep_the_machine_for_a_limited_time(working: _Working) -> None:
    await working.says(HousekeepingState.WORKING)
    assert not await working.after(590)
    assert await working.after(11)


async def test_a_machine_that_always_works_ends_too(working: _Working) -> None:
    for _ in range(59):
        await working.says(HousekeepingState.WORKING)
        assert not await working.after(10)
    await working.says(HousekeepingState.WORKING)
    assert await working.after(11)


async def test_an_older_machine_ends_as_before(working: _Working) -> None:
    await working.says(None)
    assert await working.after(61)


async def test_the_step_comes_back_when_the_time_for_the_work_ends(working: _Working) -> None:
    await working.says(HousekeepingState.WORKING)
    working.world.now += 590
    assert await working.world.provisioner.step() <= 10.1


@dataclasses.dataclass
class _Holding:
    """A builder store as an output hold sees it."""

    store_id: StoreId

    async def open_hold(self) -> FakeConn:
        conn = FakeConn()
        conn.answer = answering(BuildResultStatus.BUILT)
        return conn


async def test_a_builder_that_holds_outputs_for_a_request_is_not_idle(world: _World) -> None:
    """``docs/design/deferred-outputs.md``: the outputs a build left there are the next build's inputs."""
    await world.wait_for("1")
    await world.provisioner.step()
    [launched] = world.provider.machines_.values()
    joined = await world.provisioner.join(world.ticket(launched.provider_id).token)
    assert joined is not None
    await world.provisioner.step()
    holds = world.scheduler.queue.holds
    await holds.hold(_Holding(joined.store_id), [StorePath(path="/nix/store/" + "1" * 32 + "-out")], [RequestId(9)])
    await world.finish_all()

    await world.provisioner.step()
    world.now += 120
    await world.provisioner.step()
    assert world.provider.terminated == [], "it holds outputs"

    await holds.release(RequestId(9))
    await world.provisioner.step()
    world.now += 61
    await world.provisioner.step()
    assert world.provider.terminated == [launched.provider_id]


async def test_a_builder_that_booted_long_is_told_and_given_its_boot_time_to_idle(world: _World) -> None:
    await world.wait_for("1")
    await world.provisioner.step()
    [launched] = world.provider.machines_.values()
    world.now += 90
    joined = await world.provisioner.join(world.ticket(launched.provider_id).token)
    assert joined is not None
    assert joined.lease == Lease(idle_seconds=90.0, boot_seconds=90.0), "60 s is the pool's minimum"
    await world.finish_all()

    await world.provisioner.step()
    [row] = world.provisioner.report()
    assert (row.boot_s, row.idle_limit_s) == (90.0, 90.0)
    world.now += 61
    await world.provisioner.step()
    assert world.provider.terminated == [], "ended at the pool's 60 s minimum, not at its 90 s boot"
    world.now += 30
    await world.provisioner.step()
    assert world.provider.terminated == [launched.provider_id]


async def test_a_builder_that_booted_fast_idles_the_pools_minimum(world: _World) -> None:
    await world.wait_for("1")
    await world.provisioner.step()
    [launched] = world.provider.machines_.values()
    world.now += 5
    joined = await world.provisioner.join(world.ticket(launched.provider_id).token)
    assert joined is not None
    assert joined.lease == Lease(idle_seconds=60.0, boot_seconds=5.0)


async def test_a_full_cloud_ends_the_row_and_waits_a_heartbeat(world: _World) -> None:
    world.provider.capacity = 0
    await world.wait_for("1")

    await world.provisioner.step()
    await world.provisioner.step()

    assert world.provider.launches == 1
    assert await world.records.provisioned.live() == []
    world.now += 31
    await world.provisioner.step()
    assert world.provider.launches == 2


async def test_a_builder_that_leaves_ends_and_is_replaced(world: _World) -> None:
    await world.wait_for("1")
    await world.provisioner.step()
    [first] = world.provider.machines_.values()
    joined = await world.provisioner.join(world.ticket(first.provider_id).token)
    assert joined is not None
    store_id = joined.store_id
    assert store_id is not None

    await world.provisioner.left(store_id)
    await world.provisioner.step()

    assert world.provider.terminated == [first.provider_id]
    assert world.removed == [], "the acceptor removed the store already"
    assert world.provider.launches == 1, "a lost builder is replaced after a wait (nixidae/nixidae#1445)"
    world.now += 30
    await world.provisioner.step()
    assert world.provider.launches == 2


async def _fails_on_a_new_machine(world: _World, build: QueuedBuild) -> StoreId:
    """The newest machine joins, stays connected, and fails *build* for good."""
    machine = list(world.provider.machines_.values())[-1]
    joined = await world.provisioner.join(world.ticket(machine.provider_id).token)
    assert joined is not None
    assert joined.store_id is not None
    store = MockStore(joined.store_id, feature_matrix={"aarch64-linux": set()})
    store.pool = "arm"
    world.scheduler.ctx.stores[joined.store_id] = store  # type: ignore[index]  # the acceptor's add, by hand
    world.scheduler.on_store_added(store)
    build.reset_for_retry(joined.store_id, "the machine lost its disk", elsewhere=True)
    await world.scheduler.schedule()
    return joined.store_id


async def test_a_build_that_two_machines_failed_gets_no_third(world: _World) -> None:
    """Each launch costs money, and the third machine would most likely fail it too. nixidae/nixidae#2411."""
    world.scheduler.coming = ComingBuilders()  # no builder but the pool's may come
    world.provisioner.attach()
    await world.wait_for("1")
    await world.provisioner.step()
    [build] = world.scheduler.queue.queue
    first = await _fails_on_a_new_machine(world, build)
    await world.provisioner.step()
    assert world.provider.launches == 2
    assert build.is_pending

    del world.scheduler.ctx.stores[first]  # type: ignore[attr-defined]  # the machine ends as idle meanwhile
    second = await _fails_on_a_new_machine(world, build)
    await world.provisioner.step()

    assert build.is_done, "the build waits for a machine that nobody launches"
    error = str(build.answer.result().result.error_msg)
    assert f"{second}: the machine lost its disk" in error
    assert f"{first}, which has left: the machine lost its disk" in error
    assert world.provider.launches == 2


async def test_a_builder_its_build_gave_up_on_is_replaced_and_ends(world: _World) -> None:
    """Its free slot is none for that build, which would wait beside an idle machine. nixidae/nixidae#2411."""
    world.provisioner.attach()
    await world.wait_for("1")
    await world.provisioner.step()
    [first] = world.provider.machines_.values()
    joined = await world.provisioner.join(world.ticket(first.provider_id).token)
    assert joined is not None
    assert joined.store_id is not None
    [build] = world.scheduler.queue.queue
    build.reset_for_retry(joined.store_id, "the machine lost its disk", elsewhere=True)
    store = MockStore(joined.store_id, feature_matrix={"aarch64-linux": set()})
    store.pool = "arm"
    world.scheduler.on_store_added(store)
    await world.scheduler.schedule()
    assert build.build_id in world.scheduler.no_candidate, "the build waits for another machine"

    await world.provisioner.step()
    world.now += 60
    await world.provisioner.step()

    assert first.provider_id in world.provider.terminated, "an idle machine that no build uses is paid for"
    assert world.provider.launches == 2, "the build gets a machine that it can use"
    assert build.is_pending


async def test_a_builder_stuck_booting_is_replaced(world: _World) -> None:
    await world.wait_for("1")
    await world.provisioner.step()
    [first] = world.provider.machines_.values()

    world.now += 121
    await world.provisioner.step()

    assert world.provider.terminated == [first.provider_id]
    assert world.provider.launches == 1, "a stuck boot is replaced after a wait (nixidae/nixidae#1445)"
    world.now += 30
    await world.provisioner.step()
    assert world.provider.launches == 2


async def test_a_start_ends_what_the_last_run_left(world: _World) -> None:
    await world.records.provisioned.record_launch("arm-old", "arm", "vivarium", "00" * 32, at_ms=1)
    await world.provider.launch("worker", {OWNER_TAG: "controller", INSTANCE_TAG: "arm-old"}, "")
    await world.provider.launch("worker", {OWNER_TAG: "controller", INSTANCE_TAG: "arm-lost"}, "")
    await world.provider.launch("worker", {OWNER_TAG: "someone-else"}, "")

    await world.provisioner.reconcile()

    assert sorted(world.provider.terminated) == ["worker-1", "worker-2"]
    assert await world.records.provisioned.live() == []


async def test_a_step_ends_a_machine_of_this_owner_that_no_row_tracks(world: _World) -> None:
    """A machine this owner launched and no live row knows: a running pynixd ended it only at its next start."""
    await world.provider.launch("worker", {OWNER_TAG: "controller", INSTANCE_TAG: "arm-untracked"}, "")
    await world.provider.launch("worker", {OWNER_TAG: "someone-else", INSTANCE_TAG: "arm-theirs"}, "")
    with capture_logs() as logs:
        await world.provisioner.step()
    assert world.provider.terminated == ["worker-1"]
    assert any(entry["event"] == "provisioning_untracked_terminated" for entry in logs)


async def test_a_step_converges_live_machines_and_comes_back_when_the_provider_asks(world: _World) -> None:
    await world.wait_for("1")
    await world.provisioner.step()
    [launched] = world.provider.machines_.values()
    world.provider.converge_answer = 5.0

    until = await world.provisioner.step()

    assert world.provider.converged[-1] == [launched.provider_id]
    assert until <= 5.0


async def test_a_step_leaves_converge_out_when_no_machine_lives(world: _World) -> None:
    world.provider.converge_answer = 5.0
    until = await world.provisioner.step()
    assert world.provider.converged == []
    assert until > 5.0


async def test_a_terminate_that_failed_is_tried_again_by_the_next_step(world: _World) -> None:
    await world.wait_for("1")
    await world.provisioner.step()
    [machine] = world.provider.machines_.values()
    [row] = await world.records.provisioned.live()
    terminate = world.provider.terminate

    async def refuse(provider_id: str) -> None:
        raise ProviderError(f"refused {provider_id}")

    world.provider.terminate = refuse  # type: ignore[method-assign]  # one failed call, as EC2 throttles
    await world.provisioner._end(row, EndReason.IDLE)
    world.provider.terminate = terminate  # type: ignore[method-assign]
    assert await world.records.provisioned.live() == [], "the row ends, though the machine runs"
    await world.provisioner.step()
    assert world.provider.terminated == [machine.provider_id]


async def test_a_stopped_machine_is_terminated_as_it_still_costs(world: _World) -> None:
    """A stopped EC2 instance builds nothing and keeps paying for its root volume."""
    for name in ("arm-left", "arm-stopped-now"):
        launched = await world.provider.launch("worker", {OWNER_TAG: "controller", INSTANCE_TAG: name}, "")
        world.provider.machines_[launched.provider_id] = Machine(
            launched.provider_id, MachineState.ENDED, launched.tags, billed=True
        )
    await world.provisioner.reconcile()
    assert world.provider.terminated == ["worker-1", "worker-2"]


@dataclasses.dataclass
class _Noticed:
    """A world with one registered machine, and what the scheduler was asked to do for its notice."""

    world: _World
    machine: Machine
    store_id: StoreId
    drains: list[tuple[StoreId, anyio.CancelScope]] = dataclasses.field(default_factory=list)
    brings: list[tuple[StoreId, int | None]] = dataclasses.field(default_factory=list)

    @classmethod
    async def of(cls, world: _World) -> _Noticed:
        await world.wait_for("1")
        await world.provisioner.step()
        case = await cls.next(world)
        case.adds_its_store()
        return case

    @classmethod
    async def next(cls, world: _World) -> _Noticed:
        """The machine that was launched last, registered now."""
        machine = list(world.provider.machines_.values())[-1]
        joined = await world.provisioner.join(world.ticket(machine.provider_id).token)
        assert joined is not None
        case = cls(world, machine, joined.store_id)
        case.records()
        return case

    def records(self) -> None:
        async def drain(store_id: StoreId, *, until: anyio.CancelScope) -> None:
            self.drains.append((store_id, until))

        async def bring(store_id: StoreId, smaller_than: int | None) -> None:
            self.brings.append((store_id, smaller_than))

        self.world.scheduler.drain_store = drain  # type: ignore[method-assign,assignment]  # the test records it
        self.world.scheduler.bring_held = bring  # type: ignore[method-assign]  # the test records it

    def adds_its_store(self) -> None:
        store = MockStore(self.store_id, feature_matrix={"aarch64-linux": set()})
        store.pool = "arm"
        self.world.scheduler.ctx.stores[self.store_id] = store  # type: ignore[index]  # the acceptor's add, by hand
        self.world.scheduler.on_store_added(store)

    def is_told(self, seconds: float | None, *, free: bool = False, state: MachineState = MachineState.RUNNING) -> None:
        """The provider says that the machine ends in *seconds*."""
        self.world.provider.machines_[self.machine.provider_id] = dataclasses.replace(
            self.machine,
            state=state,
            notice=None if seconds is None else self.world.now + seconds,
            free_when_interrupted=free,
        )

    async def reasons(self) -> list[str]:
        rows = await self.world.db.fetchall(
            "SELECT endReason FROM PynixdProvisionedInstance WHERE endReason IS NOT NULL"
        )
        return [str(reason) for (reason,) in rows]


async def test_a_notice_drains_the_builder_and_launches_a_replacement(world: _World) -> None:
    case = await _Noticed.of(world)
    case.is_told(120)

    async with world.provisioner.tasks():
        await world.provisioner.step()
        assert world.scheduler.stores[case.store_id].draining, "from this moment, and not from the next pass on"
        started = anyio.current_time()
        await world.provisioner.step()

    [(store_id, until)] = case.drains
    assert store_id == case.store_id
    assert until.deadline == pytest.approx(started + 110, abs=5), "it ends before the machine does"
    assert case.brings == [(case.store_id, None)]
    [shown] = [row for row in world.provisioner.report() if row.store == store_id]
    assert (shown.state, shown.builds, shown.notice_s) == ("running", 0, 120.0)
    assert world.provider.launches == 2, "the replacement starts before the notice ends"
    assert world.provider.terminated == []


@pytest.mark.parametrize(("then", "left"), [(60, 50), (300, 110), (None, 110)])
async def test_the_earliest_end_of_a_machine_counts(world: _World, then: float | None, left: float) -> None:
    case = await _Noticed.of(world)
    async with world.provisioner.tasks():
        for seconds in (120, then):
            case.is_told(seconds)
            await world.provisioner.step()
        now = anyio.current_time()

    [(_, until)] = case.drains
    assert until.deadline == pytest.approx(now + left, abs=5)
    [shown] = [row for row in world.provisioner.report() if row.store == case.store_id]
    assert shown.notice_s == left + 10


async def test_a_machine_whose_notice_comes_as_it_registers_drains_once_it_has_a_store(world: _World) -> None:
    await world.wait_for("1")
    await world.provisioner.step()
    case = await _Noticed.next(world)
    case.is_told(120)
    async with world.provisioner.tasks():
        await world.provisioner.step()
        assert case.drains == []
        case.adds_its_store()
        builder = world.scheduler.stores[case.store_id]
        assert not builder.draining
        world.provisioner._joined_store(builder)
        assert builder.draining, "before the first pass"
        await world.provisioner.step()
        assert world.scheduler.stores[case.store_id].draining
    assert len(case.drains) == 1


async def test_a_single_use_machine_that_only_drains_did_not_do_its_job(world: _World) -> None:
    """Else its end would count as a good one, and a pool whose machines all go would never pause."""
    world.scheduler.single_use = lambda store: store.pool == "arm"
    case = await _Noticed.of(world)
    case.is_told(120)
    async with world.provisioner.tasks():
        await world.provisioner.step()
    builder = world.scheduler.stores[case.store_id]
    assert builder.draining
    assert not world.provisioner._used(case.store_id)

    async with anyio.create_task_group() as workers:
        world.scheduler._workers = workers
        world.scheduler._spawn_worker(await world.want("3", seconds=1), builder)
        workers.cancel_scope.cancel()
    assert world.provisioner._used(case.store_id)


async def test_the_pool_s_large_results_are_left_to_its_bucket(working: _Working) -> None:
    [machine] = working.world.provider.machines_.values()
    case = _Noticed(working.world, machine, working.machine.store_id)
    case.records()
    case.adds_its_store()
    case.is_told(120)
    async with working.world.provisioner.tasks():
        await working.world.provisioner.step()
    assert case.brings == [(case.store_id, 1000)]


@pytest.mark.parametrize("state", list(HousekeepingState))
async def test_the_word_of_the_machine_drains_it_at_once(working: _Working, state: HousekeepingState) -> None:
    """Also while it works: that sample says no news of the work. And the provider's list has no notice yet."""
    world = working.world
    [machine] = world.provider.machines_.values()
    case = _Noticed(world, machine, working.machine.store_id)
    case.records()
    case.adds_its_store()

    def says(ends_in: float | None) -> None:
        for listener in tuple(working.machine.sample_listeners):
            listener(SystemHealth(housekeeping=state, ends_in=ends_in))

    says(100)
    assert world.scheduler.stores[case.store_id].draining
    async with world.provisioner.tasks():
        await world.provisioner.step()
        case.is_told(120)
        await world.provisioner.step()
        says(None)
        await world.provisioner.step()
    [(_, until)] = case.drains
    assert until.deadline == pytest.approx(anyio.current_time() + 90, abs=5)
    [shown] = [row for row in world.provisioner.report() if row.store == case.store_id]
    assert shown.notice_s == 100


@pytest.mark.parametrize("looks", [None, "ec2"])
async def test_the_lease_says_where_the_machine_finds_its_notice(
    world: _World, monkeypatch: pytest.MonkeyPatch, looks: str | None
) -> None:
    launch = world.provider.launch

    async def launched(template: str, tags: Mapping[str, str], user_data: str) -> Machine:
        return dataclasses.replace(await launch(template, tags, user_data), end_notice=looks)

    monkeypatch.setattr(world.provider, "launch", launched)
    await world.wait_for("1")
    await world.provisioner.step()
    [machine] = world.provider.machines_.values()
    joined = await world.provisioner.join(world.ticket(machine.provider_id).token)
    assert joined is not None
    assert joined.lease is not None
    assert joined.lease.end_notice == looks


async def test_the_first_machine_that_is_taken_back_gives_the_pool_no_pause(world: _World) -> None:
    case = await _Noticed.of(world)
    world.now += 1
    case.is_told(120)
    async with world.provisioner.tasks():
        await world.provisioner.step()
        assert world.provider.launches == 2, "its replacement"
        world.now += 60
        case.is_told(0, state=MachineState.ENDED)
        await world.provisioner.step()
        assert await case.reasons() == ["interrupted"]
        assert world.waits == [0.0], "the step waits for a machine that is gone"
        assert not world.provisioner._cooling(world.now)


async def test_two_machines_that_are_taken_back_together_count_as_one(world: _World) -> None:
    await world.wait_for("1")
    await world.wait_for("2")
    await world.provisioner.step()
    both = list(world.provider.machines_.values())
    assert len(both) == 2
    for state in (MachineState.PENDING, MachineState.ENDED):
        world.now += 10
        for one in both:
            world.provider.machines_[one.provider_id] = dataclasses.replace(one, state=state, notice=world.now + 60)
        await world.provisioner.step()
    assert not world.provisioner._cooling(world.now)


async def test_a_pool_whose_machines_are_all_taken_back_pauses(world: _World) -> None:
    async with world.provisioner.tasks():
        case = await _Noticed.of(world)
        for cooling in (False, True):
            case.is_told(120)
            world.now += 1
            await world.provisioner.step()
            case.is_told(0, state=MachineState.ENDED)
            await world.provisioner.step()
            assert bool(world.provisioner._cooling(world.now)) is cooling
            if not cooling:
                case = await _Noticed.next(world)
                case.adds_its_store()
                world.now += 5


async def _refuses(_tags: Mapping[str, str]) -> list[Machine]:
    raise ProviderError("throttled")


@pytest.mark.parametrize("list_fails", [False, True])
@pytest.mark.parametrize(("told", "free", "ends"), [(True, True, False), (True, False, True), (False, True, True)])
async def test_a_lost_line_ends_no_machine_that_aws_ends_for_nothing(
    world: _World, monkeypatch: pytest.MonkeyPatch, told: bool, free: bool, ends: bool, list_fails: bool
) -> None:
    case = await _Noticed.of(world)
    case.is_told(120 if told else None, free=free)
    async with world.provisioner.tasks():
        await world.provisioner.step()
        if list_fails:
            monkeypatch.setattr(world.provider, "machines", _refuses)
            await world.provisioner.step()
            [held] = [one for _, one in world.provisioner._seen if one.store_id == case.store_id]
            assert held.free_when_interrupted is free, "`decide` reads it"
        await world.provisioner.left(case.store_id)
        assert (world.provider.terminated == [case.machine.provider_id]) is ends
        if ends:
            assert await case.reasons() == ["interrupted" if told else "disconnected"]
            return
        world.now += 181
        await world.provisioner.step()
    assert case.machine.provider_id in world.provider.terminated, "it was still there"
    assert "interrupted" in await case.reasons()


async def test_a_machine_the_provider_ended_ends_its_row(world: _World) -> None:
    await world.wait_for("1")
    await world.provisioner.step()
    [first] = world.provider.machines_.values()
    world.provider.machines_[first.provider_id] = Machine(first.provider_id, MachineState.ENDED, first.tags)

    await world.provisioner.step()

    assert [row.id for row in await world.records.provisioned.live()] != [first.tags[INSTANCE_TAG]]
    assert world.provider.launches == 1, "no replacement at once: the provider just ended one"
    world.now += 30
    await world.provisioner.step()
    assert world.provider.launches == 2, "the build still waits, so a new machine starts after the heartbeat"


async def test_machines_the_provider_keeps_ending_space_out_their_replacements(world: _World) -> None:
    """Each early end doubles the wait: 30, 60, 120 s after the heartbeat of 30 (nixidae/nixidae#1445)."""
    await world.wait_for("1")
    await world.provisioner.step()
    launched_at = [world.now]
    while len(launched_at) < 4:
        for machine in list(world.provider.machines_.values()):
            if machine.state is not MachineState.ENDED:
                world.provider.machines_[machine.provider_id] = Machine(
                    machine.provider_id, MachineState.ENDED, machine.tags
                )
        before = world.provider.launches
        await world.provisioner.step()
        while world.provider.launches == before:
            world.now += 1
            await world.provisioner.step()
        launched_at.append(world.now)
    gaps = [later - earlier for earlier, later in itertools.pairwise(launched_at)]
    assert gaps == [30, 60, 120], gaps


async def test_a_machine_that_ends_idle_resets_the_wait(world: _World) -> None:
    await world.wait_for("1")
    await world.provisioner.step()
    [first] = world.provider.machines_.values()
    world.provider.machines_[first.provider_id] = Machine(first.provider_id, MachineState.ENDED, first.tags)
    await world.provisioner.step()
    world.now += 30
    await world.provisioner.step()
    [second] = [m for m in world.provider.machines_.values() if m.state is not MachineState.ENDED]
    joined = await world.provisioner.join(world.ticket(second.provider_id).token)
    assert joined is not None
    await world.finish_all()
    await world.provisioner.step()
    world.now += 61
    await world.provisioner.step()
    assert second.provider_id in world.provider.terminated, "it ended idle"

    # A new request: failing build 1 ended request 7, and a build only it wanted is cancelled.
    await world.wait_for("2", request_id=8)
    await world.provisioner.step()
    assert world.provider.launches == 3, "an idle end left no wait"


@pytest.fixture
async def gated(tmp_path: Path) -> AsyncIterator[_World]:
    """The world with a pool whose machines take only builds that need `aws`."""
    layout = StoreLayout.chroot(tmp_path)
    os.close(open_local_store(layout, {}, "2.35.0"))
    db = await LocalStoreDB.open(layout)
    store = MockStore("local", feature_matrix={"x86_64-linux": set()})
    ctx = PynixdContext(settings=PynixdSettings(), _stores={LOCAL_STORE_ID: store})
    ctx.scheduler = scheduler = Scheduler(ctx)
    async with db:
        world = _World(db, scheduler, _Provider(), mandatory_features=["aws"])
        # `Provisioner.run` registers its pools so; the tests drive `step` alone.
        scheduler.add_dynamic_feature("aarch64-linux", "aws")
        yield world


@pytest.fixture
async def with_plugin(tmp_path: Path) -> AsyncIterator[_World]:
    """The world with a pool whose machines load the impure-cache plugin."""
    layout = StoreLayout.chroot(tmp_path)
    os.close(open_local_store(layout, {}, "2.35.0"))
    db = await LocalStoreDB.open(layout)
    store = MockStore("local", feature_matrix={"x86_64-linux": set()})
    ctx = PynixdContext(settings=PynixdSettings(), _stores={LOCAL_STORE_ID: store})
    ctx.scheduler = scheduler = Scheduler(ctx)
    async with db:
        world = _World(db, scheduler, _Provider(), derivation_plugins=[ImpureCachePluginSpec(kind="impure-cache")])
        scheduler.add_dynamic_feature("aarch64-linux", "impure-cache")
        yield world


async def test_a_build_that_needs_a_pools_plugin_launches_a_builder_that_loads_it(with_plugin: _World) -> None:
    await with_plugin.wait_for("1", features="impure-cache")

    await with_plugin.provisioner.step()

    [launched] = with_plugin.provider.machines_.values()
    ticket = with_plugin.ticket(launched.provider_id)
    assert ticket.derivation_plugins == [{"kind": "impure-cache"}]
    assert ticket.system_features == ["impure-cache"]


async def test_a_builder_fetches_fixed_inputs_as_its_pool_says(tmp_path: Path) -> None:
    layout = StoreLayout.chroot(tmp_path)
    os.close(open_local_store(layout, {}, "2.35.0"))
    db = await LocalStoreDB.open(layout)
    store = MockStore("local", feature_matrix={"x86_64-linux": set()})
    ctx = PynixdContext(settings=PynixdSettings(), _stores={LOCAL_STORE_ID: store})
    ctx.scheduler = scheduler = Scheduler(ctx)
    async with db:
        world = _World(db, scheduler, _Provider(), fetch_fixed_inputs_from=1 << 20)
        scheduler.add_dynamic_feature("aarch64-linux")
        await world.wait_for("1")
        await world.provisioner.step()
        [launched] = world.provider.machines_.values()

        joined = await world.provisioner.join(world.ticket(launched.provider_id).token)

    assert joined is not None
    assert joined.fetch_fixed_inputs_from == 1 << 20


@pytest.mark.parametrize("publish_from", [None, 5])
async def test_only_machines_of_a_pool_that_keeps_results_download_them(
    tmp_path: Path, publish_from: int | None
) -> None:
    layout = StoreLayout.chroot(tmp_path)
    os.close(open_local_store(layout, {}, "2.35.0"))
    db = await LocalStoreDB.open(layout)
    ctx = PynixdContext(
        settings=PynixdSettings(),
        _stores={LOCAL_STORE_ID: MockStore("local", feature_matrix={"x86_64-linux": set()})},
    )
    ctx.scheduler = scheduler = Scheduler(ctx)
    bucket = ImpureCacheBucketSpec(url="s3://name/prefix", publish_from=publish_from)
    plugins: list[BuiltinPluginSpec] = [ImpureCachePluginSpec(kind="impure-cache", bucket=bucket)]
    async with db:
        world = _World(db, scheduler, _Provider(), derivation_plugins=plugins)
        scheduler.add_dynamic_feature("aarch64-linux")
        await world.wait_for("1")
        await world.provisioner.step()
        [launched] = world.provider.machines_.values()
        ticket = world.ticket(launched.provider_id)
        joined = await world.provisioner.join(ticket.token)
    assert joined is not None
    assert joined.downloads_results is (publish_from is not None)
    [sent] = ticket.derivation_plugins
    assert ("publish_from" in sent["bucket"]) is (publish_from is not None), "an older installer refuses the field"
    assert "inputs_from" not in sent["bucket"], "as above"


@pytest.mark.parametrize("field", ["deferred_optimise", "enforce_sandbox", "only_no_chroot"])
@pytest.mark.parametrize("on", [True, False])
async def test_a_ticket_carries_an_optional_field_only_when_it_is_on(tmp_path: Path, field: str, *, on: bool) -> None:
    """An installer older than the field forbids an unknown key, so a pool without it sends a ticket without it."""
    layout = StoreLayout.chroot(tmp_path)
    os.close(open_local_store(layout, {}, "2.35.0"))
    db = await LocalStoreDB.open(layout)
    store = MockStore("local", feature_matrix={"x86_64-linux": set()})
    ctx = PynixdContext(settings=PynixdSettings(), _stores={LOCAL_STORE_ID: store})
    ctx.scheduler = scheduler = Scheduler(ctx)
    async with db:
        world = _World(
            db,
            scheduler,
            _Provider(),
            deferred_optimise=on and field == "deferred_optimise",
            enforce_sandbox=on and field == "enforce_sandbox",
            allow_no_chroot=on and field == "only_no_chroot",
            single_use=on and field == "only_no_chroot",
        )
        feature = "unsandboxed" if on and field == "only_no_chroot" else ""
        scheduler.add_dynamic_feature("aarch64-linux", feature)
        await world.wait_for("1", feature)
        await world.provisioner.step()
        [launched] = world.provider.machines_.values()

    user_data = json.loads(world.provider.user_data[launched.provider_id])
    assert (field in user_data) is on
    ticket = world.ticket(launched.provider_id)
    assert getattr(ticket, field) is on
    assert (field in json.loads(Job(ticket=ticket).model_dump_json())["ticket"]) is on, "a build pod's job"


def test_a_pools_plugins_add_their_features_and_appear_once() -> None:
    pool = ProvisioningPoolSettings.model_validate(
        {
            "name": "p",
            "template": "t",
            "systems": ["x"],
            "features": ["big"],
            "derivation_plugins": [{"kind": "impure-cache"}],
        }
    )
    with_plugins = {"big", "impure-cache", "pynixd-rule-plugins"}
    assert pool.all_features == with_plugins, "only Linux has the cgroups of a memory limit"
    assert pool_of(pool).features == with_plugins
    with pytest.raises(ValueError, match="more than once"):
        ProvisioningPoolSettings.model_validate(
            {"name": "p", "template": "t", "systems": ["x"], "derivation_plugins": [{"kind": "impure-cache"}] * 2}
        )
    with pytest.raises(ValueError, match="python"):
        ProvisioningPoolSettings.model_validate(
            {
                "name": "p",
                "template": "t",
                "systems": ["x"],
                "derivation_plugins": [{"kind": "python", "factory": "m:f"}],
            }
        )


async def test_a_build_that_needs_no_mandatory_feature_launches_nothing(gated: _World) -> None:
    """An ordinary build fit every pool, so other agents' builds launched EC2 builders (nixidae/nixidae#1425)."""
    await gated.wait_for("1")
    await gated.provisioner.step()
    assert gated.provider.launches == 0


async def test_a_fetch_that_needs_no_mandatory_feature_launches_nothing(gated: _World) -> None:
    """`fetchurl` sets `preferLocalBuild`, and such a build counts when no store takes it (nixidae/nixidae#2149):
    a paid machine starts only for one that needs the pool's feature."""
    plain = await gated.want("1", 600, {"preferLocalBuild": "1"})
    await gated.provisioner.step()
    assert plain.build_id in gated.scheduler.no_candidate, "no store takes it"
    assert gated.provider.launches == 0
    await gated.want("2", 600, {"preferLocalBuild": "1", "requiredSystemFeatures": "aws"})
    await gated.provisioner.step()
    assert gated.provider.launches == 1


async def test_a_build_that_needs_the_mandatory_feature_launches_a_builder_that_takes_only_such(
    gated: _World,
) -> None:
    await gated.wait_for("1", features="aws")
    await gated.provisioner.step()
    assert gated.provider.launches == 1
    [launched] = gated.provider.machines_.values()
    joined = await gated.provisioner.join(gated.ticket(launched.provider_id).token)
    assert joined is not None
    assert joined.mandatory_features == frozenset({"aws"})


PODS = StoreId("buildpods-aarch64-linux")


@contextlib.asynccontextmanager
async def _beside_pods(
    tmp_path: Path, claim_weight: float | None, features: list[str] | None = None
) -> AsyncIterator[tuple[_World, dict[BuildId, StoreId]]]:
    """The world with a store of aarch64 build pods, and where each build was placed last."""
    layout = StoreLayout.chroot(tmp_path)
    os.close(open_local_store(layout, {}, "2.35.0"))
    db = await LocalStoreDB.open(layout)
    local = MockStore("local", feature_matrix={"x86_64-linux": set()})
    pods = MockStore(PODS, feature_matrix={"aarch64-linux": set()})
    ctx = PynixdContext(settings=PynixdSettings(), _stores={LOCAL_STORE_ID: local, PODS: pods})
    ctx.scheduler = scheduler = Scheduler(ctx)
    placed: dict[BuildId, StoreId] = {}
    scheduler.placer.spawn = lambda build, store: placed.__setitem__(build.build_id, store.store_id)
    async with db:
        world = _World(db, scheduler, _Provider(), claim_weight=claim_weight, features=features)
        world.provisioner.attach()
        yield world, placed


@pytest.fixture
async def claiming(tmp_path: Path) -> AsyncIterator[tuple[_World, dict[BuildId, StoreId]]]:
    """A pool that claims builds expected to run 3 boots of 30 s or more. nixidae/nixidae#1736."""
    async with _beside_pods(tmp_path, claim_weight=3.0) as world:
        yield world


async def _join(world: _World) -> StoreId:
    """Register the booting machine, and give the scheduler its store as the acceptor does."""
    [booting] = [m for m in world.provider.machines_.values() if m.state is not MachineState.ENDED]
    joined = await world.provisioner.join(world.ticket(booting.provider_id).token)
    assert joined is not None
    store = MockStore(joined.store_id, feature_matrix={"aarch64-linux": set()})
    store.pool = joined.pool
    world.scheduler.ctx.stores[joined.store_id] = store  # type: ignore[index]  # the acceptor's add, by hand
    world.scheduler.on_store_added(store)
    return joined.store_id


async def test_a_short_build_goes_to_the_pods_and_launches_nothing(
    claiming: tuple[_World, dict[BuildId, StoreId]],
) -> None:
    world, placed = claiming
    build = await world.want("1", seconds=60)
    await world.provisioner.step()
    assert placed == {build.build_id: PODS}
    assert world.provider.launches == 0


async def test_a_long_build_waits_for_a_machine_of_the_pool_and_runs_there(
    claiming: tuple[_World, dict[BuildId, StoreId]],
) -> None:
    world, placed = claiming
    build = await world.want("1", seconds=600)
    assert placed == {}, "the pods are idle, but the pool claims a build of 600 s"
    await world.provisioner.step()
    assert world.provider.launches == 1

    store_id = await _join(world)
    await world.scheduler.schedule()
    assert placed == {build.build_id: store_id}


async def test_a_short_build_takes_a_running_machine_of_the_pool_as_one_candidate(
    claiming: tuple[_World, dict[BuildId, StoreId]],
) -> None:
    world, placed = claiming
    await world.want("1", seconds=600)
    await world.provisioner.step()
    store_id = await _join(world)
    world.scheduler.stores[PODS].store.score_penalty = 1000
    build = await world.want("2", seconds=60)
    assert placed[build.build_id] == store_id


async def test_a_short_build_takes_a_free_slot_of_the_pool_before_the_pods(
    claiming: tuple[_World, dict[BuildId, StoreId]],
) -> None:
    """nixidae/nixidae#1740: a registered machine of the pool with a slot free takes a build before the pods."""
    world, placed = claiming
    await world.want("1", seconds=600)
    await world.provisioner.step()
    world.now += 30
    store_id = await _join(world)
    machine = world.scheduler.stores[store_id].store
    machine.build_limit = BuildLimit(str(store_id), 2, machine.pressure_settings)
    await world.scheduler.schedule()
    second = await world.want("2", seconds=20)
    assert placed[second.build_id] == store_id
    machine.score_penalty = -1000  # it stays ranked first while full
    third = await world.want("3", seconds=20)
    assert placed[third.build_id] == PODS, "the machine is full, and a short build waits for no boot"


async def test_a_machine_the_ranking_drops_claims_no_short_build(
    claiming: tuple[_World, dict[BuildId, StoreId]],
) -> None:
    world, placed = claiming
    world.scheduler.ranker.settings.min_schedule_score = 0.0
    await world.want("1", seconds=600)
    await world.provisioner.step()
    world.now += 30
    store_id = await _join(world)
    machine = world.scheduler.stores[store_id].store
    machine.build_limit = BuildLimit(str(store_id), 2, machine.pressure_settings)
    await world.scheduler.schedule()
    machine.score_penalty = 1000
    build = await world.want("2", seconds=20)
    assert placed[build.build_id] == PODS


async def test_a_long_build_whose_launch_fails_goes_to_the_pods(
    claiming: tuple[_World, dict[BuildId, StoreId]],
) -> None:
    world, placed = claiming
    world.provider.capacity = 0
    build = await world.want("1", seconds=600)
    world.scheduler.trigger_event = anyio.Event()

    await world.provisioner.step()

    assert world.provider.launches == 1
    assert world.scheduler.trigger_event.is_set(), "the step that failed runs the pass that drops the claim"
    await world.scheduler.schedule()
    assert placed == {build.build_id: PODS}


async def test_a_pool_waits_for_what_its_last_machine_holds(world: _World) -> None:
    world.provider.capacity = 0
    world.provider.refusal = StillHeld("ec2: vol-1 is attached to i-old")
    build = await world.want("1", seconds=1)

    await world.provisioner.step()

    assert b"waits for a machine of pool 'arm': the last one still holds its disk" in build.log_bytes()
    assert b"vol-1" not in build.log_bytes(), "the provider's own words reached a client"
    assert await world.records.provisioned.live() == []
    world.provider.capacity = 1
    world.now += 31
    await world.provisioner.step()
    assert [m.state for m in world.provider.machines_.values()] == [MachineState.PENDING]


@pytest.mark.parametrize("env", [{}, {"preferLocalBuild": "1"}], ids=["ordinary", "prefer-local"])
async def test_a_client_reads_once_that_the_pool_has_no_machine(world: _World, env: dict[str, str]) -> None:
    world.provider.capacity = 0
    build = await world.want("1", seconds=1, env=env)

    await world.provisioner.step()
    told = _reasons(build).count(b"waits for a machine of pool 'arm': its provider has none free now")
    assert told == 1, _reasons(build)
    assert b"full" not in _reasons(build), "the provider's own words reached a client"

    world.now += 31
    await world.provisioner.step()
    assert world.provider.launches == 2, "the pool is asked again after a heartbeat"
    assert _reasons(build).count(b"waits for a machine") == 1


async def test_a_client_reads_each_new_reason_why_no_machine_comes(world: _World) -> None:
    """A wait for a pool can take hours, and the client saw a reason for one case of it only. nixidae/nixidae#2410."""
    build = await world.want("1", seconds=1)
    said = b"waits for a machine of pool 'arm': "
    await world.provisioner.step()
    assert _reasons(build).count(said + b"one started at ") == 1

    world.now += 121
    await world.provisioner.step()
    await world.provisioner.step()
    late = said + b"the last one did not join in time, and the next one comes later"
    assert _reasons(build).count(late) == 1, _reasons(build)

    world.now += 31
    await world.provisioner.step()
    assert _reasons(build).count(said + b"one started at ") == 2
    for _ in range(5):
        world.now += 5
        await world.provisioner.step()
    assert _reasons(build).count(said) == 3, "a machine that boots is no news"


async def test_a_client_reads_when_the_machine_should_take_builds(world: _World) -> None:
    """At the launch, and once more when it takes much longer. nixidae/nixidae#2407."""
    build = await world.want("1", seconds=1)
    said = b"waits for a machine of pool 'arm': "
    await world.provisioner.step()
    first = said + b"one started at 00:16:40 UTC, and should take builds about 30 seconds after that\n"
    assert _reasons(build).count(first) == 1, _reasons(build)

    # It fits in no slot of the machine that boots, and the provider has no second one.
    world.provider.capacity = 1
    world.now += 20
    other = await world.want("2", seconds=1)
    await world.provisioner.step()
    assert world.provider.launches == 2
    assert _reasons(other).count(first) == 1, _reasons(other)
    assert _reasons(other).count(said) == 1, "a refusal while a machine boots gives two reasons in turn"

    wait = await world.provisioner.step()
    assert 25 <= wait <= 25.1, "the step that finds the machine late comes when it is late"
    world.now += wait
    wait = await world.provisioner.step()
    assert wait > 1, "a machine that is late already ends no wait"
    late = (
        said + b"the one that started at 00:16:40 UTC takes longer than the 30 seconds expected, "
        b"and pynixd ends it after 120\n"
    )
    world.now += 31
    await world.provisioner.step()
    await world.provisioner.step()
    for one in (build, other):
        assert _reasons(one).count(late) == 1, _reasons(one)
        assert _reasons(one).count(said) == 2, _reasons(one)


async def test_a_client_reads_the_boot_that_was_measured(world: _World) -> None:
    """The estimate is the last boot of the pool, and one that a client has read does not change."""
    build = await world.want("1", seconds=1)
    await world.want("2", seconds=1)
    await world.provisioner.step()
    first, _ = list(world.provider.machines_.values())
    world.now += 12
    assert await world.provisioner.join(world.ticket(first.provider_id).token) is not None
    await world.provisioner.step()
    assert _reasons(build).count(b"waits for a machine") == 1, "a machine that joined changed the estimate of another"

    await world.provider.terminate(first.provider_id)
    await world.provisioner.step()
    world.now += 200
    await world.provisioner.step()
    world.now += 600
    await world.provisioner.step()
    assert _reasons(build).count(b"should take builds about 12 seconds after that\n") == 1, _reasons(build)


async def test_a_client_reads_that_pynixd_asks_for_a_machine(world: _World, monkeypatch: pytest.MonkeyPatch) -> None:
    """The provider's answer can take seconds, and each try after a refusal is no news."""
    asks = b"waits for a machine of pool 'arm': pynixd asks for one now\n"
    build = await world.want("1", seconds=1)
    launch = world.provider.launch
    read_at_the_call: list[bytes] = []

    async def launches(template: str, tags: Mapping[str, str], user_data: str) -> Machine:
        read_at_the_call.append(build.log_bytes())
        return await launch(template, tags, user_data)

    monkeypatch.setattr(world.provider, "launch", launches)
    world.provider.capacity = 0
    await world.provisioner.step()
    assert read_at_the_call[0].count(asks) == 1, read_at_the_call
    for _ in range(3):
        world.now += 31
        await world.provisioner.step()
    assert len(read_at_the_call) == 4
    assert build.log_bytes().count(asks) == 1, build.log_bytes()
    assert build.log_bytes().count(b"waits for a machine") == 2, build.log_bytes()


async def test_a_client_reads_of_the_machine_that_busy_builders_cause(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Another store takes the build, and is full: the pool starts a machine after ``pressure_wait``."""
    store = MockStore("nas", feature_matrix={"aarch64-linux": set()})
    world.scheduler.ctx.stores[store.store_id] = store  # type: ignore[index]  # an ordinary builder, by hand
    world.scheduler.on_store_added(store)
    store.build_limit.limit = 0
    build = await world.want("1", seconds=1)
    local = await world.want("2", seconds=1, env={"preferLocalBuild": "1"})
    assert {build.build_id, local.build_id} <= world.scheduler.held_by_pressure
    await world.provisioner.step()
    assert world.provider.launches == 0
    assert build.log_bytes() == b""

    build.enqueued_at -= 61
    local.enqueued_at -= 61
    await world.provisioner.step()
    assert world.provider.launches == 1
    said = b"waits for a free builder, or for a machine of pool 'arm': "
    assert build.log_bytes().count(said + b"pynixd asks for one now\n") == 1, build.log_bytes()
    assert build.log_bytes().count(said + b"one started at 00:16:40 UTC") == 1, build.log_bytes()
    assert local.log_bytes() == b"", "no machine starts for this one"

    # The build finds no store for one pass, then a busy one again.
    monkeypatch.setattr(world.scheduler.placer, "no_candidate", {build.build_id})
    await world.provisioner.step()
    monkeypatch.setattr(world.scheduler.placer, "no_candidate", set())
    await world.provisioner.step()
    assert build.log_bytes().count(b"one started at") == 1, build.log_bytes()


@pytest.mark.parametrize(
    ("pool", "line"),
    [
        ("arm", b"pynixd: a machine of pool 'arm' takes the build now\n"),
        (None, b"pynixd: store 'nas' takes the build now\n"),
    ],
)
async def test_a_client_reads_what_takes_the_build_that_waited(
    world: _World, monkeypatch: pytest.MonkeyPatch, pool: str | None, line: bytes
) -> None:
    ran: list[tuple[BuildId, bytes]] = []

    async def run(build: QueuedBuild, _store: object) -> None:
        ran.append((build.build_id, build.log_bytes()))

    build = await world.want("1", seconds=1)
    await world.provisioner.step()
    monkeypatch.setattr(world.scheduler.executor, "run", run)
    store = MockStore("nas", feature_matrix={"aarch64-linux": set()})
    store.pool = pool
    at_once = await world.want("2", seconds=1)
    for one in (build, at_once):
        await world.scheduler._run_worker(one, store, anyio.CancelScope())  # type: ignore[arg-type]  # `run` above reads no store
    assert [build_id for build_id, _ in ran] == [build.build_id, at_once.build_id]
    assert ran[0][1].count(line) == 1, "the client reads it before the build starts"
    assert b"takes the build" not in at_once.log_bytes(), "it never waited for a machine"

    # It lost that store, and waits again.
    await world.provisioner.step()
    assert build.log_bytes().count(b"one started at") == 2, build.log_bytes()


async def test_a_client_reads_that_the_launch_failed(world: _World) -> None:
    world.provider.capacity = 0
    world.provider.refusal = ProviderError("no subnet-1")
    build = await world.want("1", seconds=1)
    for _ in range(2):
        await world.provisioner.step()
        world.now += 50
    assert _reasons(build).count(b"pool 'arm': the launch failed, and pynixd's log has the error") == 1
    assert _reasons(build).count(b"waits for a machine") == 1, "a machine that never started is coming"
    assert b"subnet" not in _reasons(build), "the provider's own words reached a client"


async def test_a_client_reads_the_refusal_that_a_booting_machine_hid(world: _World) -> None:
    """The pool rests after a refused launch, and the machine that it has goes to another build."""
    world.provider.capacity = 1
    build = await world.want("1", seconds=1)
    await world.want("2", seconds=1)
    await world.provisioner.step()
    assert world.provider.launches == 2
    assert b"none free now" not in build.log_bytes()

    [machine] = world.provider.machines_.values()
    world.now += 10
    joined = await world.provisioner.join(world.ticket(machine.provider_id).token)
    assert joined is not None
    third = await world.want("3", seconds=1)
    for _ in range(2):
        await world.provisioner.step()
    for one in (build, third):
        assert one.log_bytes().count(b"its provider has none free now") == 1, one.log_bytes()


async def test_a_late_machine_hides_no_other_one(world: _World) -> None:
    first = await world.want("1", seconds=1)
    await world.provisioner.step()
    world.now += 50
    second = await world.want("2", seconds=1)
    await world.provisioner.step()
    assert world.provider.launches == 2
    for build in (first, second):
        assert build.log_bytes().count(b"one started at 00:17:30 UTC") == 1, build.log_bytes()
        assert b"takes longer" not in build.log_bytes(), build.log_bytes()


async def test_a_client_reads_of_one_machine_while_it_boots(world: _World) -> None:
    """The second machine is expected first, as the pool measured a boot between the launches."""
    build = await world.want("1", seconds=1)
    await world.provisioner.step()
    world.provisioner._boots["arm"] = 5.0
    world.now += 10
    other = await world.want("2", seconds=1)
    await world.provisioner.step()
    assert world.provider.launches == 2
    await world.provisioner.step()
    assert _reasons(build).count(b"waits for a machine") == 1, _reasons(build)
    assert b"about 30 seconds" in _reasons(build)
    assert _reasons(other).count(b"about 5 seconds") == 1, _reasons(other)


async def test_a_machine_that_joins_in_its_launch_is_not_coming(world: _World, monkeypatch: pytest.MonkeyPatch) -> None:
    build = await world.want("1", seconds=1)
    launch = world.provider.launch

    async def joins_at_once(template: str, tags: Mapping[str, str], user_data: str) -> Machine:
        machine = await launch(template, tags, user_data)
        assert await world.provisioner.join(JoinTicket.model_validate_json(user_data).token) is not None
        return machine

    monkeypatch.setattr(world.provider, "launch", joins_at_once)
    await world.provisioner.step()
    world.now += 50
    await world.provisioner.step()
    assert b"waits for a machine" not in _reasons(build), _reasons(build)


async def test_a_machine_that_aws_takes_back_is_not_coming(world: _World) -> None:
    build = await world.want("1", seconds=1)
    await world.provisioner.step()
    [first] = world.provider.machines_.values()
    world.provider.machines_[first.provider_id] = dataclasses.replace(first, notice=world.now + 120)
    world.now += 10
    await world.provisioner.step()
    assert world.provider.launches == 2
    assert _reasons(build).count(b"waits for a machine") == 2
    assert b"one started at 00:16:50 UTC" in _reasons(build), _reasons(build)


async def test_a_build_reads_of_the_pool_that_it_waits_for(world: _World) -> None:
    """Two pools take the build, and the machine of the second boots for a build that only the second takes."""
    [arm] = world.provisioner._settings.pools
    settings = world.provisioner._settings.model_copy(
        update={"pools": [arm, arm.model_copy(update={"name": "big", "template": "big", "features": ["huge"]})]}
    )
    provisioner = Provisioner(
        settings,
        [world.provider],
        world.records.provisioned,
        world.scheduler,
        world._remove,
        None,
        clock=lambda: world.now,
    )
    world.scheduler.add_dynamic_feature("aarch64-linux", "huge")
    huge = await world.want("1", seconds=1, env={"requiredSystemFeatures": "huge"})
    await provisioner.step()
    provisioner.launches_held = True
    build = await world.want("2", seconds=1)
    await provisioner.step()
    assert build.log_bytes() == b"", "the machine that boots is not for this build"

    provisioner.launches_held = False
    world.provider.capacity = 1
    await provisioner.step()
    await provisioner.step()
    assert b"pool 'big': one started at" in huge.log_bytes(), huge.log_bytes()
    assert b"pool 'big'" not in build.log_bytes(), build.log_bytes()
    assert build.log_bytes().count(b"pool 'arm': its provider has none free now") == 1, build.log_bytes()


async def test_a_client_reads_that_the_pool_is_full(world: _World, monkeypatch: pytest.MonkeyPatch) -> None:
    """The pool may have two machines, and each one is at work with a build of another client."""
    for name in ("1", "2"):
        await world.want(name, seconds=1)
    await world.provisioner.step()
    assert world.provider.launches == 2
    for machine in list(world.provider.machines_.values()):
        joined = await world.provisioner.join(world.ticket(machine.provider_id).token)
        assert joined is not None
        store = MockStore(joined.store_id, feature_matrix={"aarch64-linux": set()})
        store.pool = joined.pool
        world.scheduler.ctx.stores[joined.store_id] = store  # type: ignore[index]  # the acceptor's add, by hand
        world.scheduler.on_store_added(store)
        store.build_limit.limit = 0
    build = await world.want("3", seconds=1)
    build.builders, build.pools, build.not_here = frozenset(), ("arm",), True
    await world.scheduler.schedule()
    assert build.build_id in world.scheduler.held_by_pressure
    held = world.provisioner._held
    # Each machine is at work.
    monkeypatch.setattr(world.provisioner, "_held", lambda *args: dataclasses.replace(held(*args), builds=1))

    await world.provisioner.step()

    assert b"it may have 2 at once, and each one is at work" in build.log_bytes()


async def test_a_long_build_whose_machine_never_registers_goes_to_the_pods(
    claiming: tuple[_World, dict[BuildId, StoreId]],
) -> None:
    world, placed = claiming
    build = await world.want("1", seconds=600)
    await world.provisioner.step()
    assert world.provider.launches == 1
    world.scheduler.trigger_event = anyio.Event()

    world.now += 121
    await world.provisioner.step()

    assert world.scheduler.trigger_event.is_set()
    await world.scheduler.schedule()
    assert placed == {build.build_id: PODS}


async def test_the_pool_claims_no_more_builds_than_its_machines_take(
    claiming: tuple[_World, dict[BuildId, StoreId]],
) -> None:
    """Two machines of one slot each: a third long build goes to the pods."""
    world, placed = claiming
    builds = [await world.want(str(n), seconds=600) for n in range(1, 4)]
    assert placed == {builds[2].build_id: PODS}
    await world.provisioner.step()
    assert world.provider.launches == 2


async def test_a_prefer_local_build_is_not_claimed(claiming: tuple[_World, dict[BuildId, StoreId]]) -> None:
    """A `preferLocalBuild` build that a store takes launches no machine (`demand.counts`), so none may wait for one."""
    world, placed = claiming
    build = await world.want("1", seconds=600, env={"preferLocalBuild": "1"})
    await world.provisioner.step()
    assert placed == {build.build_id: PODS}
    assert world.provider.launches == 0


async def test_a_pool_without_a_weight_claims_no_build(tmp_path: Path) -> None:
    async with _beside_pods(tmp_path, claim_weight=None) as (world, placed):
        build = await world.want("1", seconds=600)
        await world.provisioner.step()
        assert placed == {build.build_id: PODS}
        assert world.provider.launches == 0
        assert not world.scheduler.estimator.needs_build_estimates


async def test_a_claiming_pool_has_the_scheduler_estimate_build_time(
    claiming: tuple[_World, dict[BuildId, StoreId]],
) -> None:
    """Without the estimate every build reads as short, and no build is claimed."""
    world, _ = claiming
    assert world.scheduler.estimator.needs_build_estimates


async def test_run_attaches_the_pools_to_the_scheduler(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The tests above attach by hand; `run` must do the same, or the claim works in tests alone."""
    async with _beside_pods(tmp_path, claim_weight=3.0) as (world, placed):
        world.scheduler.claim = lambda *_: None
        world.scheduler.ahead = Ahead()
        stepped = anyio.Event()

        async def step() -> float:
            stepped.set()
            return 60.0

        monkeypatch.setattr(world.provisioner, "step", step)
        with anyio.fail_after(10):
            async with anyio.create_task_group() as group:
                group.start_soon(world.provisioner.run)
                await stepped.wait()
                group.cancel_scope.cancel()
        assert world.scheduler.ahead.enabled
        build = await world.want("1", seconds=600)
        assert placed == {}, f"claimed: {build.build_id} waits"


ARM_AHEAD = AheadKind("aarch64-linux", frozenset(), BuildMode.NORMAL, build_local=False, builders=None, pools=())


def _ahead(world: _World, count: int, kind: AheadKind = ARM_AHEAD) -> None:
    """Hold *count* builds with no history ahead of the queue, as goals waiting on their inputs do."""
    for n in range(count):
        world.scheduler.ahead.hold(f"{kind}-{n}.drv", kind, None)


def _pods_take(world: _World, builds: int) -> None:
    pods = world.scheduler.stores[PODS].store
    pods.build_limit = BuildLimit(str(PODS), builds, pods.pressure_settings)


async def test_a_backlog_ahead_of_the_queue_launches_while_the_pods_have_room(
    claiming: tuple[_World, dict[BuildId, StoreId]],
) -> None:
    """nixidae/nixidae#1740: 20 builds of 30 s on 4 pod slots pay for 2 machines of 90 s each."""
    world, _ = claiming
    _pods_take(world, 4)
    _ahead(world, 20)
    await world.provisioner.step()
    assert world.provider.launches == 2


async def test_a_backlog_the_pods_clear_soon_launches_nothing(
    claiming: tuple[_World, dict[BuildId, StoreId]],
) -> None:
    world, _ = claiming
    _pods_take(world, 48)
    _ahead(world, 20)
    await world.provisioner.step()
    assert world.provider.launches == 0


async def test_builds_ahead_no_machine_of_the_pool_takes_launch_nothing(
    claiming: tuple[_World, dict[BuildId, StoreId]],
) -> None:
    world, _ = claiming
    _pods_take(world, 4)
    _ahead(world, 20, dataclasses.replace(ARM_AHEAD, platform="x86_64-linux"))
    _ahead(world, 20, dataclasses.replace(ARM_AHEAD, builders=frozenset()))
    _ahead(world, 20, dataclasses.replace(ARM_AHEAD, build_local=True))
    _ahead(world, 20, dataclasses.replace(ARM_AHEAD, build_mode=BuildMode.CHECK))
    await world.provisioner.step()
    assert world.provider.launches == 0


async def test_a_queued_build_no_store_took_is_backlog(
    claiming: tuple[_World, dict[BuildId, StoreId]],
) -> None:
    world, placed = claiming
    _pods_take(world, 1)
    for n in range(3):
        await world.want(str(n), seconds=60)
    assert len(placed) == 1
    found = backlogs(world.provisioner.pools, world.scheduler.queue.queue, {}, {"arm": 1})
    assert found == {"arm": Backlog(unknown=2, slots=1)}, "the placed build is not backlog"


KVM_AHEAD = dataclasses.replace(ARM_AHEAD, features=frozenset({"kvm"}))


async def _prove(world: _World, *machines: set[str], old: bool = False) -> None:
    """Join machines of the pool `arm`, each launched after the last one joined, that prove these features, and that they can
    hold a memory limit when they are not *old*."""
    proves = frozenset() if old else TERM_FEATURES
    for n, features in enumerate(machines):
        world.now += 1
        store = MockStore(f"provisioned-proves-{n}", feature_matrix={"aarch64-linux": features | proves})
        store.pool = "arm"
        world.scheduler.on_store_added(store)


async def test_machines_of_an_old_installer_end_a_build_with_a_memory_limit(tmp_path: Path) -> None:
    """A template can pin an installer that knows no memory limit: two machines say so, and no third is rented."""
    async with _beside_pods(tmp_path, claim_weight=3.0) as (world, _):
        limited = await world.want("limited", 600)
        limited.request = with_terms(limited.request, Terms(memory=1 << 30))
        plain = await world.want("plain", 600)
        assert world.scheduler.launchable(limited)

        await _prove(world, set(), set(), old=True)

        assert not world.scheduler.launchable(limited)
        assert world.scheduler.launchable(plain)


async def test_machines_that_prove_less_narrow_their_pool_and_warn(tmp_path: Path) -> None:
    """A pool's list is a prediction: a Graviton that proved no `kvm` cannot take a `kvm` build (#1726)."""
    async with _beside_pods(tmp_path, claim_weight=3.0, features=["kvm"]) as (world, _):
        with capture_logs() as logs:
            await _prove(world, set(), set())
        [warning] = [entry for entry in logs if entry["event"] == "provisioning_pool_narrowed"]
        assert warning["log_level"] == "warning"
        assert warning["features"] == ["kvm"]
        assert [entry["features"] for entry in logs if entry["event"] == "provisioning_machine_lacks"] == [["kvm"]] * 2

        _pods_take(world, 4)
        _ahead(world, 20, KVM_AHEAD)
        await world.provisioner.step()
        assert world.provider.launches == 0, "20 kvm builds pay for 2 machines, and none proves kvm"
        kvm = await world.want("kvm-now", 600, {"requiredSystemFeatures": "kvm"})
        assert not world.scheduler.launchable(kvm), "no pool can launch for it, so the build fails at once"
        plain = await world.want("plain", 600)
        assert world.scheduler.launchable(plain), "the pool still launches for what it proved"


async def test_a_ticket_declares_the_prediction_after_a_narrowing(tmp_path: Path) -> None:
    """A machine whose ticket left `kvm` out could never prove it back."""
    async with _beside_pods(tmp_path, claim_weight=3.0, features=["kvm"]) as (world, _):
        await _prove(world, set(), set())
        _pods_take(world, 4)
        _ahead(world, 20)
        await world.provisioner.step()
        [launched, *_] = world.provider.machines_.values()
        assert world.ticket(launched.provider_id).system_features == ["kvm"]


async def test_a_machine_that_proves_the_feature_restores_the_prediction(tmp_path: Path) -> None:
    async with _beside_pods(tmp_path, claim_weight=3.0, features=["kvm"]) as (world, _):
        await _prove(world, set(), set())
        assert world.provisioner.pools[0].features == {"pynixd-memory-limit"}
        await _prove(world, {"kvm"})
        assert world.provisioner.pools[0].features == {"kvm", "pynixd-memory-limit"}


async def _hears_nothing(line: str) -> None:
    raise AssertionError(line)


async def test_a_pool_without_a_weight_counts_nothing_ahead(tmp_path: Path) -> None:
    async with _beside_pods(tmp_path, claim_weight=None) as (world, _):
        assert not world.scheduler.ahead.enabled
        derivation = BasicDerivation(platform="aarch64-linux", builder="")
        assert await world.scheduler.expect("a.drv", derivation, BuildMode.NORMAL, [], tell=_hears_nothing) is None
        assert len(world.scheduler.ahead) == 0
        assert not world.scheduler.ahead.early


async def test_the_scheduler_holds_a_build_ahead_as_its_queue_would(
    claiming: tuple[_World, dict[BuildId, StoreId]],
) -> None:
    world, _ = claiming
    derivation = BasicDerivation(
        platform="aarch64-linux", builder="", env={"requiredSystemFeatures": "big-parallel", "preferLocalBuild": "1"}
    )
    terms = Terms(memory=1 << 30)
    release = await world.scheduler.expect("a.drv", derivation, BuildMode.NORMAL, [], terms=terms, tell=_hears_nothing)
    kind = AheadKind(
        "aarch64-linux",
        frozenset({"big-parallel", "pynixd-memory-limit"}),
        BuildMode.NORMAL,
        build_local=True,
        builders=None,
        pools=(),
    )
    assert world.scheduler.ahead.tallies() == {kind: Tally(builds=1, unknown=1)}
    assert release is not None
    release()
    assert len(world.scheduler.ahead) == 0


def test_a_pool_whose_idle_maximum_is_under_its_minimum_is_refused() -> None:
    with pytest.raises(ValueError, match="idle_max_seconds is less than idle_seconds"):
        ProvisioningPoolSettings(name="p", template="t", systems=["x"], idle_seconds=60.0, idle_max_seconds=30.0)
    pool = pool_of(ProvisioningPoolSettings(name="p", template="t", systems=["x"], idle_max_seconds=900.0))
    assert (pool.idle_seconds, pool.idle_max_seconds) == (300.0, 900.0)


class _GhaProvider(_Provider):
    name = "gha"


def _two_providers(tmp_path: Path) -> ProvisioningSettings:
    """`first` takes the default provider and another system, so an aarch64-linux build is `second`'s."""
    return ProvisioningSettings(
        owner="controller",
        gha=GhaSettings(
            repository="o/r",
            token_file=tmp_path / "token",
            ticket_key_file=tmp_path / "key",
            templates={"runner": GhaTemplateSettings(runs_on=["x"])},
        ),
        pools=[
            ProvisioningPoolSettings(name="first", template="worker", systems=["x86_64-linux"]),
            ProvisioningPoolSettings(
                name="second", provider="gha", template="runner", systems=["aarch64-linux"], idle_seconds=60.0
            ),
        ],
    )


async def test_each_pool_launches_and_ends_through_its_own_provider(world: _World, tmp_path: Path) -> None:
    settings = _two_providers(tmp_path)
    assert settings.providers == {"vivarium", "gha"}
    default, gha = _Provider(), _GhaProvider()
    provisioner = Provisioner(
        settings,
        [default, gha],
        world.records.provisioned,
        world.scheduler,
        world._remove,
        None,
        clock=lambda: world.now,
    )
    await world.wait_for("1")

    await provisioner.step()

    assert (default.launches, gha.launches) == (0, 1)
    [row] = await world.records.provisioned.live()
    assert (row.pool, row.provider) == ("second", "gha")
    [launched] = gha.machines_.values()
    assert await provisioner.join(JoinTicket.model_validate_json(gha.user_data[launched.provider_id]).token)
    await world.finish_all()
    await provisioner.step()
    world.now += 61
    await provisioner.step()
    assert (default.terminated, gha.terminated) == ([], [launched.provider_id])


async def test_a_row_of_a_provider_no_longer_configured_ends_without_a_call(world: _World) -> None:
    await world.records.provisioned.record_launch("gone-1", "gone", "ec2", "00" * 32, at_ms=1)
    await world.provisioner.reconcile()
    assert await world.records.provisioned.live() == []
    assert world.provider.terminated == []


def test_a_pool_whose_provider_has_no_settings_is_refused() -> None:
    with pytest.raises(ValueError, match="gha settings"):
        ProvisioningSettings(pools=[ProvisioningPoolSettings(name="p", provider="gha", template="t", systems=["x"])])


async def test_a_provisioner_without_a_pool_s_provider_is_refused(world: _World, tmp_path: Path) -> None:
    with pytest.raises(ValueError, match=r"no provider \['gha'\]"):
        Provisioner(
            _two_providers(tmp_path), [_Provider()], world.records.provisioned, world.scheduler, world._remove, None
        )
