"""A build that names several pools: which one starts a machine for it, and that no two do.
docs/design/rules.md, "Places", nixidae/nixidae#2410."""

from __future__ import annotations

import dataclasses
import os
import random
from collections import Counter
from typing import TYPE_CHECKING

import pytest

from nix_daemon_protocol.ids import LOCAL_STORE_ID, RequestId, StoreId
from pynixd.config import ProvisioningPoolSettings, ProvisioningSettings, PynixdSettings
from pynixd.context import PynixdContext
from pynixd.provisioning.decide import Held, InstanceState, Pool, Want, attribute, choices, claiming_pool, decide
from pynixd.provisioning.provider import Machine, NoCapacity, ProviderError
from pynixd.provisioning.provisioner import Provisioner
from pynixd.reach import Reach
from pynixd.routes import Route
from pynixd.scheduler import Scheduler
from pynixd.serde import BasicDerivation, BuildDerivationRequest, BuildMode
from pynixd.session_builders import SessionBuilderError, SessionBuilders
from pynixd_store.build_stats import StoreEstimate
from pynixd_store.create_store import open_local_store
from pynixd_store.instance_state import InstanceState as Records
from pynixd_store.local_store_db import LocalStoreDB
from pynixd_store.store_layout import StoreLayout
from pynixd_store.store_path import StorePath
from tests.functional.mock_store import MockStore
from tests.unit.test_local_build_slots import _options
from tests.unit.test_pool_only import _no_builders, _nothing, _refuses
from tests.unit.test_provisioner import _Provider

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Mapping, Sequence
    from pathlib import Path

    from pynixd.build_queue import QueuedBuild

ARM = "aarch64-linux"
A = Pool("a", frozenset({ARM}), max_instances=1, launch_timeout=100, pressure_wait=60)
B = dataclasses.replace(A, name="b")
A_THEN_B, B_THEN_A = Want(ARM, pools=("a", "b")), Want(ARM, pools=("b", "a"))
ONLY_A = Want(ARM, pools=("a",))


def _machine(pool: str, *, builds: int = 0, **changes: object) -> Held:
    machine = Held(f"{pool}1", pool, InstanceState.RUNNING, launched_at=0, builds=builds, store_id=StoreId(f"{pool}1"))
    return dataclasses.replace(machine, **changes)  # type: ignore[arg-type]  # the fields of the test's own calls


def _boots(pool: str, launched_at: float = 0) -> Held:
    return Held(f"{pool}2", pool, InstanceState.PENDING, launched_at=launched_at)


@pytest.mark.parametrize(
    ("want", "held", "cooling", "pool"),
    [
        (A_THEN_B, [], (), "a"),
        (B_THEN_A, [], (), "b"),
        (A_THEN_B, [_machine("a", builds=1)], (), "b"),
        (A_THEN_B, [], ("a",), "b"),
        (A_THEN_B, [_boots("b")], (), "b"),
        (A_THEN_B, [_boots("a"), _boots("b")], (), "a"),
        (A_THEN_B, [_machine("a", builds=1), _machine("b", builds=1)], (), "a"),
        (A_THEN_B, [], ("a", "b"), "a"),
        (A_THEN_B, [_machine("a", builds=1, notice=9.0)], (), "a"),
        (A_THEN_B, [_machine("a", retiring=True)], (), "a"),
        (A_THEN_B, [_boots("a", launched_at=-101)], (), "a"),
        (dataclasses.replace(A_THEN_B, gave_up=frozenset({StoreId("a1")})), [_machine("a")], (), "b"),
        (dataclasses.replace(A_THEN_B, waited=5.0), [_machine("a", builds=1, guests=1)], (), "a"),
        (dataclasses.replace(A_THEN_B, waited=65.0), [_machine("a", builds=1, guests=1)], (), "b"),
        (Want(ARM), [_machine("a", builds=1)], ("a",), "a"),
        (Want("riscv64-linux", pools=("a", "b")), [], (), None),
    ],
    ids=[
        "the first choice",
        "its order and not that of the settings",
        "the first is full",
        "the first is in its back-off",
        "the second boots one already",
        "both boot one",
        "both are full",
        "both are in their back-off",
        "the machine of the first goes away",
        "the machine of the first retires",
        "the machine of the first is overdue",
        "it gave up on the machine of the first",
        "a guest has the slot, for now",
        "a guest has the slot for too long",
        "a build that names no pool has one choice",
        "no pool builds it",
    ],
)
def test_the_pool_that_a_build_counts_against(
    want: Want, held: list[Held], cooling: tuple[str, ...], pool: str | None
) -> None:
    assert attribute([A, B], [want], held, 0.0, frozenset(cooling)) == ({} if pool is None else {pool: 1})


@pytest.mark.parametrize(
    ("waiting", "held", "launch"),
    [
        ([A_THEN_B, A_THEN_B], [], {"a": 1, "b": 1}),
        ([A_THEN_B, A_THEN_B], [_boots("a")], {"b": 1}),
        ([A_THEN_B, ONLY_A], [], {"a": 1, "b": 1}),
        ([A_THEN_B, ONLY_A], [_boots("a")], {"b": 1}),
        ([A_THEN_B, A_THEN_B], [_boots("a"), _boots("b")], {}),
    ],
    ids=["one launch each", "one slot for two", "no choice goes first", "no choice takes the slot", "enough boot"],
)
def test_two_builds_never_count_on_one_slot(waiting: list[Want], held: list[Held], launch: dict[str, int]) -> None:
    for order in (waiting, waiting[::-1]):
        assert decide([A, B], order, held, now=0).launch == launch


def test_a_build_that_wants_a_machine_alone_needs_all_its_slots() -> None:
    wide, other = dataclasses.replace(A, slots=4), dataclasses.replace(B, slots=4)
    alone = dataclasses.replace(A_THEN_B, alone=True)
    held = [_machine("a", builds=1)]
    assert decide([wide, other], [alone], held, now=0).launch == {"b": 1}
    assert decide([wide, other], [A_THEN_B], held, now=0).launch == {}, "the control"
    assert decide([wide, other], [A_THEN_B, alone], [], now=0).launch == {"a": 1, "b": 1}


def test_a_free_machine_of_any_choice_claims_before_a_boot_of_the_first() -> None:
    weighted = [dataclasses.replace(pool, claim_weight=1.0, boot_seconds=60) for pool in (A, B)]
    assert claiming_pool(weighted, A_THEN_B, 600, {}, {}, set(), {"b"}) == "b"
    assert claiming_pool(weighted, A_THEN_B, 600, {}, {}, set(), set()) == "a", "the control"
    assert claiming_pool(weighted, A_THEN_B, 600, {}, {}, {"a"}, set()) == "b", "the first is in its back-off"
    assert claiming_pool(weighted, A_THEN_B, 600, {}, {"a": 1}, set(), set()) == "b", "the first is full"
    assert claiming_pool(weighted, Want(ARM), 600, {}, {}, {"a"}, set()) is None, "a build that names no pool"


def _matched(builds: Sequence[Want], machines: Sequence[str]) -> int:
    """How many of *builds* can have a machine each, by augmenting paths: nothing of the code under test."""
    owner: dict[int, int] = {}

    def place(build: int, seen: set[int]) -> bool:
        for index, pool in enumerate(machines):
            if pool in builds[build].pools and index not in seen:
                seen.add(index)
                if index not in owner or place(owner[index], seen):
                    owner[index] = build
                    return True
        return False

    return sum(place(build, set()) for build in range(len(builds)))


@pytest.mark.parametrize("seed", range(40))
def test_any_order_of_events_starts_no_machine_too_many_and_leaves_no_build(seed: int) -> None:
    """Builds come and end, launches fail, machines boot, join and end. After each step: the machines that boot are no
    more than the builds that no other machine takes, and a build that has none has no pool that could start one."""
    rng = random.Random(seed)
    pools = [dataclasses.replace(pool, max_instances=rng.choice([1, 2, 3])) for pool in (A, B)]
    limit = {pool.name: pool.max_instances for pool in pools}
    waiting: list[Want] = []
    held: dict[str, Held] = {}
    until = dict.fromkeys(limit, 0.0)
    now, number = 0.0, 0
    for _ in range(120):
        now += rng.choice([0, 1, 31])
        match rng.choice(["build", "build", "join", "end", "done"]):
            case "build":
                waiting.append(rng.choice([A_THEN_B, B_THEN_A, ONLY_A, Want(ARM, pools=("b",))]))
            case "join" if booting := [one for one in held.values() if one.state is InstanceState.PENDING]:
                one = rng.choice(booting)
                held[one.id] = dataclasses.replace(one, state=InstanceState.RUNNING, idle_since=now)
            case "end" if held:
                del held[rng.choice(sorted(held))]
            case "done" if busy := [one for one in held.values() if one.builds]:
                one = rng.choice(busy)
                held[one.id] = dataclasses.replace(one, builds=0, idle_since=now)
            case _:
                pass
        for one in [one for one in held.values() if one.state is InstanceState.RUNNING and not one.builds]:
            taken = next((want for want in waiting if one.pool in want.pools), None)
            if taken is not None:
                waiting.remove(taken)
                held[one.id] = dataclasses.replace(one, builds=1, idle_since=None)
        fails = {pool for pool in limit if rng.random() < 0.3}
        for _again in range(3):  # A launch that fails runs the next step at once.
            cooling = {pool for pool, end in until.items() if end > now}
            decision = decide(pools, waiting, list(held.values()), now, cooling=cooling)
            for ended in decision.terminate:
                del held[ended]
            free = [one.pool for one in held.values() if not one.builds]
            launch = {pool: count for pool, count in decision.launch.items() if pool not in cooling}
            assert sum(launch.values()) <= len(waiting) - _matched(waiting, free), "a machine too many"
            failed = False
            for pool, count in launch.items():
                if pool in fails:
                    until[pool], failed = now + 30, True
                    continue
                for _ in range(count):
                    number += 1
                    held[f"m{number}"] = Held(f"m{number}", pool, InstanceState.PENDING, launched_at=now)
            if not failed:
                break
        free = [one.pool for one in held.values() if not one.builds]
        have = Counter(one.pool for one in held.values())
        could = [pool for pool in limit if until[pool] <= now and have[pool] < limit[pool]]
        assert _matched(waiting, [*free, *could]) == _matched(waiting, free), (
            "a build waits, and a pool could start one"
        )
    assert number, "nothing happened"


class _Clouds(_Provider):
    """One template for each pool, some of which have no machine to give."""

    def __init__(self) -> None:
        super().__init__()
        self.none_in: set[str] = set()
        self.asked: list[str] = []
        self.on_refusal = lambda: None

    async def launch(self, template: str, tags: Mapping[str, str], user_data: str) -> Machine:
        self.asked.append(template)
        if template in self.none_in:
            self.on_refusal()
            raise self.refusal
        return await super().launch(template, tags, user_data)


class World:
    def __init__(self, db: LocalStoreDB, claim_weight: float | None) -> None:
        self.now = 1000.0
        self.clouds = _Clouds()
        provisioning = ProvisioningSettings(
            owner="controller",
            acceptor_host="10.0.0.1",
            heartbeat=30.0,
            pools=[
                ProvisioningPoolSettings(
                    name=name,
                    template=name,
                    systems=[ARM],
                    max_instances=1,
                    claim_weight=claim_weight,
                    boot_seconds=30.0,
                    launch_timeout=600.0,
                )
                for name in ("a", "b")
            ],
        )
        settings = PynixdSettings(provisioning=provisioning)
        local = MockStore("local", feature_matrix={"x86_64-linux": set()})
        self.ctx = PynixdContext(settings=settings, _stores={LOCAL_STORE_ID: local})
        self.ctx.scheduler = self.scheduler = Scheduler(self.ctx)
        self.ctx.session_builders = SessionBuilders(
            settings, "/bin/nix", _refuses, _nothing, list, _no_builders, spawn=_nothing
        )
        self.provisioner = Provisioner(
            provisioning,
            [self.clouds],
            Records(db).provisioned,
            self.scheduler,
            self._remove,
            controller_key="ssh-ed25519 AAAA controller",
            clock=lambda: self.now,
        )
        self.provisioner.attach()

    async def _remove(self, store_id: StoreId, _drain_timeout: float) -> None:
        del store_id

    async def want(
        self, name: str = "x", seconds: float = 6000, pool: Mapping[str, object] | None = None
    ) -> QueuedBuild:
        answer = {"pool": pool or {"name": "b", "next": ["a"]}}
        reach = await self.scheduler.routed(Route.model_validate(answer), ARM, frozenset())
        request = BuildDerivationRequest(
            drv_path=StorePath(f"/nix/store/{name:0>32}-{name}.drv"),
            derivation=BasicDerivation(platform=ARM, builder="", env={}),
            build_mode=BuildMode.NORMAL,
        )
        build_id, _ = await self.scheduler.queue.enqueue(
            request, from_goal_path=True, goal_request_id=RequestId(7), options=_options(4), reach=reach
        )
        build = self.scheduler.queue.by_id[build_id]
        build.estimates[LOCAL_STORE_ID] = StoreEstimate(build_ms=int(seconds * 1000))
        await self.scheduler.schedule()
        return build


@pytest.fixture(params=[None, 1.0], ids=["no weight", "a claim weight"])
async def world(tmp_path: Path, request: pytest.FixtureRequest) -> AsyncIterator[World]:
    layout = StoreLayout.chroot(tmp_path)
    os.close(open_local_store(layout, {}, "2.35.0"))
    async with await LocalStoreDB.open(layout) as db:
        yield World(db, request.param)


@pytest.mark.parametrize("slow", [0, 65], ids=["refused at once", "after a minute"])
@pytest.mark.parametrize("error", [NoCapacity("full"), ProviderError("no")], ids=["no capacity", "failed"])
async def test_the_next_pool_starts_one_machine_and_the_first_none_later(
    world: World, slow: float, error: ProviderError
) -> None:
    """The first choice is `b`, which is the second in the settings."""
    clouds = world.clouds
    clouds.none_in = {"b"}
    clouds.refusal = error

    def takes_long() -> None:
        world.now += slow

    clouds.on_refusal = takes_long
    build = await world.want()
    await world.provisioner.step()
    assert clouds.asked == ["b"]
    await world.provisioner.step()
    assert clouds.asked == ["b", "a"]

    clouds.none_in = set()
    for _ in range(6):
        world.now += 31
        await world.scheduler.schedule()
        await world.provisioner.step()
    assert clouds.asked == ["b", "a"], "b starts one beside the one that boots"
    said = build.log_bytes()
    assert said.index(b"pool 'b'") < said.index(b"pool 'a'")
    assert said.count(b"pool 'b'") <= 2, "it hears of one and the other in turn"


async def test_when_neither_has_one_both_are_asked_again_after_a_pause(world: World) -> None:
    world.clouds.none_in = {"a", "b"}
    build = await world.want()
    for _ in range(10):
        await world.provisioner.step()
    assert world.clouds.asked == ["b", "a"]
    said = build.log_bytes()
    assert said.count(b"has none free now") == 2, "one line for each pool"
    world.now += 31
    for _ in range(10):
        await world.provisioner.step()
    assert world.clouds.asked == ["b", "a", "b", "a"]
    assert build.log_bytes() == said, "the client reads the same two lines in turns"


async def test_rather_the_pool_rents_after_the_wait_and_not_before(world: World) -> None:
    """`only = false`, and the one other store that can build it is full."""
    local = world.ctx.stores[LOCAL_STORE_ID]
    local.feature_matrix[ARM] = set()
    world.scheduler.stores[LOCAL_STORE_ID].build_limit.limit = 0
    build = await world.want("y", 1, {"name": "a", "only": False})
    build.expected_duration = 1000  # a pool with a weight starts a machine for a long backlog at once
    await world.provisioner.step()
    assert world.clouds.asked == []
    build.enqueued_at -= 61
    await world.provisioner.step()
    assert world.clouds.asked == ["a"]


async def test_a_failed_launch_wakes_the_provisioner(world: World) -> None:
    """The next pool is asked at once, and not after the heartbeat."""
    world.clouds.none_in = {"b"}
    await world.want()
    world.scheduler.trigger_event = type(world.scheduler.trigger_event)()
    await world.provisioner.step()
    assert world.scheduler.trigger_event.is_set()


async def test_the_order_of_a_rule_and_of_a_session(world: World) -> None:
    async def reach(**pool: object) -> Reach:
        return await world.scheduler.routed(Route.model_validate({"pool": pool}), ARM, frozenset())

    assert (await reach(name="b", next=["a", "b"])).pools == ("b", "a")
    assert (await reach(name="b", next=["a"])).words() == "pool 'b', else pool 'a'"
    with pytest.raises(SessionBuilderError, match="no provisioning pool 'c'"):
        await reach(name="b", next=["c"])
    session = world.ctx.session_builders
    assert session is not None
    assert session.named_pools(["b", "a"]) == ("a", "b"), "a session keeps the order of the settings"
    target = await session.stores_for("pynixd-pool://b ; pynixd-pool://a")
    assert target is not None
    assert target.pools == ("a", "b")


def test_choices_leave_out_a_pool_that_cannot_build_it() -> None:
    x86 = dataclasses.replace(A, name="x", systems=frozenset({"x86_64-linux"}))
    assert [pool.name for pool in choices([A, B, x86], Want(ARM, pools=("x", "b", "a")))] == ["b", "a"]
