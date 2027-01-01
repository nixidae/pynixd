"""Builds that only a machine of a pool may take: `pynixd-pool-only`, and what several requests agree on.
docs/design/build-routes.md, nixidae/nixidae#2410.

The local store here builds everything the pool does, and is free. So each build that waits, waits for the pool.
"""

from __future__ import annotations

import dataclasses
import functools
from typing import TYPE_CHECKING

import anyio
import pytest
from hypothesis import given, settings as hypothesis_settings, strategies as st

from nix_daemon_protocol.ids import LOCAL_STORE_ID, RequestId, StoreId
from pynixd import state as state_collector
from pynixd.ahead import AheadKind, Tally
from pynixd.build_queue import BuildQueue, QueuedBuild
from pynixd.command_options import PynixdOption, parse_command
from pynixd.config import (
    LocalSocketStoreSpec,
    ProvisioningPoolSettings,
    ProvisioningSettings,
    PynixdSettings,
)
from pynixd.connection import ClientConn
from pynixd.context import PynixdContext
from pynixd.handover import Offer
from pynixd.instance import Server
from pynixd.placement import hands_off
from pynixd.provisioning.decide import Pool, Want
from pynixd.provisioning.demand import backlogs, launchable, wants
from pynixd.reach import Reach, agreed
from pynixd.scheduler import Scheduler
from pynixd.serde import (
    BasicDerivation,
    BuildDerivationRequest,
    BuildDerivationResponse,
    BuildMode,
    BuildResult,
    BuildResultStatus,
)
from pynixd.serde.auth import Role
from pynixd.session_builders import SessionBuilderError, SessionBuilders
from pynixd.wire import BytesWriter
from pynixd_store.store_path import StorePath
from tests._conftest.execution import fake_executor, request
from tests._conftest.placement import FakeStore
from tests.functional.mock_store import MockStore
from tests.unit.test_local_build_slots import _options

if TYPE_CHECKING:
    from collections.abc import Mapping

    from pynixd.builders import Builder

SYSTEM = "x86_64-linux"
BIG = Pool("big", frozenset({SYSTEM}), features=frozenset({"aws"}), mandatory_features=frozenset({"aws"}))
BIG_NAME = ("big",)
ONLY_BIG = Reach(frozenset(), BIG_NAME, not_here=True)


async def _refuses(*_args: object) -> bool:
    return False


async def _nothing(*_args: object) -> None:
    return None


async def _no_builders() -> list[frozenset[StoreId] | None]:
    return []


POOL, POOL_ONLY = PynixdOption.POOL, PynixdOption.POOL_ONLY
ONLY: Mapping[PynixdOption, str] = {POOL: "big", POOL_ONLY: "true"}


class World:
    def __init__(self) -> None:
        settings = PynixdSettings(
            provisioning=ProvisioningSettings(
                pools=[ProvisioningPoolSettings(name="big", template="t", systems=[SYSTEM])]
            )
        )
        local = MockStore("local", feature_matrix={SYSTEM: set()})
        self.ctx = PynixdContext(settings=settings, _stores={LOCAL_STORE_ID: local})
        self.ctx.scheduler = self.scheduler = Scheduler(self.ctx)
        self.ctx.session_builders = SessionBuilders(
            settings, "/bin/nix", _refuses, _nothing, list, _no_builders, spawn=_nothing
        )
        self.scheduler.launchable = functools.partial(launchable, (BIG,))
        self.placed: list[StoreId] = []
        self.scheduler.placer.spawn = self._spawn
        self._requests = 0

    def _spawn(self, build: QueuedBuild, store: Builder) -> None:
        del build
        self.placed.append(store.store_id)

    def machine_joins(self) -> StoreId:
        store = MockStore("provisioned-big-1", feature_matrix={SYSTEM: {"aws"}})
        store.pool, store.mandatory_features = "big", frozenset({"aws"})
        self.ctx.stores[store.store_id] = store  # type: ignore[index]  # the acceptor's add, by hand
        self.scheduler.on_store_added(store)
        return store.store_id

    async def build(
        self,
        name: str = "x",
        *,
        mode: BuildMode = BuildMode.NORMAL,
        env: dict[str, str] | None = None,
        max_jobs: int = 4,
        options: Mapping[PynixdOption, str] = ONLY,
    ) -> QueuedBuild:
        """A client's build with the pynixd *options*, and one scheduling pass."""
        client = ClientConn(BytesWriter("client"))
        client.pynixd_options = dict(options)
        self._requests += 1
        build_id, _ = await self.scheduler.build_derivation(
            BuildDerivationRequest(
                drv_path=StorePath(f"/nix/store/{name:0>32}-{name}.drv"),
                derivation=BasicDerivation(platform=SYSTEM, builder="/bin/sh", env=env or {}),
                build_mode=mode,
            ),
            from_goal_path=True,
            goal_request_id=RequestId(self._requests),
            options=_options(max_jobs),
            askers=[client],
        )
        await self.scheduler.schedule()
        return self.scheduler.queue.by_id[build_id]

    def waiting(self) -> list[Want]:
        no_candidate = self.scheduler.no_candidate
        return wants(build for build in self.scheduler.queue.queue if build.build_id in no_candidate)


@pytest.fixture
def world() -> World:
    return World()


@pytest.mark.parametrize("env", [{}, {"preferLocalBuild": "1"}], ids=["ordinary", "prefer-local"])
@pytest.mark.parametrize("max_jobs", [4, 0])
async def test_a_build_for_the_pool_only_waits_for_a_machine_beside_a_free_local_store(
    world: World, env: dict[str, str], max_jobs: int
) -> None:
    build = await world.build(env=env, max_jobs=max_jobs)
    assert world.placed == []
    assert not build.is_done
    assert [dataclasses.replace(want, waited=None) for want in world.waiting()] == [Want(SYSTEM, pools=("big",))]

    machine = world.machine_joins()
    await world.scheduler.schedule()
    assert world.placed == [machine]


@pytest.mark.parametrize("options", [{POOL: "big"}, {**ONLY, POOL_ONLY: "false"}, {}])
async def test_without_the_option_the_free_local_store_takes_the_build(
    world: World, options: dict[PynixdOption, str]
) -> None:
    await world.build(options=options)
    assert world.placed == [LOCAL_STORE_ID]


async def test_the_option_needs_a_pool_and_a_boolean(world: World) -> None:
    with pytest.raises(SessionBuilderError, match="'pynixd-pool-only' needs a pool"):
        await world.build(options={POOL_ONLY: "true"})
    with pytest.raises(ValueError, match="'pynixd-pool-only' has invalid value 'big'"):
        await world.build(options={POOL: "big", POOL_ONLY: "big"})


def test_an_untrusted_client_may_not_set_it() -> None:
    parsed = parse_command("nix-daemon --option pynixd-pool-only true --stdio", Role.USER)
    assert parsed.options == {}
    assert "restricted setting" in parsed.warnings[0]


@pytest.mark.parametrize("mode", [BuildMode.CHECK, BuildMode.REPAIR])
async def test_a_check_or_a_repair_builds_here_and_says_so(world: World, mode: BuildMode) -> None:
    build = await world.build(mode=mode)
    assert world.placed == [LOCAL_STORE_ID]
    assert b"always builds here" in build.log_bytes()


async def test_a_build_whose_pool_can_take_it_no_more_fails(world: World) -> None:
    """It would otherwise wait for a machine that nobody launches, or build here."""
    build = await world.build()
    world.scheduler.launchable = lambda _build: False
    await world.scheduler.schedule()
    assert build.is_done
    assert "only run on pool 'big'" in str(build.answer.result().result.error_msg)
    assert world.placed == []


async def test_a_machine_fault_does_not_send_it_here() -> None:
    queue = BuildQueue()
    build_id, _ = await queue.enqueue(request("x"), reach=ONLY_BIG)
    build = queue.by_id[build_id]
    machine = FakeStore(StoreId("provisioned-big-1"), pool="big")
    executor = fake_executor(queue, {LOCAL_STORE_ID: FakeStore(LOCAL_STORE_ID), machine.store_id: machine})
    fault = BuildDerivationResponse(result=BuildResult(status=int(BuildResultStatus.TRANSIENT_FAILURE)))
    assert executor.retryable_elsewhere(build, machine, fault) is None
    build.not_here = False
    assert executor.retryable_elsewhere(build, machine, fault) == "transient_failure", "the control"


def test_a_build_that_prefers_the_local_store_pays_for_its_pool_ahead_of_the_queue() -> None:
    kind = AheadKind(
        SYSTEM, frozenset(), BuildMode.NORMAL, build_local=True, builders=frozenset(), pools=BIG_NAME, not_here=True
    )
    assert backlogs([BIG], [], {kind: Tally(1, 600.0, 0)}, {})["big"].known_seconds == 600


async def test_a_busy_machine_of_the_pool_makes_it_count_at_once(world: World) -> None:
    """`pressure_wait` is for a build that another store may take soon. No other store takes this one."""
    build = await world.build()
    now = build.enqueued_at + 5
    assert wants([build], held={build.build_id}, now=now) == [Want(SYSTEM, pools=BIG_NAME, held_for=None, waited=5)]
    build.not_here = False
    assert wants([build], held={build.build_id}, now=1e9)[0].held_for is not None, "the control"


async def test_another_client_that_wants_the_build_without_the_pool_gets_it_here(world: World) -> None:
    first = await world.build()
    assert world.placed == []

    joined = await world.build(options={})

    assert joined is first
    assert world.placed == [LOCAL_STORE_ID]
    assert b"another client wants this build too, and not only on pool 'big'" in first.log_bytes()


async def test_a_client_that_joins_a_build_which_may_run_here_reads_that(world: World) -> None:
    """It asked for the pool only. Also when the build runs already: nothing else tells it."""
    first = await world.build(options={})
    assert world.placed == [LOCAL_STORE_ID]
    first.worker = anyio.CancelScope()
    await world.build()
    line = b"another client wants this build too, and not only on pool 'big'"
    assert first.log_bytes().count(line) == 1
    await world.scheduler.schedule()
    assert first.log_bytes().count(line) == 1


async def test_a_client_that_joined_and_left_before_the_next_pass_leaves_no_line(world: World) -> None:
    first = await world.build()
    queue = world.scheduler.queue
    await queue.enqueue(first.request, from_goal_path=True, goal_request_id=RequestId(99), options=_options(4))
    world.scheduler.trigger_event = anyio.Event()
    await queue.release_build(first.build_id, RequestId(99))
    assert world.scheduler.trigger_event.is_set(), "no pass looks at the build that waits for its pool again"
    await world.scheduler.schedule()
    assert b"another client" not in first.log_bytes()


async def test_a_builder_stays_open_for_a_build_that_its_client_left_to_another() -> None:
    """`SessionBuilders.reap` closed the store under the build when only the other client was left."""
    server = Server(settings=PynixdSettings(unix_path=None, stores={"local": LocalSocketStoreSpec(managed=False)}))
    scheduler = server.ctx.scheduler
    assert scheduler is not None
    mine = StoreId("mine")
    build_id, _ = await scheduler.queue.enqueue(
        request("x"), from_goal_path=True, goal_request_id=RequestId(1), reach=Reach(frozenset({mine}))
    )
    await scheduler.queue.enqueue(request("x"), from_goal_path=True, goal_request_id=RequestId(2))
    scheduler.queue.by_id[build_id].assigned_store_id = mine
    await scheduler.queue.release_request(RequestId(1))
    assert frozenset({mine}) in await server._pending_builders()


async def test_it_waits_for_the_pool_again_when_the_other_client_leaves(world: World) -> None:
    first = await world.build()
    await world.scheduler.queue.enqueue(
        first.request, from_goal_path=True, goal_request_id=RequestId(99), options=_options(4)
    )
    assert not first.not_here
    await world.scheduler.queue.release_build(first.build_id, RequestId(99))
    assert first.not_here
    await world.scheduler.schedule()
    assert world.placed == []


OPEN = Reach()
WISHES = st.sampled_from([OPEN, ONLY_BIG, Reach(frozenset(), ("small",), not_here=True), Reach(frozenset())])


@hypothesis_settings(derandomize=True, max_examples=200, deadline=None)
@given(wishes=st.lists(WISHES, min_size=1, max_size=5))
def test_requests_agree_on_a_pool_only_when_each_asks_for_one(wishes: list[Reach]) -> None:
    result = agreed(wishes)
    assert result.not_here == all(wish.not_here for wish in wishes)
    assert result in wishes
    assert result == next(wish for wish in wishes if wish.not_here == result.not_here), "the oldest decides"


JOIN, LEAVE, RETRY = "join", "leave", "retry"
STEPS = st.lists(
    st.tuples(st.sampled_from([JOIN, LEAVE, RETRY]), st.integers(1, 4), st.sampled_from([OPEN, ONLY_BIG])), max_size=14
)


@hypothesis_settings(derandomize=True, max_examples=200, deadline=None)
@given(steps=STEPS)
async def test_no_client_waits_for_a_machine_that_it_did_not_ask_for(
    steps: list[tuple[str, int, Reach]],
) -> None:
    """Requests join and leave, and the build comes back to the queue, in any order."""
    queue = BuildQueue()
    drv = request("x")
    build_id, _ = await queue.enqueue(drv, from_goal_path=True, goal_request_id=RequestId(0), reach=ONLY_BIG)
    build = queue.by_id[build_id]
    held: dict[int, Reach] = {0: ONLY_BIG}
    for step, number, reach in steps:
        if step == JOIN and number not in held:
            await queue.enqueue(drv, from_goal_path=True, goal_request_id=RequestId(number), reach=reach)
            held[number] = reach
        elif step == LEAVE and number in held:
            await queue.release_build(build_id, RequestId(number))
            del held[number]
        elif step == RETRY:
            build.reset_for_disruption()
        assert build.not_here == all(wish.not_here for wish in held.values())


async def test_a_request_that_gave_up_decides_nothing() -> None:
    """Without `--keep-going` a request ends at its first failure, and lets go of its builds only later."""
    queue = BuildQueue()
    shared, _ = await queue.enqueue(request("x"), from_goal_path=True, goal_request_id=RequestId(1), reach=ONLY_BIG)
    stops = _options(4)
    stops.keep_going = False
    await queue.enqueue(request("x"), from_goal_path=True, goal_request_id=RequestId(2), options=stops)
    other, _ = await queue.enqueue(request("y"), from_goal_path=True, goal_request_id=RequestId(2), options=stops)
    assert not queue.by_id[shared].not_here

    await queue.fail(other, "it fails")

    assert queue.by_id[shared].not_here


async def test_builds_that_are_no_goals_count_as_one_wish() -> None:
    queue = BuildQueue()
    build_id, _ = await queue.enqueue(request("x"), reach=ONLY_BIG)
    build = queue.by_id[build_id]
    assert build.not_here
    await queue.enqueue(request("x"), reach=OPEN)
    assert not build.not_here
    await queue.enqueue(request("x"), reach=ONLY_BIG)
    assert not build.not_here


async def test_the_state_names_the_pool(world: World) -> None:
    await world.build()
    builds = state_collector.collect(world.ctx, ["builds"]).builds
    assert builds is not None
    assert [(row.not_here, row.pools, row.waits_for) for row in builds] == [(True, ["big"], "no_store")]


async def test_it_is_not_handed_to_a_successor(world: World) -> None:
    build = await world.build()
    successor = FakeStore(StoreId("handover-successor"))
    assert not hands_off(successor, build, set())
    build.not_here = False
    assert hands_off(successor, build, set()), "the control"


async def test_a_process_that_drains_fails_it_as_transient(world: World) -> None:
    """The old process starts no machine, so the build would wait for the drain limit."""
    build = await world.build()
    world.scheduler.starts_no_machines = True
    await world.scheduler.schedule()
    result = build.answer.result().result
    assert result.status == BuildResultStatus.TRANSIENT_FAILURE
    assert "ask for it again" in str(result.error_msg)


async def test_a_build_that_waits_for_a_pool_refuses_the_hand_over() -> None:
    server = Server(settings=PynixdSettings(unix_path=None, stores={"local": LocalSocketStoreSpec(managed=False)}))
    scheduler = server.ctx.scheduler
    assert scheduler is not None
    offer = Offer.of(server.settings)
    await scheduler.queue.enqueue(request("plain"))
    assert await server.handover_refusal(offer) is None
    await scheduler.queue.enqueue(request("x"), reach=ONLY_BIG)
    refusal = await server.handover_refusal(offer)
    assert refusal is not None
    assert refusal.startswith("1 builds wait for a machine of a pool")
