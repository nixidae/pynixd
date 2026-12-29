"""The places a rule can name beside a pool: any other store too (`pool.only`), and named builders.
docs/design/rules.md, "Places", nixidae/nixidae#2410.

Each remote store here is free and builds what the local store builds, so a key that nobody reads shows as a build in the
wrong place.
"""

from __future__ import annotations

import dataclasses
import itertools
from typing import TYPE_CHECKING, Any

import anyio
import pytest

from nix_daemon_protocol.ids import LOCAL_STORE_ID, RequestId, StoreId
from pynixd import state as state_collector
from pynixd.build_queue import BuildQueue, QueuedBuild
from pynixd.config import LocalSocketStoreSpec, PynixdSettings, SSHSubprocessStoreSpec
from pynixd.goals.engine import GoalEngine
from pynixd.handover import Offer
from pynixd.instance import Server
from pynixd.placement import hands_off
from pynixd.provisioning.demand import wants
from pynixd.reach import ANYWHERE, Reach, RouteSource
from pynixd.routes import Route
from pynixd.serde import BasicDerivation, BuildDerivationRequest, BuildMode, BuildResultStatus
from pynixd.serde.auth import Role
from pynixd.session_builders import SessionBuilderError
from pynixd_store.store_path import StorePath
from tests._conftest.execution import request
from tests._conftest.placement import FakeStore
from tests.functional.mock_store import MockStore
from tests.unit.test_local_build_slots import _options
from tests.unit.test_pool_only import ONLY_BIG, SYSTEM, World

if TYPE_CHECKING:
    from collections.abc import Mapping

NEAR, FAR, CACHE, THEIRS = StoreId("near"), StoreId("far"), StoreId("cache"), StoreId("session-theirs")
ARM = "aarch64-linux"
RATHER_BIG = {"pool": {"name": "big", "only": False}}


class DialsIn(MockStore):
    reconnects_on_close = True


class Places(World):
    """A :class:`World` with the builders `near` and `far`, one that another client brought, and a cache."""

    def __init__(self) -> None:
        super().__init__()
        self.ctx.settings.stores = {
            str(name): SSHSubprocessStoreSpec(host="h", no_schedule=name == CACHE) for name in (NEAR, FAR, CACHE)
        }
        self.remotes = {name: self._add(name) for name in (NEAR, FAR, THEIRS)}
        self.remotes[THEIRS].session_only = True

    def _add(self, name: StoreId) -> MockStore:
        store = MockStore(name, feature_matrix={SYSTEM: set()})
        self.ctx.stores[name] = store  # type: ignore[index]  # the server's add, by hand
        self.scheduler.on_store_added(store)
        return store

    async def reach(self, answer: Mapping[str, Any], system: str = SYSTEM) -> Reach:
        return await self.scheduler.routed(Route.model_validate(answer), system, frozenset())

    async def send(
        self, name: str, reach: Reach | None, *, mode: BuildMode = BuildMode.NORMAL, **env: str
    ) -> QueuedBuild:
        """A build that a rule sends to *reach*, and one scheduling pass."""
        self._requests += 1
        build_id, _ = await self.scheduler.build_derivation(
            BuildDerivationRequest(
                drv_path=StorePath(f"/nix/store/{name:0>32}-{name}.drv"),
                derivation=BasicDerivation(platform=SYSTEM, builder="/bin/sh", env=env),
                build_mode=mode,
            ),
            from_goal_path=True,
            goal_request_id=RequestId(self._requests),
            options=_options(4),
            route=reach,
        )
        await self.scheduler.schedule()
        return self.scheduler.queue.by_id[build_id]

    def busy(self, *names: StoreId) -> None:
        for name in names:
            self.scheduler.stores[name].build_limit.limit = 0

    async def may_run_on(self, reach: Reach) -> set[StoreId]:
        """Where placement puts the build, when each store that it took before is full."""
        found: set[StoreId] = set()
        for number in itertools.count():
            before = len(self.placed)
            await self.send(f"n{number}", reach)
            if len(self.placed) == before:
                return found
            found.add(self.placed[-1])
            self.busy(self.placed[-1])
        return found


@pytest.fixture
def places() -> Places:
    return Places()


@pytest.mark.parametrize(
    ("answer", "stores"),
    [
        ({"builders": ["near"]}, {NEAR}),
        ({"builders": ["near", "far"]}, {NEAR, FAR}),
        ({"builders": ["near", "local"]}, {NEAR, LOCAL_STORE_ID}),
        ({"builders": ["local"]}, {LOCAL_STORE_ID}),
        ({"pool": {"name": "big"}}, {StoreId("provisioned-big-1")}),
        (RATHER_BIG, {StoreId("provisioned-big-1"), NEAR, FAR, LOCAL_STORE_ID}),
    ],
    ids=["one", "two", "one or here", "here", "pool", "rather the pool"],
)
async def test_a_build_runs_where_the_rule_says_and_nowhere_else(
    places: Places, answer: dict[str, Any], stores: set[StoreId]
) -> None:
    places.machine_joins()
    assert await places.may_run_on(await places.reach(answer)) == stores


async def test_without_a_rule_the_machine_of_the_pool_takes_none() -> None:
    """The control: the pool requires a feature that these builds lack."""
    places = Places()
    places.machine_joins()
    assert await places.may_run_on(ANYWHERE) == {NEAR, FAR, LOCAL_STORE_ID}


@pytest.mark.parametrize("name", ["nera", "cache", "session-theirs", "provisioned-big-1"])
async def test_a_name_that_is_no_builder_of_the_host_fails_before_the_inputs(places: Places, name: str) -> None:
    places.machine_joins()
    with pytest.raises(SessionBuilderError, match=rf"no builder '{name}' in its settings.*: far, local, near"):
        await places.reach({"builders": ["near", name]})


async def test_this_host_must_be_able_to_build_what_only_it_may_build(places: Places) -> None:
    with pytest.raises(SessionBuilderError, match=f"this host does not build for {ARM}"):
        await places.reach({"builders": ["local"]}, ARM)
    with pytest.raises(SessionBuilderError, match=f"builder 'near' or this host does not build for {ARM}"):
        await places.reach({"builders": ["local", "near"]}, ARM)
    del places.ctx.stores[NEAR]  # type: ignore[attr-defined]  # not connected yet
    places.scheduler.forget_store(NEAR)
    assert await places.reach({"builders": ["local", "near"]}, ARM) == Reach(frozenset({NEAR})), "it may come"
    here = places.scheduler.local_builder
    assert here is not None
    here.store.no_schedule = True
    with pytest.raises(SessionBuilderError, match="no builder 'local'"):
        await places.reach({"builders": ["local"]})


async def test_a_build_waits_for_a_builder_that_is_busy_or_down(places: Places) -> None:
    reach = await places.reach({"builders": ["near"]})
    places.busy(NEAR)
    build = await places.send("a", reach)
    assert places.placed == []
    assert not build.is_done
    assert wants([build], held={build.build_id}, now=1e9) == [], "no machine would take it"

    places.scheduler.stores[NEAR].build_limit.limit = 4
    await places.scheduler.schedule()
    assert places.placed == [NEAR]


async def test_a_builder_that_goes_away_for_good_fails_the_build_with_the_place(places: Places) -> None:
    reach = await places.reach({"builders": ["near"]})
    del places.ctx.stores[NEAR]  # type: ignore[attr-defined]  # the server's removal, by hand
    places.scheduler.forget_store(NEAR)
    build = await places.send("a", reach)
    assert build.is_done
    assert "It may only run on builder 'near'" in str(build.answer.result().result.error_msg)
    assert places.placed == []


async def test_a_check_builds_here_and_names_the_place_that_does_not_count(places: Places) -> None:
    build = await places.send("a", await places.reach({"builders": ["near"]}), mode=BuildMode.CHECK)
    assert places.placed == [LOCAL_STORE_ID]
    assert b"always builds here, not on builder 'near'" in build.log_bytes()


async def test_rather_the_pool_is_demand_only_after_the_wait_of_a_busy_store(places: Places) -> None:
    places.busy(NEAR, FAR, LOCAL_STORE_ID)
    build = await places.send("a", await places.reach(RATHER_BIG))
    assert build.build_id in places.scheduler.held_by_pressure
    [want] = wants([build], held={build.build_id}, now=build.enqueued_at + 5)
    assert (want.pools, want.held_for, want.waited) == (("big",), 5, None)

    first = places.machine_joins()
    await places.scheduler.schedule()
    assert places.placed == [first]


async def test_rather_the_pool_goes_on_without_it(places: Places) -> None:
    places.scheduler.launchable = lambda _build: False
    await places.send("a", await places.reach(RATHER_BIG))
    assert len(places.placed) == 1


async def test_rather_the_pool_keeps_a_build_that_prefers_this_host(places: Places) -> None:
    places.machine_joins()
    await places.send("a", await places.reach(RATHER_BIG), preferLocalBuild="1")
    assert places.placed == [LOCAL_STORE_ID]


@pytest.mark.parametrize(
    ("answer", "defers"),
    [(RATHER_BIG, False), ({"builders": ["local"]}, False), ({"builders": ["near"]}, True)],
    ids=str,
)
async def test_the_inputs_wait_only_for_a_build_that_never_runs_here(
    places: Places, answer: dict[str, Any], *, defers: bool
) -> None:
    places.scheduler.defers_inputs = True
    engine = GoalEngine(places.ctx, Role.ADMIN)
    reach = await places.reach(answer)
    assert await engine.builds_elsewhere(SYSTEM, set(), None, [], route=reach) is defers
    assert await engine.builds_elsewhere(ARM, set(), None, [], route=reach) is True, "this host never builds it"


def _rule(reach: Reach, name: str) -> Reach:
    return dataclasses.replace(reach, source=RouteSource.CLIENT, rule=name)


ON_NEAR = _rule(Reach(frozenset({NEAR}), not_here=True), "near")
HERE = _rule(Reach(frozenset()), "here")
RATHER = _rule(Reach(None, ("big",), share=True), "rather")
TIMED = _rule(Reach(frozenset(), ("big",), not_here=True, share=True, timeout=300), "timed")


@pytest.mark.parametrize(
    ("older", "younger", "counts", "line"),
    [
        (ON_NEAR, ANYWHERE, ANYWHERE, b"on any builder: that counts, and not builder 'near'"),
        (ANYWHERE, ON_NEAR, ANYWHERE, b"on any builder: that counts, and not builder 'near'"),
        (HERE, ON_NEAR, HERE, b"on this host: that counts, and not builder 'near'"),
        (TIMED, ON_NEAR, TIMED, b"on pool 'big': that counts, and not builder 'near'"),
        (ON_NEAR, TIMED, ON_NEAR, b"on builder 'near': that counts, and not pool 'big'"),
        (ANYWHERE, HERE, ANYWHERE, b"on any builder: that counts, and not this host"),
        (HERE, ANYWHERE, HERE, None),
        (TIMED, RATHER, RATHER, b"and not only on pool 'big': it may run here"),
        (RATHER, RATHER, RATHER, None),
    ],
)
async def test_two_clients(older: Reach, younger: Reach, counts: Reach, line: bytes | None) -> None:
    queue = BuildQueue()
    for number, reach in enumerate((older, younger)):
        build_id, _ = await queue.enqueue(
            request("x"), from_goal_path=True, goal_request_id=RequestId(number), reach=reach
        )
    build = queue.by_id[build_id]
    assert (build.builders, build.pools, build.not_here) == (counts.builders, counts.pools, counts.not_here)
    said = "\n".join(build.notices).encode()
    assert said == b"" if line is None else line in said


async def test_the_wait_for_a_machine_does_not_run_while_builders_of_another_client_count() -> None:
    queue = BuildQueue()
    build_id, _ = await queue.enqueue(request("x"), from_goal_path=True, goal_request_id=RequestId(1), reach=ON_NEAR)
    await queue.enqueue(request("x"), from_goal_path=True, goal_request_id=RequestId(2), reach=TIMED)
    build = queue.by_id[build_id]
    await anyio.sleep(0.01)
    assert build.waited(1e12) == 0
    assert not await queue.release_build(build_id, RequestId(2), only_waiting=True)

    await queue.release_build(build_id, RequestId(1))
    assert build.waited(1e12) > 0, "the control"


@pytest.mark.parametrize("answer", [{"builders": ["near"]}, {"builders": ["local"]}], ids=str)
async def test_a_process_that_is_replaced_builds_it_on_its_own_builders(places: Places, answer: dict[str, Any]) -> None:
    reach = _rule(await places.reach(answer), "r")
    places.busy(NEAR, FAR, LOCAL_STORE_ID)
    build = await places.send("a", reach)
    successor = FakeStore(StoreId("handover-successor"))
    assert not hands_off(successor, build, set())
    build.rule = None
    build.not_here = False
    assert hands_off(successor, build, set()), "the control: a session's builders do not travel today"
    build.rule = "r"
    places.scheduler.starts_no_machines = True
    for name in (NEAR, LOCAL_STORE_ID):
        places.scheduler.stores[name].build_limit.limit = 4
    await places.scheduler.schedule()
    assert len(places.placed) == 1


async def test_it_does_not_refuse_the_hand_over_and_frees_the_builders_that_dial_in() -> None:
    server = Server(settings=PynixdSettings(unix_path=None, stores={"local": LocalSocketStoreSpec(managed=False)}))
    scheduler = server.ctx.scheduler
    assert scheduler is not None
    await scheduler.queue.enqueue(request("x"), reach=ON_NEAR)
    assert await server.handover_refusal(Offer.of(server.settings)) is None

    dials_in = DialsIn("dials-in", feature_matrix={SYSTEM: set()})
    server.ctx.stores[dials_in.store_id] = dials_in  # type: ignore[index]  # the acceptor's add, by hand
    gone: list[StoreId] = []

    async def remove(store_id: StoreId, **_: object) -> None:
        gone.append(store_id)

    server.remove_store = remove  # type: ignore[method-assign, assignment]
    scheduler.handoff = FakeStore(StoreId("handover-successor"), systems={SYSTEM})  # type: ignore[assignment]
    await server._release_reverse_builders()  # noqa: SLF001 -- one step of the drain
    assert gone == [dials_in.store_id]

    gone.clear()
    not_for_the_successor = request("y")
    not_for_the_successor.derivation.platform = ARM
    await scheduler.queue.enqueue(not_for_the_successor)
    await server._release_reverse_builders()  # noqa: SLF001
    assert gone == [], "a build that stays and may use it keeps it"


async def test_a_process_that_is_replaced_does_not_wait_for_a_machine_that_only_a_pool_could_start(
    places: Places,
) -> None:
    """`only = false`, and no store but a machine of the pool can build it: the wait would be the whole drain."""
    for store in (*places.remotes.values(), places.ctx.stores[LOCAL_STORE_ID]):
        store.feature_matrix.clear()
    build = await places.send("a", await places.reach(RATHER_BIG))
    places.scheduler.starts_no_machines = True
    await places.scheduler.schedule()
    assert not build.is_done, "the successor may still take it"
    places.scheduler.handoff = FakeStore(StoreId("handover-successor"), systems=set())  # type: ignore[assignment]
    await places.scheduler.schedule()
    result = build.answer.result().result
    assert result.status == BuildResultStatus.TRANSIENT_FAILURE
    assert "ask for it again" in str(result.error_msg)


async def test_a_machine_fault_during_a_hand_over_sends_the_build_to_the_successor(places: Places) -> None:
    """The one store here that builds it failed, and this process starts no machine."""
    build = await places.send("a", None)
    placer = places.scheduler.placer
    places.scheduler.starts_no_machines = True
    places.scheduler.handoff = FakeStore(StoreId("handover-successor"))  # type: ignore[assignment]
    assert placer.builder_may_come(build, set())
    build.not_here = True
    assert not placer.builder_may_come(build, set()), "the control: the successor does not take this one"


async def test_a_check_of_a_build_for_a_pool_goes_to_the_successor(places: Places) -> None:
    reach = _rule(await places.reach({"pool": {"name": "big"}}), "r")
    build = await places.send("a", reach, mode=BuildMode.CHECK)
    assert hands_off(FakeStore(StoreId("handover-successor"), builds_here=True), build, set())


async def test_the_state_names_the_builders(places: Places) -> None:
    places.busy(NEAR)
    await places.send("a", await places.reach({"builders": ["near"]}))
    builds = state_collector.collect(places.ctx, ["builds"]).builds
    assert builds is not None
    assert [(row.not_here, row.pools, row.builders) for row in builds] == [(True, [], ["near"])]


def test_only_big_is_still_only_big() -> None:
    assert ONLY_BIG.words() == "pool 'big'"
    assert RATHER.words() == "pool 'big' or any other builder"
