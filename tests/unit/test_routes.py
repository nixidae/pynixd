"""A client's rule that sends single builds to a pool: the facts, the answer, the limits. docs/design/build-routes.md,
nixidae/nixidae#2410.

The plugin here is a stand-in: `pynixd-nel` has the Nix one, and its own tests.
"""

from __future__ import annotations

import contextlib
import json
import time
from typing import TYPE_CHECKING, Any, cast

import anyio
import anyio.lowlevel
import pytest

from nix_daemon_protocol.derived_path import DerivedPath
from nix_daemon_protocol.ids import LOCAL_STORE_ID, RequestId
from pynixd import routes
from pynixd.command_options import PynixdOption
from pynixd.config import RoutePluginSpec
from pynixd.connection import ClientConn
from pynixd.goals import build_derivation, query_missing
from pynixd.goals.build_derivation import BuildDerivationGoal
from pynixd.goals.engine import GoalEngine
from pynixd.goals.ensure import EnsureDerivedPathGoal
from pynixd.plugins import load_route_plugin
from pynixd.reach import Reach
from pynixd.routes import DrvFacts, RequestRule, Route, RouteError, facts_of, package_of, read_route
from pynixd.serde import BasicDerivation, BuildMode, BuildResultStatus, LogNext, QueryMissingRequest
from pynixd.serde.auth import Role
from pynixd.session_builders import SessionBuilderError
from pynixd.system_features import effective_required_features
from pynixd.wire import BytesWriter
from pynixd_store.builder.plugin import PluginError
from pynixd_store.drv_parser import Derivation
from pynixd_store.store_path import DrvOutput, StorePath
from tests._conftest.all_of import all_of
from tests._conftest.execution import request
from tests.goal_group import result_of
from tests.unit.test_build_derivation_goal import FakeEngine as BuildEngine
from tests.unit.test_ensure_ahead import EVENTS, _Child, _Engine
from tests.unit.test_ensure_impure_input import FIXED_DRV
from tests.unit.test_holder_limits import _QueueScheduler
from tests.unit.test_pool_only import SYSTEM, World
from tests.unit.test_query_missing_closure import Queue as MissingQueue, Store as MissingStore

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Callable

    from pynixd.routes import Ask, OpenRule

DRV = StorePath("/nix/store/00000000000000000000000000000001-chromium-unwrapped-143.0.drv")
BIG = {"pool": {"name": "big"}}


def _facts(path: str = str(DRV)) -> DrvFacts:
    return DrvFacts(path, "x-1", "x", SYSTEM, [], [], fixedOutput=False, preferLocal=False, expectedSeconds=None)


class Plugin:
    """Opens rules that answer what *answer* does, and records what happened."""

    def __init__(self, answer: Callable[[DrvFacts], Any] = lambda _facts: {}) -> None:
        self.answer = answer
        self.events: list[str] = []
        self.opens: Callable[[], Any] = anyio.lowlevel.checkpoint
        self.closes: Callable[[], Any] = anyio.lowlevel.checkpoint

    @contextlib.asynccontextmanager
    async def __call__(self, text: str) -> AsyncIterator[Ask]:
        self.events.append(f"open {text}")
        await self.opens()
        try:
            yield self._ask
        finally:
            await self.closes()
            self.events.append("closed")

    async def _ask(self, facts: DrvFacts) -> object:
        self.events.append(f"ask {facts.path.rsplit('-', 1)[-1]}")
        await anyio.lowlevel.checkpoint()
        answer = self.answer(facts)
        return await answer if hasattr(answer, "__await__") else answer


@contextlib.asynccontextmanager
async def _open(plugin: OpenRule) -> AsyncIterator[RequestRule]:
    rule = RequestRule(plugin, "the rule")
    async with anyio.create_task_group() as group:
        group.start_soon(rule.run)
        try:
            yield rule
        finally:
            rule.close()


@pytest.mark.parametrize(
    ("answer", "route"),
    [
        ({}, Route()),
        (BIG, Route.model_validate(BIG)),
        ({"pool": {"name": "big", "timeout": 300}}, Route.model_validate({"pool": {"name": "big", "timeout": 300.0}})),
    ],
)
def test_an_answer_is_a_route(answer: object, route: Route) -> None:
    assert read_route(answer) == route


@pytest.mark.parametrize(
    ("answer", "named"),
    [
        ({"pol": {"name": "big"}}, "pol"),
        ({"pool": {"name": "big", "timout": 3}}, "pool.timout"),
        ({"pool": {}}, "pool.name"),
        ({"pool": "big"}, "pool"),
        ({"pool": {"name": 3}}, "pool.name"),
        ({"pool": {"name": "big", "timeout": "300"}}, "pool.timeout"),
        ({"pool": {"name": "big", "timeout": 0}}, "pool.timeout"),
        (None, "the answer"),
        ([], "the answer"),
        (True, "the answer"),
    ],
)
def test_a_wrong_answer_names_what_is_wrong(answer: object, named: str) -> None:
    """A spelling mistake must not build Chromium here without a word."""
    with pytest.raises(RouteError, match=rf"the rule gave no route: .*{named}"):
        read_route(answer)


@pytest.mark.parametrize(
    ("name", "package"),
    [("chromium-unwrapped-143.0", "chromium-unwrapped"), ("hello", "hello"), ("a-b", "a-b"), ("gtk+3-3.24", "gtk+3")],
)
def test_the_package_is_the_name_before_the_version(name: str, package: str) -> None:
    assert package_of(name) == package


@pytest.mark.parametrize("structured", [False, True])
def test_the_facts_are_the_same_with_structured_attributes(structured: bool) -> None:
    attrs = {"pname": "chromium", "iAmBig": "1", "preferLocalBuild": "1", "requiredSystemFeatures": "kvm"}
    values = {**attrs, "requiredSystemFeatures": ["kvm"], "preferLocalBuild": True}
    env = {"__json": json.dumps(values)} if structured else attrs
    drv = BasicDerivation(platform=SYSTEM, builder="/bin/sh", env=env)
    features = effective_required_features(drv)
    facts = facts_of(DRV, drv, features=features, fixed_output=False, expected_seconds=7.0)
    assert (facts.name, facts.pname, facts.system) == ("chromium-unwrapped-143.0", "chromium", SYSTEM)
    assert (facts.features, facts.preferLocal, facts.expectedSeconds) == (["kvm"], True, 7.0)
    assert facts.attrs == sorted(attrs)


async def test_a_derivation_is_asked_about_once_for_all_its_outputs() -> None:
    plugin = Plugin(lambda _facts: BIG)
    async with _open(plugin) as rule:
        answers = await all_of(*(rule.route(_facts()) for _ in range(3)))
        assert answers == [Route.model_validate(BIG)] * 3
        await rule.route(_facts("/nix/store/0-other"))
    assert plugin.events == ["open the rule", "ask 143.0.drv", "ask other", "closed"]


async def test_a_rule_that_raises_fails_that_build_only() -> None:
    def answer(facts: DrvFacts) -> object:
        if facts.path == str(DRV):
            raise ValueError("attribute 'foo' missing")
        return BIG

    async with _open(Plugin(answer)) as rule:
        for _ in range(2):
            with pytest.raises(RouteError, match="attribute 'foo' missing"):
                await rule.route(_facts())
        assert (await rule.route(_facts("/nix/store/0-other"))).pool is not None


async def test_a_rule_that_does_not_open_fails_each_build_with_its_words() -> None:
    plugin = Plugin()

    async def fails() -> None:
        raise ValueError("syntax error, unexpected end of file")

    plugin.opens = fails
    async with _open(plugin) as rule:
        for name in ("a", "b"):
            with pytest.raises(RouteError, match="syntax error"):
                await rule.route(_facts(name))
    assert plugin.events == ["open the rule"]


@pytest.mark.parametrize("slow", ["opens", "answers"])
async def test_the_first_limit_ends_the_rule_for_the_request(monkeypatch: pytest.MonkeyPatch, slow: str) -> None:
    """A request of 1000 derivations would otherwise wait the limit for each of them."""
    monkeypatch.setattr(routes, "RULE_LIMIT", 0.2)
    plugin = Plugin(lambda _facts: anyio.sleep_forever())
    if slow == "opens":
        plugin.opens = anyio.sleep_forever
    started = time.monotonic()
    async with _open(plugin) as rule:
        for number in range(50):
            with pytest.raises(RouteError, match="the rule in pynixd-route took longer than"):
                await rule.route(_facts(f"/nix/store/0-{number}"))
    assert time.monotonic() - started < 2, "each derivation waited for the limit"
    assert [event for event in plugin.events if event.startswith("ask")] == ([] if slow == "opens" else ["ask 0"])


async def test_a_rule_that_does_not_close_holds_the_request_for_the_limit_only(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(routes, "RULE_LIMIT", 0.2)
    plugin = Plugin()
    plugin.closes = anyio.sleep_forever
    with anyio.fail_after(5):
        async with _open(plugin) as rule:
            await rule.route(_facts())
    assert "closed" not in plugin.events


async def test_a_cancelled_request_still_closes_its_rule() -> None:
    plugin = Plugin()
    async with _open(plugin) as rule:
        await rule.route(_facts())
        with anyio.move_on_after(0):
            await rule.route(_facts("/nix/store/0-other"))
    assert plugin.events[-1] == "closed"


def open_rules(options: dict[str, Any]) -> object:
    return options["opens"]


def test_the_plugin_is_loaded_from_its_factory() -> None:
    plugin = Plugin()
    assert load_route_plugin(RoutePluginSpec(factory=f"{__name__}:open_rules", options={"opens": plugin})) is plugin
    with pytest.raises(PluginError, match="opens no rule"):
        load_route_plugin(RoutePluginSpec(factory=f"{__name__}:open_rules", options={"opens": 3}))
    with pytest.raises(PluginError, match="cannot import the plugin module 'pynixd_nle'"):
        load_route_plugin(RoutePluginSpec(factory="pynixd_nle:open_rules"))


def _parsed(system: str = SYSTEM, env: dict[str, str] | None = None) -> Derivation:
    out = DrvOutput(hash_algo="", hash_value="", output_name="out", path="/nix/store/0-out")
    return Derivation(
        outputs=[out], input_drvs={}, input_srcs=set(), platform=system, builder="/bin/sh", args=[], env=env or {}
    )


def _engine(world: World, plugin: OpenRule | None) -> GoalEngine:
    world.ctx.open_rule = plugin
    return GoalEngine(world.ctx, Role.ADMIN)


async def test_a_route_is_the_pool_and_nothing_else() -> None:
    plugin = Plugin(lambda _facts: {"pool": {"name": "big", "timeout": 300}})
    engine = _engine(World(), plugin)
    async with engine.running():
        assert await engine.route("r", DRV, _parsed()) == Reach(
            frozenset(), frozenset({"big"}), not_here=True, share=True, timeout=300
        )
    assert plugin.events == ["open r", "ask 143.0.drv", "closed"]


@pytest.mark.parametrize(
    ("answer", "system", "env", "says"),
    [
        ({"pool": {"name": "bgi"}}, SYSTEM, {}, "no provisioning pool 'bgi'"),
        (BIG, "aarch64-linux", {}, "pool 'big' does not build for aarch64-linux"),
        (BIG, SYSTEM, {"requiredSystemFeatures": "kvm"}, "pool 'big' does not build for x86_64-linux with {kvm}"),
    ],
)
async def test_a_pool_that_cannot_take_the_build_fails_it(
    answer: object, system: str, env: dict[str, str], says: str
) -> None:
    engine = _engine(World(), Plugin(lambda _facts: answer))
    async with engine.running():
        with pytest.raises(SessionBuilderError, match=says):
            await engine.route("r", DRV, _parsed(system, env))


async def test_a_download_is_not_asked_about() -> None:
    """`builtin:fetchurl` runs in the daemon. No pool names the system, so a rule that matches all would fail it."""
    plugin = Plugin(lambda _facts: BIG)
    engine = _engine(World(), plugin)
    async with engine.running():
        assert await engine.route("r", DRV, _parsed("builtin")) is None
    assert plugin.events == []


async def test_without_a_plugin_the_build_fails() -> None:
    engine = _engine(World(), None)
    async with engine.running():
        with pytest.raises(RouteError, match=r"has no plugin for it \('provisioning.route_plugin'\)"):
            await engine.route("r", DRV, _parsed())


async def test_a_goal_that_outlives_its_request_opens_no_rule() -> None:
    engine = _engine(World(), Plugin())
    async with engine.running():
        pass
    with pytest.raises(RouteError, match="the request has ended"):
        await engine.route("r", DRV, _parsed())


async def _plan(answer: Callable[[DrvFacts], Any], builds: int = 2, *, rule: bool = True) -> tuple[list[str], Plugin]:
    """What a client reads that asks for the plan of *builds* derivations, each the input of the next one."""
    drvs = [StorePath(f"/nix/store/{number:032}-p{number}-1.drv") for number in range(1, builds + 1)]
    derivations = {}
    for number, drv in enumerate(drvs):
        parsed = _parsed()
        parsed.input_drvs = {drvs[number - 1]: ["out"]} if number else {}
        derivations[str(drv)] = parsed
    plugin = Plugin(answer)
    world = World()
    world.ctx._stores[LOCAL_STORE_ID] = cast("Any", MissingStore(derivations))
    world.scheduler.substitution_queue = cast("Any", MissingQueue({}))
    client = ClientConn(BytesWriter("client"))
    client.pynixd_options = {PynixdOption.ROUTE: "r"} if rule else {}
    response = await _engine(world, plugin).query_missing(
        QueryMissingRequest(derived_paths={DerivedPath(f"{drvs[-1]}!out")}), client
    )
    assert len(response.will_build) == builds
    return [message.text for message in response.logs.messages if isinstance(message, LogNext)], plugin


async def test_the_plan_says_where_the_rule_sends_each_build() -> None:
    """Nix asks for the plan before each build and for a dry run, so a rule can be tried with no machine."""
    said, plugin = await _plan(lambda facts: BIG if facts.pname == "p1" else {})
    assert said == ["'pynixd-route' sends 1 of 2 builds to pool 'big': p1-1\n"]
    assert plugin.events[-1] == "closed"


async def test_the_plan_says_that_a_rule_names_nothing() -> None:
    said, _ = await _plan(lambda _facts: {})
    assert said == ["'pynixd-route' sends none of 2 builds to a pool\n"]


async def test_the_plan_names_ten_builds_and_counts_the_rest() -> None:
    [said], _ = await _plan(lambda _facts: BIG, 12)
    assert said.startswith("'pynixd-route' sends 12 of 12 builds to pool 'big': p1-1, ")
    assert said.endswith("p10-1 and 2 more\n")


@pytest.mark.parametrize(
    ("answer", "says"), [({"pool": {"name": "bgi"}}, "no provisioning pool 'bgi'"), ({"pol": 3}, "pol: ")]
)
async def test_the_plan_warns_of_a_wrong_rule_once_and_goes_on(answer: object, says: str) -> None:
    [said], plugin = await _plan(lambda _facts: answer)
    assert said.startswith(f"warning: 'pynixd-route' fails for '/nix/store/{1:032}-p1-1.drv': ")
    assert says in said
    assert sum(event.startswith("ask") for event in plugin.events) == 1


async def test_a_slow_rule_does_not_hold_a_large_plan(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(query_missing, "RULE_LIMIT", 0.2)

    async def slow() -> object:
        await anyio.sleep(0.05)
        return {}

    [said], plugin = await _plan(lambda _facts: slow(), 50)
    asked = sum(event.startswith("ask") for event in plugin.events)
    assert asked < 10
    assert said == f"'pynixd-route' sends none of the first {asked} of 50 builds to a pool\n"


async def test_a_plan_without_a_rule_asks_nothing() -> None:
    said, plugin = await _plan(lambda _facts: BIG, rule=False)
    assert (said, plugin.events) == ([], [])


async def _ensure(answer: Callable[[], Reach | None]) -> tuple[list[tuple[str, str]], Any, _Engine]:
    """What happens for a derivation with one input, under a client with a rule that gives *answer*."""
    EVENTS.clear()
    engine = _Engine()
    engine.child_goal = _Child

    async def route(text: str, drv_path: StorePath, parsed: Derivation) -> Reach | None:
        del drv_path, parsed
        EVENTS.append(("route", text))
        return answer()

    engine.route = route  # type: ignore[attr-defined]  # the engine's question
    goal = EnsureDerivedPathGoal(
        engine=cast("GoalEngine", engine),
        derived_path=DerivedPath(f"{FIXED_DRV}!out"),
        build_mode=BuildMode.NORMAL,
        substituter_ids=(),
    )
    client = ClientConn(BytesWriter("client"))
    client.pynixd_options = {PynixdOption.ROUTE: "the rule"}
    goal._watchers.append(client)
    return EVENTS, await result_of(goal), engine


async def test_the_rule_is_asked_before_the_inputs_and_its_route_reaches_the_build() -> None:
    reach = Reach(frozenset(), frozenset({"big"}), not_here=True)
    events, _, engine = await _ensure(lambda: reach)
    assert [event for event, _ in events] == ["route", "expect", "input", "queued", "release", "built"]
    assert engine.build_goals[0].route == reach  # type: ignore[attr-defined]  # what the goal sets


async def test_a_wrong_rule_fails_the_build_before_its_inputs_are_built() -> None:
    def wrong() -> Reach | None:
        raise RouteError("undefined variable 'drvv'")

    events, result, _ = await _ensure(wrong)
    assert [event for event, _ in events] == ["route"]
    assert result.result.status == BuildResultStatus.MISC_FAILURE
    assert "Reason: 'pynixd-route': undefined variable 'drvv'" in str(result.result.error_msg)


def _waiting_goal(scheduler: _QueueScheduler, timeout: float | None) -> BuildDerivationGoal:
    goal = BuildDerivationGoal(cast("GoalEngine", BuildEngine(cast("Any", scheduler))), request("x"))
    goal.route = Reach(frozenset(), frozenset({"big"}), not_here=True, timeout=timeout)
    return goal


async def test_the_wait_for_a_machine_ends_with_the_reason() -> None:
    scheduler = _QueueScheduler()
    goal = _waiting_goal(scheduler, 0.2)

    async def told() -> None:
        await goal.wait_until_it_reached_the_queue()
        [build] = scheduler.queue.queue
        await build.tell_wait("waits for a machine of pool 'big': its provider has none free now")

    async with anyio.create_task_group() as group:
        group.start_soon(told)
        result = await result_of(goal)

    assert result.result.status == BuildResultStatus.TIMED_OUT
    text = str(result.result.error_msg)
    assert text.startswith("no machine of pool 'big' took the build within 0.2 seconds")
    assert "its provider has none free now" in text
    [build] = scheduler.queue.queue
    assert build.is_done, "nobody holds the build"


async def test_every_wait_for_a_machine_counts_and_the_build_does_not() -> None:
    """AWS takes a machine back, and the build waits again: `pool.timeout` counts on where it stopped."""
    scheduler = _QueueScheduler()
    goal = _waiting_goal(scheduler, 0.6)
    results: list[Any] = []

    async def waits() -> None:
        results.append(await result_of(goal))

    async with anyio.create_task_group() as group:
        group.start_soon(waits)
        await goal.wait_until_it_reached_the_queue()
        [build] = scheduler.queue.queue
        await anyio.sleep(0.3)
        build.worker = anyio.CancelScope()
        build.started_at = time.monotonic()
        left = build.patience(time.monotonic())[RequestId(1)]
        assert left < 0.35
        await anyio.sleep(0.8)
        assert build.patience(time.monotonic()) == {RequestId(1): left}
        assert not results, "the time of the build itself counted"
        build.reset_for_disruption()
        started = time.monotonic()
    assert 0.1 < time.monotonic() - started < 0.55, "the first wait was forgotten"
    assert results[0].result.status == BuildResultStatus.TIMED_OUT


async def test_the_time_in_which_the_build_may_run_elsewhere_does_not_count() -> None:
    """Another client wants it with no rule, waits for a slot of any store, and leaves."""
    scheduler = _QueueScheduler()
    goal = _waiting_goal(scheduler, 0.6)
    results: list[Any] = []

    async def waits() -> None:
        results.append(await result_of(goal))

    async with anyio.create_task_group() as group:
        group.start_soon(waits)
        await goal.wait_until_it_reached_the_queue()
        await scheduler.queue.enqueue(request("x"), from_goal_path=True, goal_request_id=RequestId(2))
        await anyio.sleep(0.9)
        assert not results
        await scheduler.queue.release_request(RequestId(2))
        started = time.monotonic()
    assert 0.4 < time.monotonic() - started < 1.5
    assert results[0].result.status == BuildResultStatus.TIMED_OUT


async def test_a_client_that_gives_up_reads_its_own_pool() -> None:
    scheduler = _QueueScheduler()
    goal = _waiting_goal(scheduler, 0.2)

    async def joins() -> None:
        await goal.wait_until_it_reached_the_queue()
        huge = Reach(frozenset(), frozenset({"huge"}), not_here=True)
        await scheduler.queue.enqueue(request("x"), from_goal_path=True, goal_request_id=RequestId(2), reach=huge)

    async with anyio.create_task_group() as group:
        group.start_soon(joins)
        result = await result_of(goal)
    assert "no machine of pool 'big'" in str(result.result.error_msg)


async def test_a_build_with_a_timeout_runs_as_long_as_it_wants(monkeypatch: pytest.MonkeyPatch) -> None:
    """No limit of Nix's own is set, so nothing but the end of the build may end it."""
    monkeypatch.setattr(build_derivation, "_RECHECK_S", 0.05)
    scheduler = _QueueScheduler()
    goal = _waiting_goal(scheduler, 0.3)
    results: list[Any] = []

    async def waits() -> None:
        results.append(await result_of(goal))

    async with anyio.create_task_group() as group:
        group.start_soon(waits)
        await goal.wait_until_it_reached_the_queue()
        [build] = scheduler.queue.queue
        build.worker = anyio.CancelScope()
        build.started_at = build.last_output_at = time.monotonic()
        await anyio.sleep(0.6)
        assert not results
        await scheduler.queue.fail(build.build_id, "the test ends it")


async def test_a_machine_that_joins_as_the_time_ends_builds() -> None:
    """The scheduler gives the build to the machine while the goal waits for the queue's lock to let go."""
    scheduler = _QueueScheduler()
    goal = _waiting_goal(scheduler, 0.2)
    results: list[Any] = []

    async def waits() -> None:
        results.append(await result_of(goal))

    async with anyio.create_task_group() as group:
        group.start_soon(waits)
        await goal.wait_until_it_reached_the_queue()
        [build] = scheduler.queue.queue
        async with scheduler.queue.lock:
            await anyio.sleep(0.4)
            build.worker = anyio.CancelScope()
        await anyio.sleep(0.1)
        assert not results, "the build failed while it runs"
        assert build.holders == {RequestId(1)}
        await scheduler.queue.fail(build.build_id, "the test ends it")
    assert results[0].result.error_msg == "the test ends it"


async def test_a_client_whose_route_rests_waits_with_no_limit() -> None:
    """The build may run here, so it waits for no machine."""
    scheduler = _QueueScheduler()
    goal = _waiting_goal(scheduler, 0.2)
    async with anyio.create_task_group() as group:
        results: list[Any] = []

        async def waits() -> None:
            results.append(await result_of(goal))

        group.start_soon(waits)
        await goal.wait_until_it_reached_the_queue()
        await scheduler.queue.enqueue(request("x"), from_goal_path=True, goal_request_id=RequestId(2))
        await anyio.sleep(0.5)
        assert not results
        await scheduler.queue.fail(next(iter(scheduler.queue.by_id)), "the test ends it")
