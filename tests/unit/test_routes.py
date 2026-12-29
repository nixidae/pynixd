"""A client's rule that sends single builds to a pool: the facts, the answer, the limits. docs/design/build-routes.md,
nixidae/nixidae#2410.

The plugin here is a stand-in: `pynixd-nel` has the Nix one, and its own tests.
"""

from __future__ import annotations

import contextlib
import json
import time
from typing import TYPE_CHECKING, Any, ClassVar, Literal, cast

import anyio
import anyio.lowlevel
import pytest
import structlog
from pydantic import BaseModel, ValidationError

from nix_daemon_protocol.derived_path import DerivedPath
from nix_daemon_protocol.ids import LOCAL_STORE_ID, RequestId
from pynixd import routes
from pynixd.__main__ import build_parser
from pynixd.cli import handover
from pynixd.command_options import PynixdOption, renewed
from pynixd.config import PynixdSettings
from pynixd.connection import ClientConn
from pynixd.goals import build_derivation, query_missing
from pynixd.goals.build_derivation import BuildDerivationGoal
from pynixd.goals.engine import GoalEngine
from pynixd.goals.ensure import EnsureDerivedPathGoal
from pynixd.instance import Server
from pynixd.reach import Reach, RouteSource
from pynixd.routes import (
    ClientFacts,
    DrvFacts,
    Facts,
    MemoryFacts,
    RequestRule,
    Route,
    RouteError,
    Rule,
    RuleFailure,
    RulesOfRequest,
    Ruling,
    client_rule,
    facts_of,
    package_of,
    read_route,
    rules_of,
)
from pynixd.rule_plugin import rule_plugin
from pynixd.serde import BuildMode, BuildResultStatus, LogNext, QueryMissingRequest
from pynixd.serde.auth import Role
from pynixd.wire import BytesWriter
from pynixd_store.builder.plugin import PluginError
from pynixd_store.drv_parser import Derivation, outline
from pynixd_store.instance_state import BuildHistory
from pynixd_store.memory_model import MemoryModel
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
    from pathlib import Path

    from pynixd.routes import Ask, RulePlugin

DRV = StorePath("/nix/store/00000000000000000000000000000001-chromium-unwrapped-143.0.drv")
BIG = {"pool": {"name": "big"}}
RULE = Rule("pynixd-rule", "r")
ASKED = RulesOfRequest(client=RULE)


def _facts(path: str = str(DRV), mode: Literal["build", "check"] = "build") -> Facts:
    drv = DrvFacts(
        path=path,
        name="x-1",
        pname="x",
        system=SYSTEM,
        builder="/bin/sh",
        features=[],
        outputs={},
        inputs=[],
        attrs=[],
        fixedOutput=False,
        preferLocal=False,
        expectedSeconds=None,
        expectedMemory=None,
        mode=mode,
    )
    return Facts(drv=drv)


class Plugin:
    """Opens rules that answer what *answer* does, and records what happened."""

    options_model: ClassVar[type[BaseModel]] = BaseModel

    def __init__(self, answer: Callable[[DrvFacts], Any] = lambda _facts: {}) -> None:
        self.answer = answer
        self.events: list[str] = []
        self.opens: Callable[[], Any] = anyio.lowlevel.checkpoint
        self.closes: Callable[[], Any] = anyio.lowlevel.checkpoint

    @contextlib.asynccontextmanager
    async def open(self, text: str) -> AsyncIterator[Ask]:
        self.events.append(f"open {text}")
        await self.opens()
        try:
            yield self._ask
        finally:
            await self.closes()
            self.events.append("closed")

    async def _ask(self, facts: Facts) -> object:
        self.events.append(f"ask {facts.drv.path.rsplit('-', 1)[-1]}")
        await anyio.lowlevel.checkpoint()
        answer = self.answer(facts.drv)
        return await answer if hasattr(answer, "__await__") else answer


@contextlib.asynccontextmanager
async def _open(plugin: RulePlugin) -> AsyncIterator[RequestRule]:
    rule = RequestRule(plugin, Rule("pynixd-rule", "the rule"))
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
        ({"pool": {"name": "big", "timeout": 300, "only": False}}, "'timeout' is the wait for a machine"),
        ({"builders": []}, "builders"),
        ({"builders": "sg1"}, "builders"),
        ({"pool": {"name": "big"}, "builders": ["sg1"]}, "two places"),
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
    parsed = _parsed(env=env)
    facts = facts_of(DRV, parsed, outline(parsed))
    assert (facts.name, facts.pname, facts.system) == ("chromium-unwrapped-143.0", "chromium", SYSTEM)
    assert (facts.features, facts.preferLocal) == (["kvm"], True)
    assert facts.attrs == sorted(attrs)


def test_the_facts_of_the_outputs_the_inputs_and_the_builds_before() -> None:
    parsed = _parsed()
    parsed.outputs.append(DrvOutput(hash_algo="r:sha256", hash_value="", output_name="ca", path=""))
    zlib, clang = StorePath(f"/nix/store/{1:032}-zlib-1.3.drv"), StorePath(f"/nix/store/{2:032}-clang-21.drv")
    parsed.input_drvs = {zlib: ["out"], clang: ["out", "dev"]}
    history = BuildHistory(build_ms=7000, memory=MemoryModel(1e9, 0.5))
    facts = facts_of(DRV, parsed, outline(parsed), history=history, mode=BuildMode.CHECK)
    assert facts.outputs == {"out": "/nix/store/0-out", "ca": None}
    assert [(each.name, each.path) for each in facts.inputs] == [("clang-21", str(clang)), ("zlib-1.3", str(zlib))]
    assert (facts.builder, facts.expectedSeconds, facts.mode) == ("/bin/sh", 7.0, "check")
    assert facts.expectedMemory == MemoryFacts(base=1_000_000_000, perCore=1)
    unknown = facts_of(DRV, parsed, outline(parsed), history=BuildHistory())
    assert (unknown.expectedSeconds, unknown.expectedMemory, unknown.mode) == (None, None, None)


async def test_a_check_and_a_build_of_one_derivation_get_an_answer_each() -> None:
    plugin = Plugin(lambda facts: BIG if facts.mode == "check" else {})
    async with _open(plugin) as rule:
        assert (await rule.route(_facts())).pool is None
        assert (await rule.route(_facts(mode="check"))).pool is not None


async def test_a_rule_reads_who_waits_for_the_build() -> None:
    seen: list[Facts] = []

    class Reads(Plugin):
        async def _ask(self, facts: Facts) -> object:
            seen.append(facts)
            return {}

    engine = _engine(World(), Reads())
    client = ClientConn(BytesWriter("client"))
    client.pynixd_options = {PynixdOption.RULE: "r"}
    client.transport, client.ssh_key = "ssh", "SHA256:x"
    async with engine.running():
        await engine.route(engine.rules_for([client]), DRV, _parsed(), BuildMode.REPAIR)
    [facts] = seen
    assert facts.client == ClientFacts(transport="ssh", user=None, sshKey="SHA256:x")
    assert facts.drv.mode == "repair"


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
            with pytest.raises(RouteError, match="the rule took longer than"):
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


class _Inner(BaseModel):
    depth: int = 0


class _Options(BaseModel):
    lib: str = "/lib"
    inner: _Inner = _Inner()


class Configured(Plugin):
    options_model = _Options

    def __init__(self, options: _Options) -> None:
        super().__init__()
        if options.lib == "/nowhere":
            raise ValueError("no lib /nowhere")
        self.options = options


class OpensNothing:
    options_model = _Options

    def __init__(self, options: _Options) -> None: ...


def _settings(name: str, options: dict[str, Any] | None = None, **more: Any) -> PynixdSettings:  # Any: settings
    plugin = {"factory": name if ":" in name else f"{__name__}:{name}", "options": options or {}}
    return PynixdSettings.model_validate({"rules": {"plugin": plugin}, **more})


def test_the_plugin_gets_its_own_settings() -> None:
    chosen = rule_plugin(_settings("Configured", {"lib": "/x", "inner": {"depth": 3}}))
    assert chosen is not None
    plugin = chosen.load(None)
    assert isinstance(plugin, Configured)
    assert plugin.options == _Options(lib="/x", inner=_Inner(depth=3))
    assert rule_plugin(PynixdSettings()) is None


@pytest.mark.parametrize(
    ("factory", "says"),
    [
        ("pynixd_nle:Nel", "cannot import the plugin module 'pynixd_nle'"),
        ("_facts", "_facts' is no plugin for rules: it has no 'options_model'"),
        ("OpensNothing", "OpensNothing' is no plugin for rules: it has no method 'open'"),
        ("tests.unit.broken_plugin:Rules", "cannot import the plugin module .*: RuntimeError: no engine here"),
    ],
)
def test_a_wrong_plugin_is_refused_before_it_is_loaded(factory: str, says: str) -> None:
    """`check-settings` goes this far only."""
    with pytest.raises(PluginError, match=says):
        rule_plugin(_settings(factory))


def test_a_plugin_that_cannot_use_its_options_says_so() -> None:
    chosen = rule_plugin(_settings("Configured", {"lib": "/nowhere"}))
    assert chosen is not None
    with pytest.raises(PluginError, match="Configured' does not start: ValueError: no lib /nowhere"):
        chosen.load(None)


def test_an_unknown_option_of_the_plugin_is_an_unknown_setting() -> None:
    """The model of the options does not forbid it: pynixd does, for each plugin."""
    options = {"libb": "hunter2", "inner": {"dpeth": 1}}
    with pytest.raises(ValidationError) as raised:
        rule_plugin(_settings("Configured", options))
    assert [(error["type"], error["loc"]) for error in raised.value.errors()] == [
        ("unknown_setting", ("rules", "plugin", "options", "libb")),
        ("unknown_setting", ("rules", "plugin", "options", "inner", "dpeth")),
    ]
    assert "hunter2" not in str(raised.value)
    chosen = rule_plugin(_settings("Configured", options, allow_unknown_settings=True))
    assert chosen is not None
    assert chosen.unknown_settings == ("rules.plugin.options.libb", "rules.plugin.options.inner.dpeth")
    assert chosen.options == _Options()


def test_the_daemon_loads_the_plugin_and_logs_the_options_that_it_skips() -> None:
    settings = _settings(
        "Configured",
        {"lib": "/x", "libb": 1},
        allow_unknown_settings=True,
        unix_path=None,
        stores={"local": {"type": "local-socket", "managed": False}},
    )
    with structlog.testing.capture_logs() as logs:
        server = Server(settings=settings)
    assert isinstance(server.ctx.rule_plugin, Configured)
    assert server.ctx.rule_plugin.options.lib == "/x"
    skipped = [event["setting"] for event in logs if event["event"] == "unknown_setting_skipped"]
    assert skipped == ["rules.plugin.options.libb"]


@pytest.mark.parametrize("handover_path", ["/run/x", None])
@pytest.mark.parametrize(
    ("options", "says"),
    [({"libb": 1}, "rules.plugin.options.libb"), ({"lib": "/nowhere"}, "no lib /nowhere")],
)
def test_a_hand_over_with_a_wrong_option_never_reaches_the_running_daemon(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    handover_path: str | None,
    options: dict[str, object],
    says: str,
) -> None:
    """The running one can refuse the hand-over, and then the unit restarts: with settings that do not start."""
    path = tmp_path / "pynixd.json"
    plugin = {"factory": f"{__name__}:Configured", "options": options}
    path.write_text(json.dumps({"handover_path": handover_path, "rules": {"plugin": plugin}}))
    monkeypatch.setenv("PYNIXD_CONFIG", str(path))
    calls: list[str] = []

    async def hand_over(*_args: object, **_more: object) -> int:
        calls.append("hand over")
        return 0

    async def restart_instead(*_args: object) -> int:
        calls.append("restart")
        return 0

    monkeypatch.setattr(handover, "hand_over", hand_over)
    monkeypatch.setattr(handover, "restart_instead", restart_instead)
    monkeypatch.setattr(handover, "setup_logging", lambda _settings: None)

    def run() -> object:
        args = build_parser().parse_args(["handover", "--unit", "pynixd.service", "--", "pynixd", "daemon"])
        with pytest.raises(SystemExit) as ended:
            args.func(args)
        return ended.value.code

    assert says in str(run())
    assert calls == []
    path.write_text(json.dumps({"handover_path": handover_path, "rules": {"plugin": {**plugin, "options": {}}}}))
    assert run() == 0
    assert calls == ["restart" if handover_path is None else "hand over"]


def test_a_wrong_option_of_the_plugin_is_named_where_it_stands() -> None:
    with pytest.raises(ValidationError) as raised:
        rule_plugin(_settings("Configured", {"inner": {"depth": "{hunter2}"}}))
    [error] = raised.value.errors()
    assert error["loc"] == ("rules", "plugin", "options", "inner", "depth")
    assert "valid integer" in error["msg"]
    assert "hunter2" not in str(raised.value)


def test_the_old_setting_says_where_it_went() -> None:
    old = {"provisioning": {"route_plugin": {"factory": "pynixd_nel:open_rules"}}, "allow_unknown_settings": True}
    with pytest.raises(ValidationError, match=r"route_plugin is gone: name the plugin in the setting rules\.plugin"):
        PynixdSettings.model_validate(old)


@pytest.mark.parametrize("name", [PynixdOption.RULE, PynixdOption.ROUTE])
def test_a_client_names_its_rule_in_one_of_two_ways(name: PynixdOption) -> None:
    assert client_rule({name: "r", PynixdOption.POOL: "big"}) == Rule(name, "r")
    assert client_rule({}) is None


def test_a_later_rule_replaces_an_earlier_one_under_either_name() -> None:
    """Such as one on the SSH command, and then one in `SetOptions`."""
    earlier = {PynixdOption.ROUTE: "old", PynixdOption.POOL: "big"}
    assert renewed(earlier, {PynixdOption.RULE: "new"}) == {PynixdOption.RULE: "new", PynixdOption.POOL: "big"}
    assert renewed(earlier, {PynixdOption.POOL: "small"}) == {PynixdOption.ROUTE: "old", PynixdOption.POOL: "small"}


def test_a_rule_under_both_names_is_refused() -> None:
    with pytest.raises(RouteError, match="'pynixd-rule' and 'pynixd-route', two names of one option"):
        client_rule({PynixdOption.RULE: "r", PynixdOption.ROUTE: "r"})


def _parsed(system: str = SYSTEM, env: dict[str, str] | None = None) -> Derivation:
    out = DrvOutput(hash_algo="", hash_value="", output_name="out", path="/nix/store/0-out")
    return Derivation(
        outputs=[out], input_drvs={}, input_srcs=set(), platform=system, builder="/bin/sh", args=[], env=env or {}
    )


def _engine(world: World, plugin: RulePlugin | None) -> GoalEngine:
    world.ctx.rule_plugin = plugin
    return GoalEngine(world.ctx, Role.ADMIN)


async def test_a_route_is_the_pool_and_nothing_else() -> None:
    plugin = Plugin(lambda _facts: {"pool": {"name": "big", "timeout": 300}})
    engine = _engine(World(), plugin)
    async with engine.running():
        ruling = await engine.route(ASKED, DRV, _parsed(), BuildMode.NORMAL)
        assert ruling.place == Reach(
            frozenset(),
            ("big",),
            not_here=True,
            share=True,
            timeout=300,
            source=RouteSource.CLIENT,
            rule="pynixd-rule",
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
        with pytest.raises(RuleFailure, match=says):
            await engine.route(ASKED, DRV, _parsed(system, env), BuildMode.NORMAL)


async def test_a_download_is_not_asked_about() -> None:
    """`builtin:fetchurl` runs in the daemon. No pool names the system, so a rule that matches all would fail it."""
    plugin = Plugin(lambda _facts: BIG)
    engine = _engine(World(), plugin)
    async with engine.running():
        assert await engine.route(ASKED, DRV, _parsed("builtin"), BuildMode.NORMAL) == Ruling()
    assert plugin.events == []


async def test_without_a_plugin_the_build_fails() -> None:
    engine = _engine(World(), None)
    async with engine.running():
        with pytest.raises(RouteError, match=r"has no plugin for them \('rules.plugin'\)"):
            await engine.route(ASKED, DRV, _parsed(), BuildMode.NORMAL)


async def test_a_goal_that_outlives_its_request_opens_no_rule() -> None:
    engine = _engine(World(), Plugin())
    async with engine.running():
        pass
    with pytest.raises(RouteError, match="the request has ended"):
        await engine.route(ASKED, DRV, _parsed(), BuildMode.NORMAL)


async def _plan(
    answer: Callable[[DrvFacts], Any], builds: int = 2, *, options: tuple[PynixdOption, ...] = (PynixdOption.RULE,)
) -> tuple[list[str], Plugin]:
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
    client.pynixd_options = dict.fromkeys(options, "r")
    response = await _engine(world, plugin).query_missing(
        QueryMissingRequest(derived_paths={DerivedPath(f"{drvs[-1]}!out")}), client
    )
    assert len(response.will_build) == builds
    return [message.text for message in response.logs.messages if isinstance(message, LogNext)], plugin


async def test_the_plan_says_where_the_rule_sends_each_build() -> None:
    """Nix asks for the plan before each build and for a dry run, so a rule can be tried with no machine."""
    said, plugin = await _plan(lambda facts: BIG if facts.pname == "p1" else {})
    assert said == ["'pynixd-rule' sends 1 of 2 builds to pool 'big': p1-1\n"]
    assert plugin.events[-1] == "closed"


async def test_a_large_plan_reads_the_facts_in_parts_and_asks_about_each_build(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(query_missing, "_FACTS_AT_ONCE", 3)
    [said], plugin = await _plan(lambda _facts: BIG, 7)
    assert said.startswith("'pynixd-rule' sends 7 of 7 builds to pool 'big': p1-1, p2-1, ")
    assert sum(event.startswith("ask") for event in plugin.events) == 7


async def test_the_plan_says_that_a_rule_names_nothing() -> None:
    said, _ = await _plan(lambda _facts: {})
    assert said == ["'pynixd-rule' says nothing about any of 2 builds\n"]


async def test_the_plan_names_ten_builds_and_counts_the_rest() -> None:
    [said], _ = await _plan(lambda _facts: BIG, 12)
    assert said.startswith("'pynixd-rule' sends 12 of 12 builds to pool 'big': p1-1, ")
    assert said.endswith("p10-1 and 2 more\n")


@pytest.mark.parametrize(
    ("answer", "says"), [({"pool": {"name": "bgi"}}, "no provisioning pool 'bgi'"), ({"pol": 3}, "pol: ")]
)
async def test_the_plan_warns_of_a_wrong_rule_once_and_goes_on(answer: object, says: str) -> None:
    [said], plugin = await _plan(lambda _facts: answer)
    assert said.startswith(f"warning: 'pynixd-rule' fails for '/nix/store/{1:032}-p1-1.drv': ")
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
    assert said == f"'pynixd-rule' says nothing about any of the first {asked} of 50 builds\n"


async def test_a_plan_without_a_rule_asks_nothing() -> None:
    said, plugin = await _plan(lambda _facts: BIG, options=())
    assert (said, plugin.events) == ([], [])


async def test_the_plan_speaks_of_the_option_that_the_client_sent() -> None:
    said, _ = await _plan(lambda _facts: {}, options=(PynixdOption.ROUTE,))
    assert said == ["'pynixd-route' says nothing about any of 2 builds\n"]


async def test_the_plan_warns_of_a_rule_under_both_names() -> None:
    [said], plugin = await _plan(lambda _facts: BIG, options=(PynixdOption.RULE, PynixdOption.ROUTE))
    assert said.startswith("warning: the session sends 'pynixd-rule' and 'pynixd-route'")
    assert plugin.events == []


async def _ensure(
    answer: Callable[[], Reach | Ruling | None], options: tuple[PynixdOption, ...] = (PynixdOption.RULE,)
) -> tuple[list[tuple[str, str]], Any, _Engine]:
    """What happens for a derivation with one input, under a client with a rule that gives *answer*."""
    EVENTS.clear()
    engine = _Engine()
    engine.child_goal = _Child

    async def route(rules: RulesOfRequest, drv_path: StorePath, parsed: Derivation, mode: BuildMode) -> Ruling:
        del drv_path, parsed, mode
        assert rules.client is not None
        EVENTS.append(("route", rules.client.text))
        try:
            said = answer()
            return said if isinstance(said, Ruling) else Ruling(said)
        except RouteError as error:
            raise RuleFailure(rules.client, str(error)) from error

    def rules_for(clients: list[ClientConn]) -> RulesOfRequest:
        return rules_of((), [client.pynixd_options for client in clients], builders=False)

    engine.rules_for = rules_for  # type: ignore[method-assign]  # the engine's question

    engine.route = route  # type: ignore[attr-defined]  # the engine's question
    goal = EnsureDerivedPathGoal(
        engine=cast("GoalEngine", engine),
        derived_path=DerivedPath(f"{FIXED_DRV}!out"),
        build_mode=BuildMode.NORMAL,
        substituter_ids=(),
    )
    client = ClientConn(BytesWriter("client"))
    client.pynixd_options = dict.fromkeys(options, "the rule")
    goal._watchers.append(client)
    return EVENTS, await result_of(goal), engine


async def test_the_rule_is_asked_before_the_inputs_and_its_route_reaches_the_build() -> None:
    reach = Reach(frozenset(), ("big",), not_here=True)
    events, _, engine = await _ensure(lambda: reach)
    assert [event for event, _ in events] == ["route", "expect", "input", "queued", "release", "built"]
    assert engine.build_goals[0].route == reach  # type: ignore[attr-defined]  # what the goal sets


@pytest.mark.parametrize("name", [PynixdOption.RULE, PynixdOption.ROUTE])
async def test_a_wrong_rule_fails_the_build_before_its_inputs_are_built(name: PynixdOption) -> None:
    def wrong() -> Reach | None:
        raise RouteError("undefined variable 'drvv'")

    events, result, _ = await _ensure(wrong, (name,))
    assert [event for event, _ in events] == ["route"]
    assert result.result.status == BuildResultStatus.MISC_FAILURE
    assert f"Reason: '{name}': undefined variable 'drvv'" in str(result.result.error_msg)


async def test_a_rule_under_both_names_fails_the_build() -> None:
    events, result, _ = await _ensure(lambda: None, (PynixdOption.RULE, PynixdOption.ROUTE))
    assert events == []
    assert result.result.status == BuildResultStatus.MISC_FAILURE
    assert "Reason: the session sends 'pynixd-rule' and 'pynixd-route'" in str(result.result.error_msg)


def _waiting_goal(scheduler: _QueueScheduler, timeout: float | None) -> BuildDerivationGoal:
    goal = BuildDerivationGoal(cast("GoalEngine", BuildEngine(cast("Any", scheduler))), request("x"))
    goal.route = Reach(frozenset(), ("big",), not_here=True, timeout=timeout)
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
        huge = Reach(frozenset(), ("huge",), not_here=True)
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
