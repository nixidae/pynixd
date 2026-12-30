"""Rules of the host, ``rules.files``: read and opened before they count, and asked before the client's own rule.
docs/design/rules.md, nixidae/nixidae#2410."""

from __future__ import annotations

import contextlib
import json
import os
import threading
import time
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

import anyio
import anyio.to_thread
import pytest
import structlog
from pydantic import BaseModel, ValidationError

from nix_daemon_protocol.derived_path import DerivedPath
from nix_daemon_protocol.ids import LOCAL_STORE_ID, RequestId
from pynixd import host_rules, metrics, routes, trusted_file
from pynixd.__main__ import build_parser
from pynixd.cli import handover
from pynixd.command_options import PynixdOption
from pynixd.config import PynixdSettings
from pynixd.connection import ClientConn
from pynixd.goals import query_missing
from pynixd.goals.engine import GoalEngine
from pynixd.goals.ensure import EnsureDerivedPathGoal
from pynixd.goals.results import goal_success
from pynixd.host_rules import HostRuleError, read_host_rules
from pynixd.instance import Server
from pynixd.reach import Reach, RouteSource
from pynixd.routes import RouteError, Rule, RuleFailure, Ruling, rules_of
from pynixd.rule_plugin import ChosenRulePlugin
from pynixd.serde import BuildMode, BuildResultStatus, LogNext, QueryMissingRequest
from pynixd.serde.auth import Role
from pynixd.trusted_file import Owners
from pynixd.wire import BytesWriter
from pynixd_store.builder.plugin import PluginError
from pynixd_store.store_path import StorePath
from tests._conftest.execution import queued
from tests._conftest.placement import options as session_options
from tests.goal_group import result_of
from tests.unit.test_ensure_ahead import EVENTS, _Child, _Engine
from tests.unit.test_ensure_impure_input import FIXED_DRV
from tests.unit.test_pool_only import World
from tests.unit.test_query_missing_closure import Queue as MissingQueue, Store as MissingStore
from tests.unit.test_routes import BIG, DRV, Plugin, _parsed

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Mapping, Sequence

    from pynixd.routes import Ask, Facts

OWNERS = Owners(frozenset({os.getuid()}), Path("/nix/store"))
SMALL = {"pool": {"name": "small"}}


class Texts(Plugin):
    """Each rule's text is its answer in JSON; ``throw`` and ``hang`` do what they say."""

    @contextlib.asynccontextmanager
    async def open(self, text: str) -> AsyncIterator[Ask]:
        self.events.append(f"open {text}")
        if text == "syntax":
            raise ValueError("syntax error, unexpected end of file")
        if text == "hang open":
            await anyio.sleep_forever()

        async def ask(facts: Facts) -> object:
            self.events.append(f"ask {text}")
            if text == "throw":
                raise ValueError("not here")
            if text == "hang":
                await anyio.sleep_forever()
            answer = json.loads(text)
            return answer.get(facts.drv.pname, {}) if "by name" in answer else answer

        try:
            yield ask
        finally:
            self.events.append(f"closed {text}")


@pytest.fixture
def root(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    monkeypatch.setattr(trusted_file, "_ROOT", tmp_path)
    monkeypatch.setattr(Owners, "of_this_process", classmethod(lambda _cls, _store_dir: OWNERS))
    tmp_path.chmod(0o755)
    return tmp_path


def _write(root: Path, name: str, text: str) -> Path:
    (root / name).write_text(text)
    (root / name).chmod(0o644)
    return Path("/", name)


async def test_each_file_is_read_and_opened_once(root: Path) -> None:
    plugin = Texts()
    files = [_write(root, "b.nix", "{}"), _write(root, "a.nix", json.dumps(BIG))]
    rules = await read_host_rules(files, plugin, OWNERS)
    assert rules == (Rule("/b.nix", "{}", RouteSource.HOST), Rule("/a.nix", json.dumps(BIG), RouteSource.HOST))
    assert plugin.events == ["open {}", "closed {}", f"open {json.dumps(BIG)}", f"closed {json.dumps(BIG)}"]


@pytest.mark.parametrize(
    ("text", "mode", "says"),
    [
        ("syntax", 0o644, "'/two.nix': .*syntax error, unexpected end of file"),
        ("hang open", 0o644, "'/two.nix' did not open within"),
        ("{}", 0o666, "pynixd does not use '/two.nix': everybody can write"),
        (None, 0, "pynixd does not use '/two.nix': .*No such file"),
        (b"\xff", 0o644, "pynixd does not use '/two.nix': 'utf-8' codec"),
    ],
)
async def test_a_file_that_is_no_good_is_named(
    root: Path, monkeypatch: pytest.MonkeyPatch, text: str | bytes | None, mode: int, says: str
) -> None:
    monkeypatch.setattr(host_rules, "RULE_LIMIT", 0.2)
    one, two = _write(root, "one.nix", "{}"), Path("/two.nix")
    if text is not None:
        (root / "two.nix").write_bytes(text if isinstance(text, bytes) else text.encode())
        (root / "two.nix").chmod(mode)
    with pytest.raises(HostRuleError, match=f"rules.files: .*{says}"):
        await read_host_rules([one, two], Texts(), OWNERS)


async def test_a_file_that_never_answers_is_named(monkeypatch: pytest.MonkeyPatch) -> None:
    """A dead network mount."""
    monkeypatch.setattr(host_rules, "READ_LIMIT", 0.2)

    def read(path: Path, _owners: Owners | None) -> bytes:
        if path.name == "two.nix":
            time.sleep(1)
        return b"{}"

    monkeypatch.setattr(host_rules, "read_trusted", read)
    started = time.monotonic()
    with pytest.raises(HostRuleError, match=r"'/two\.nix' was not read within"):
        await read_host_rules([Path("/one.nix"), Path("/two.nix")], Texts(), OWNERS)
    assert time.monotonic() - started < 0.9
    # Python waits at its end for a thread that is none.
    [thread] = [each for each in threading.enumerate() if each.name == "rules.files"]
    assert thread.daemon


def test_files_need_a_plugin() -> None:
    with pytest.raises(ValidationError, match="files needs plugin"):
        PynixdSettings.model_validate({"rules": {"files": ["/x.nix"]}})


# ── Whose rules, and which one decides ────────────────────────────


def _host(*answers: object) -> tuple[Rule, ...]:
    return tuple(
        Rule(f"/{number}.nix", one if isinstance(one, str) else json.dumps(one), RouteSource.HOST)
        for number, one in enumerate(answers)
    )


def _client(options: Mapping[PynixdOption, str] | None = None, overrides: dict[str, str] | None = None) -> ClientConn:
    client = ClientConn(BytesWriter("client"))
    client.pynixd_options = dict(options or {})
    if overrides is not None:
        client.options = session_options(8).model_copy(update={"overrides": overrides})
    return client


def _engine(host: tuple[Rule, ...], role: Role = Role.ADMIN) -> tuple[GoalEngine, Texts]:
    world, plugin = World(), Texts()
    world.ctx.rule_plugin = plugin
    world.ctx.host_rules = host
    return GoalEngine(world.ctx, role), plugin


async def _pool(
    host: tuple[Rule, ...],
    client: ClientConn,
    role: Role = Role.ADMIN,
) -> tuple[str | None, RouteSource | None, list[str]]:
    engine, plugin = _engine(host, role)
    async with engine.running():
        reach = (await engine.route(engine.rules_for([client]), DRV, _parsed(), BuildMode.NORMAL)).place
    asked = [event.removeprefix("ask ") for event in plugin.events if event.startswith("ask")]
    if reach is None:
        return None, None, asked
    [pool] = reach.pools
    return pool, reach.source, asked


WRONG = {"pool": {"name": "bgi"}}
NOTHING: dict[str, object] = {}


@pytest.mark.parametrize(
    ("host", "client", "pool", "source"),
    [
        ([BIG], None, "big", RouteSource.HOST),
        ([BIG, NOTHING], None, "big", RouteSource.HOST),
        ([BIG, {"pool": None}], None, "big", RouteSource.HOST),
        ([WRONG, BIG], None, "big", RouteSource.HOST),
        ([NOTHING], None, None, None),
        ([NOTHING], BIG, "big", RouteSource.CLIENT),
        ([WRONG], BIG, "big", RouteSource.CLIENT),
        ([BIG], NOTHING, "big", RouteSource.HOST),
        ([BIG], {"pool": None}, "big", RouteSource.HOST),
        ([], BIG, "big", RouteSource.CLIENT),
        ([], None, None, None),
    ],
)
async def test_the_last_rule_that_names_a_pool_decides(
    host: list[object], client: object, pool: str | None, source: RouteSource | None
) -> None:
    options = {} if client is None else {PynixdOption.RULE: json.dumps(client)}
    assert (await _pool(_host(*host), _client(options)))[:2] == (pool, source)


class Labelled(Texts):
    """Each rule's text is its answer. Keeps what labels each one got."""

    def __init__(self) -> None:
        super().__init__()
        self.got: list[tuple[str, str, dict[str, object]]] = []

    @contextlib.asynccontextmanager
    async def open(self, text: str) -> AsyncIterator[Ask]:
        async with super().open(text) as ask:

            async def noted(facts: Facts) -> object:
                self.got.append((facts.drv.path, text, dict(facts.labels)))
                return await ask(facts)

            yield noted


async def _labels(host: Sequence[object], options: Mapping[PynixdOption, str], *paths: StorePath) -> list[object]:
    """What labels each rule got, in the order of the questions."""
    world, plugin = World(), Labelled()
    world.ctx.rule_plugin, world.ctx.host_rules = plugin, _host(*host)
    engine = GoalEngine(world.ctx, Role.ADMIN)
    async with engine.running():
        for path in paths or (DRV,):
            await engine.route(engine.rules_for([_client(options)]), path, _parsed(), BuildMode.NORMAL)
    return [labels for _, _, labels in plugin.got]


async def test_a_rule_gets_the_labels_of_those_before_it() -> None:
    one, two = {"labels": {"engine": True, "size": 1}}, {"labels": {"size": {"cores": [96, None]}}}
    client = {PynixdOption.RULE: json.dumps({"labels": {"late": 1}})}
    merged = {"engine": True, "size": {"cores": [96, None]}}
    assert await _labels([one, two], client) == [{}, one["labels"], merged]
    assert await _labels([one, NOTHING, {"labels": None}], client) == [{}, one["labels"], one["labels"], one["labels"]]
    assert await _labels([one], {**client, PynixdOption.HOST_RULES: "false"}) == [{}]


async def test_the_labels_of_one_derivation_are_not_those_of_the_next() -> None:
    other = StorePath("/nix/store/11111111111111111111111111111111-other.drv")
    got = await _labels([{"by name": 1, "chromium-unwrapped": {"labels": {"engine": 1}}}, NOTHING], {}, DRV, other, DRV)
    # The third question has its answer already.
    assert len(got) == 4
    assert got[0] == got[2] == {}


async def test_a_label_alone_decides_nothing() -> None:
    engine, _ = _engine(_host({"labels": {"engine": True}}))
    async with engine.running():
        ruling = await engine.route(engine.rules_for([_client()]), DRV, _parsed(), BuildMode.NORMAL)
    assert ruling == Ruling()


@pytest.mark.parametrize("labels", [["engine"], "engine", {1: 2}])
async def test_labels_are_names_with_values(labels: object) -> None:
    with pytest.raises(RouteError, match="labels"):
        routes.read_route({"labels": labels})


@pytest.mark.parametrize("where", [0, 1, 2])
async def test_a_rule_that_raises_fails_the_build_wherever_it_stands(where: int) -> None:
    host: list[object] = [BIG, BIG, BIG]
    host[where] = "throw"
    with pytest.raises(RuleFailure, match=rf"^'/{where}\.nix': .*not here") as raised:
        await _pool(_host(*host), _client())
    assert "'--option pynixd-host-rules false' leaves it out" in str(raised.value)


async def test_a_wrong_pool_of_the_host_names_the_file() -> None:
    with pytest.raises(RuleFailure, match=r"^'/0\.nix': .*no provisioning pool 'bgi'"):
        await _pool(_host(WRONG), _client())


async def test_the_error_of_a_clients_rule_says_nothing_of_the_host() -> None:
    with pytest.raises(RuleFailure, match=r"^'pynixd-rule': ") as raised:
        await _pool(_host(BIG), _client({PynixdOption.RULE: "throw"}))
    assert "host" not in str(raised.value)


@pytest.mark.parametrize(
    ("options", "overrides"),
    [
        ({PynixdOption.POOL: "small"}, None),
        ({PynixdOption.POOL_ONLY: "true"}, None),
        ({}, {"builders": "ssh-ng://elsewhere"}),
        ({}, {"builders": ""}),
    ],
)
async def test_a_client_that_names_a_place_is_not_moved(
    options: dict[PynixdOption, str], overrides: dict[str, str] | None
) -> None:
    client = _client(options, overrides)
    pool, _, asked = await _pool(_host(BIG), client)
    assert (pool, asked) == (None, [json.dumps(BIG)])
    # It can still be refused.
    with pytest.raises(RuleFailure, match="not here"):
        await _pool(_host("throw"), client)
    client.pynixd_options[PynixdOption.RULE] = json.dumps(BIG)
    assert (await _pool(_host(NOTHING), client))[:2] == ("big", RouteSource.CLIENT)


@pytest.mark.parametrize("options", [{}, {PynixdOption.POOL_ONLY: "false"}, {PynixdOption.POOL: ""}])
async def test_an_option_that_names_no_place_leaves_the_host_its_say(options: dict[PynixdOption, str]) -> None:
    assert (await _pool(_host(BIG), _client(options, {"max-jobs": "0"})))[0] == "big"


async def test_no_rule_is_asked_for_an_untrusted_client_or_for_pynixd_itself() -> None:
    assert await _pool(_host("throw"), _client(), Role.USER) == (None, None, [])
    engine, plugin = _engine(_host("throw"))
    async with engine.running():
        assert await engine.route(engine.rules_for([]), DRV, _parsed(), BuildMode.NORMAL) == Ruling()
    assert plugin.events == []


async def test_a_client_can_leave_the_rules_of_the_host_out() -> None:
    assert await _pool(_host("throw"), _client({PynixdOption.HOST_RULES: "false"})) == (None, None, [])
    pool, _, asked = await _pool(
        _host("throw"), _client({PynixdOption.HOST_RULES: "false", PynixdOption.RULE: json.dumps(BIG)})
    )
    assert (pool, len(asked)) == ("big", 1)
    assert (await _pool(_host(BIG), _client({PynixdOption.HOST_RULES: "true"})))[0] == "big"
    with pytest.raises(RouteError, match="'pynixd-host-rules' has invalid value 'flase'"):
        rules_of((), [{PynixdOption.HOST_RULES: "flase"}], builders=False)


@pytest.mark.parametrize("enabled", [True, False])
@pytest.mark.parametrize("option", [None, "true", "false"])
async def test_the_setting_is_the_default_and_the_option_wins(enabled: bool, option: str | None) -> None:
    world = World()
    world.ctx.rule_plugin, world.ctx.host_rules = Texts(), _host(BIG)
    world.ctx.settings.rules.enabled = enabled
    engine = GoalEngine(world.ctx, Role.ADMIN)
    client = _client({} if option is None else {PynixdOption.HOST_RULES: option})
    async with engine.running():
        reach = (await engine.route(engine.rules_for([client]), DRV, _parsed(), BuildMode.NORMAL)).place
    assert (reach is not None) == (enabled if option is None else option == "true")


async def test_a_rule_of_the_client_counts_also_when_those_of_the_host_are_off() -> None:
    rules = rules_of(_host(BIG), [{PynixdOption.RULE: "r"}], builders=False, enabled=False)
    assert (rules.host, rules.client) == ((), Rule("pynixd-rule", "r"))


async def test_a_rule_that_hangs_touches_no_other_rule(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(routes, "RULE_LIMIT", 0.2)
    host = _host(BIG, "hang")
    engine, plugin = _engine(host)
    async with engine.running():
        with pytest.raises(RuleFailure, match=r"'/1\.nix': the rule took longer than"):
            await engine.route(engine.rules_for([_client()]), DRV, _parsed(), BuildMode.NORMAL)
        assert (
            await engine.route(rules_of(host[:1], [{}], builders=False), DRV, _parsed(), BuildMode.NORMAL) is not None
        )
    assert sum(event.startswith("closed") for event in plugin.events) == 2


async def test_the_counter_says_whose_rule_it_was() -> None:
    def count(result: str, source: str) -> float:
        return float(metrics.ROUTES.labels(result=result, source=source)._value.get())

    before = {key: count(*key) for key in (("pool", "host"), ("none", "host"), ("pool", "client"), ("none", "client"))}
    await _pool(_host(BIG, NOTHING), _client())
    await _pool(_host(NOTHING), _client({PynixdOption.RULE: json.dumps(BIG)}))
    await _pool(_host(NOTHING), _client())
    after = {key: count(*key) - before[key] for key in before}
    assert after == {("pool", "host"): 1, ("none", "host"): 2, ("pool", "client"): 1, ("none", "client"): 0}


# ── What the client reads ─────────────────────────────────────────


async def _plan(host: tuple[Rule, ...], options: Mapping[PynixdOption, str], *, signs: bool = True) -> list[str]:
    drvs = [StorePath(f"/nix/store/{number:032}-p{number}-1.drv") for number in (1, 2)]
    derivations = {str(drv): _parsed() for drv in drvs}
    derivations[str(drvs[1])].input_drvs = {drvs[0]: ["out"]}
    engine, _ = _engine(host)
    engine.ctx.settings.rules.sign_plugin_outputs = signs
    engine.ctx._stores[LOCAL_STORE_ID] = cast("Any", MissingStore(derivations))
    cast("Any", engine.ctx.scheduler).substitution_queue = MissingQueue({})
    response = await engine.query_missing(
        QueryMissingRequest(derived_paths={DerivedPath(f"{drvs[1]}!out")}), _client(options)
    )
    return [message.text for message in response.logs.messages if isinstance(message, LogNext)]


BY_NAME = {"by name": True, "p1": BIG}


@pytest.mark.parametrize(
    ("host", "client", "says"),
    [
        ([NOTHING], None, []),
        ([BY_NAME], None, ["'/0.nix' sends 1 of 2 builds to pool 'big': p1-1\n"]),
        (
            [BY_NAME],
            NOTHING,
            [
                "'/0.nix' sends 1 of 2 builds to pool 'big': p1-1\n",
                "'pynixd-rule' says nothing about any of 2 builds\n",
            ],
        ),
        ([BIG], BIG, ["'pynixd-rule' sends 2 of 2 builds to pool 'big': p1-1, p2-1\n"]),
    ],
)
async def test_the_plan_names_the_file_and_is_silent_when_it_sends_nothing(
    host: list[object], client: object, says: list[str]
) -> None:
    options = {} if client is None else {PynixdOption.RULE: json.dumps(client)}
    assert await _plan(_host(*host), options) == says


async def test_the_plan_warns_of_a_broken_rule_of_the_host() -> None:
    with structlog.testing.capture_logs() as logs:
        [said] = await _plan(_host("throw"), {})
    assert said.startswith("warning: '/0.nix' fails for '/nix/store/")
    assert "not here" in said
    [event] = [each for each in logs if each["event"] == "route_plan_failed"]
    assert event["rule"] == "/0.nix"
    assert "not here" in event["error"]


async def test_a_large_plan_waits_a_second_for_the_host_and_says_what_it_left_out(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(query_missing, "HOST_PLAN_LIMIT", -1.0)
    assert await _plan(_host(BIG), {}) == ["the rules of the host were asked about the first 0 of 2 builds only\n"]
    [said] = await _plan(_host(NOTHING), {PynixdOption.RULE: json.dumps(BIG)})
    assert said.startswith("'pynixd-rule' sends 2 of 2 builds")


async def _build(host: tuple[Rule, ...], mode: BuildMode = BuildMode.NORMAL) -> tuple[Any, list[str]]:
    _, result, said = await _built(host, mode)
    return result, said


async def _built(host: tuple[Rule, ...], mode: BuildMode) -> tuple[EnsureDerivedPathGoal, Any, list[str]]:
    EVENTS.clear()
    rules, _ = _engine(host)
    engine = _Engine()
    engine.child_goal = _Child
    engine.mark_contents_good = lambda _path: None  # type: ignore[attr-defined]  # after a repair
    engine.rules_for = rules.rules_for  # type: ignore[method-assign]  # the engine's question
    engine.route = rules.route  # type: ignore[attr-defined]  # the engine's question
    goal = EnsureDerivedPathGoal(
        engine=cast("GoalEngine", engine),
        derived_path=DerivedPath(f"{FIXED_DRV}!out"),
        build_mode=mode,
        substituter_ids=(),
    )
    client = _client()
    said: list[str] = []

    async def send(message: object) -> None:
        if isinstance(message, LogNext):
            said.append(message.text)

    client.send = send  # type: ignore[method-assign,assignment]  # what the client reads
    goal._watchers.append(client)

    async def there(*_args: object) -> object:
        return goal_success()

    async def whole(*_args: object) -> None:
        return None

    if mode is not BuildMode.NORMAL:
        # The output is valid and a repair finds nothing wrong: without these the goal ends before it asks a rule.
        monkeypatched = cast("Any", goal)
        monkeypatched._try_substitute_known_outputs, monkeypatched._repair_if_valid = there, whole
    async with rules.running():
        return goal, await result_of(goal), said


async def test_a_build_that_the_host_moves_says_which_file_did_it() -> None:
    _, said = await _build(_host(BIG))
    name = StorePath(FIXED_DRV).base_name().removesuffix(".drv")
    assert said == [f"'/0.nix' sends '{name}' to pool 'big'\n"]


async def test_a_check_builds_here_and_the_client_reads_of_no_pool() -> None:
    goal, _, said = await _built(_host(BIG), BuildMode.CHECK)
    assert said == []
    assert goal._build_goal is not None, "it asked the rules and went on"
    assert goal._route is None


async def test_a_build_that_the_host_refuses_fails_with_the_file() -> None:
    with structlog.testing.capture_logs() as logs:
        result, said = await _build(_host("throw"))
    [event] = [each for each in logs if each["event"] == "route_failed"]
    assert event["rule"] == "/0.nix"
    assert "not here" in event["error"]
    assert result.result.status == BuildResultStatus.MISC_FAILURE
    assert "Reason: '/0.nix': " in str(result.result.error_msg)
    assert said == []


# ── The three places that check the files ─────────────────────────


def _settings_file(tmp_path: Path, files: Sequence[Path], **more: object) -> Path:
    path = tmp_path / "pynixd.json"
    rules = {"plugin": {"factory": "tests.unit.test_host_rules:Loaded"}, "files": [str(file) for file in files]}
    local = {"local": {"type": "local-socket", "managed": False}}
    path.write_text(json.dumps({"rules": rules, "stores": local, "unix_path": None, **more}))
    return path


class _WithPath(BaseModel):
    lib: Path | None = None


class Loaded(Texts):
    options_model = _WithPath

    def __init__(self, options: _WithPath) -> None:
        super().__init__()
        if options.lib is not None and options.lib.name == "typo":
            raise ValueError("no lib there")


def test_an_option_that_is_a_path_is_checked_as_a_rule_is(root: Path) -> None:
    """`lib` of NEL is code that runs in pynixd."""
    (root / "lib").mkdir(mode=0o755)
    chosen = ChosenRulePlugin("x:Loaded", Loaded, _WithPath(lib=Path("/lib")), ())
    assert isinstance(chosen.load(OWNERS), Loaded)
    (root / "lib").chmod(0o777)
    with pytest.raises(PluginError, match=r"rules\.plugin\.options\.lib: .*everybody can write '/lib'"):
        chosen.load(OWNERS)
    assert isinstance(chosen.load(None), Loaded)


@pytest.mark.parametrize(("lib", "code"), [("/nix/store/typo", 1), ("/srv/typo", 0)])
async def test_check_settings_skips_the_rules_only_for_an_option_that_names_the_machine(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], lib: str, code: int
) -> None:
    bad = tmp_path / "bad.nix"
    bad.write_text("syntax")
    settings = _settings_file(tmp_path, [bad])
    data = json.loads(settings.read_text())
    data["rules"]["plugin"]["options"] = {"lib": lib}
    settings.write_text(json.dumps(data))
    assert await anyio.to_thread.run_sync(_run, "check-settings", str(settings)) == code
    said = capsys.readouterr().err
    assert ("no lib there" in said) if code else (f"not checked here: '{lib}'" in said)


def _run(*command: str) -> object:
    args = build_parser().parse_args(list(command))
    try:
        args.func(args)
    except SystemExit as ended:
        return ended.code
    return 0


async def test_check_settings_opens_each_rule_that_it_sees(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    """In a build: a file in `/tmp` is as good as another, and one of the machine is not there."""
    good, bad, none = tmp_path / "good.nix", tmp_path / "bad.nix", tmp_path / "none.nix"
    good.write_text("{}")
    bad.write_text("syntax")
    settings = _settings_file(tmp_path, [good, none])
    assert await anyio.to_thread.run_sync(_run, "check-settings", str(settings)) == 0
    said = capsys.readouterr()
    assert f"'{none}' is not there, so it is not checked here" in said.err
    assert json.loads(said.out)["stores"] == ["local"]
    # A name in the store that is wrong: no build of a host has such a file.
    settings = _settings_file(tmp_path, [good, Path("/nix/store/aaa-none.nix")])
    assert await anyio.to_thread.run_sync(_run, "check-settings", str(settings)) == 1
    assert "'/nix/store/aaa-none.nix': " in capsys.readouterr().err
    settings = _settings_file(tmp_path, [good, bad])
    assert await anyio.to_thread.run_sync(_run, "check-settings", str(settings)) == 1
    said = capsys.readouterr()
    assert said.out == ""
    assert f"rules.files: '{bad}': " in said.err
    assert "syntax error" in said.err


@pytest.mark.parametrize(("text", "mode"), [("syntax", 0o644), ("{}", 0o666)])
async def test_a_hand_over_with_a_bad_file_never_reaches_the_running_daemon(
    root: Path, monkeypatch: pytest.MonkeyPatch, text: str, mode: int
) -> None:
    calls: list[str] = []

    async def hand_over(*_args: object, **_more: object) -> int:
        calls.append("hand over")
        return 0

    monkeypatch.setattr(handover, "hand_over", hand_over)
    monkeypatch.setattr(handover, "setup_logging", lambda _settings: None)
    file = _write(root, "rule.nix", text)
    (root / "rule.nix").chmod(mode)
    monkeypatch.setenv("PYNIXD_CONFIG", str(_settings_file(root, [file], handover_path="/run/x")))
    command = ("handover", "--", "pynixd", "daemon")
    said = str(await anyio.to_thread.run_sync(_run, *command))
    assert "the running daemon keeps serving" in said
    assert "/rule.nix" in said
    assert calls == []
    _write(root, "rule.nix", "{}")
    assert await anyio.to_thread.run_sync(_run, *command) == 0
    assert calls == ["hand over"]


async def test_the_daemon_does_not_start_with_a_bad_file(root: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    file = _write(root, "rule.nix", "syntax")
    monkeypatch.setenv("PYNIXD_CONFIG", str(_settings_file(root, [file], handover_path=str(root / "handover"))))
    server = Server(settings=PynixdSettings())
    with structlog.testing.capture_logs() as logs, pytest.raises(HostRuleError, match="syntax error"):
        await server.start()
    [event] = [each for each in logs if each["event"] == "host_rules_refused"]
    assert "'/rule.nix': " in event["error"]
    assert "syntax error" in event["error"]
    assert not (root / "handover").exists(), "it bound a socket before it read the rules"


async def test_the_daemon_keeps_the_rules_that_it_read(root: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    file = _write(root, "rule.nix", json.dumps(BIG))
    monkeypatch.setenv("PYNIXD_CONFIG", str(_settings_file(root, [file])))
    server = Server(settings=PynixdSettings())

    class Enough(Exception):
        """The start is not the subject."""

    def bind(*_args: object) -> None:
        raise Enough

    monkeypatch.setattr(server.settings, "unix_path", root / "socket")
    monkeypatch.setattr(server, "_ensure_unix_socket_parent", bind)
    with pytest.raises(Enough):
        await server.start()
    assert server.ctx.host_rules == (Rule("/rule.nix", json.dumps(BIG), RouteSource.HOST),)


async def test_the_build_says_whose_rule_named_its_pool() -> None:
    build = await queued(World().scheduler.queue)
    reach = Reach(frozenset(), ("big",), not_here=True, source=RouteSource.HOST, rule="/0.nix")
    build.wishes.clear()
    build.wish(RequestId(1), reach)
    build.settle()
    assert build.rule == "/0.nix"
    before = metrics.ROUTES.labels(result="rests", source="host")._value.get()
    build.wish(RequestId(2), Reach())
    build.settle()
    assert build.rule is None
    assert metrics.ROUTES.labels(result="rests", source="host")._value.get() == before + 1


async def test_the_environment_takes_the_files_out(root: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The way out for the whole host: a restart with `PYNIXD_RULES`."""
    monkeypatch.setenv("PYNIXD_CONFIG", str(_settings_file(root, [Path("/none.nix")])))
    monkeypatch.setenv("PYNIXD_RULES", '{"files": []}')
    rules = PynixdSettings().rules
    assert rules.files == []
    assert rules.plugin is not None
