"""A rule gives a build a derivation plugin: ``docs/design/build-terms.md``, "Plugins from a rule" and "Outputs"."""

from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, cast

import pytest
import structlog

from nix_daemon_protocol.derivation_output import DerivationOutput
from nix_daemon_protocol.drv_output import DrvOutput
from nix_daemon_protocol.ids import RequestId, StoreId
from nix_daemon_protocol.realisation import Realisation
from pynixd import metrics
from pynixd.build_queue import BuildQueue
from pynixd.command_options import PynixdOption
from pynixd.config import (
    ExternalUnixStoreSpec,
    ImpureCachePluginSpec,
    LocalSocketStoreSpec,
    ProvisioningPoolSettings,
    PythonPluginSpec,
)
from pynixd.daemon_extensions import BuildWithTermsRequest
from pynixd.instance import Server
from pynixd.limits import Limit, SetLimit
from pynixd.reach import RouteSource
from pynixd.routes import DrvFacts, RouteError, RuleFailure, Ruling, SetPlugins, facts_of
from pynixd.rule_plugins import added_plugins
from pynixd.serde import BuildDerivationResponse, BuildMode, BuildResult, BuildResultStatus
from pynixd.signer import Signer
from pynixd.store import local_store_for, sandbox_builder
from pynixd.store.probe import advertised_matrix
from pynixd.system_features import answers_for, effective_required_features, terms_of, vouched_for, with_terms
from pynixd.terms import LEAST_MEMORY, NO_TERMS, Terms, read_terms
from pynixd.unvouched import UnvouchedPaths
from pynixd_store.builder.capabilities import RULE_PLUGINS_FEATURE
from pynixd_store.drv_parser import outline
from pynixd_store.signing import SecretKey
from pynixd_store.store_path import DrvOutput as DrvOut, StorePath
from tests._conftest.execution import FakeLocal, FakeSandbox, Streamed, answering, fake_executor, request
from tests._conftest.placement import FakeStore
from tests._conftest.probe import info
from tests.unit.test_host_rules import NOTHING, _client, _engine, _host, _plan
from tests.unit.test_pool_only import World
from tests.unit.test_routes import BIG, DRV, _ensure, _parsed

if TYPE_CHECKING:
    from collections.abc import Collection

    from pynixd.build_queue import QueuedBuild
    from pynixd.routes import Rule

X86 = "x86_64-linux"
CACHE = "impure-cache"
PLUGIN = Terms(plugins=(CACHE,))
UNSIGNED = Terms(plugins=(CACHE,), unsigned=True)
OUT = "/nix/store/00000000000000000000000000000002-x"
DEV = "/nix/store/00000000000000000000000000000003-x-dev"
KEY = {"impureCacheKey": "k"}
KNOWN = DerivationOutput(path=OUT)
FLOATING = DerivationOutput(path="", method="r:sha256", hash_digest="")


# ── The terms ─────────────────────────────────────────────────────


def test_a_builder_of_before_the_plugins_reads_a_memory_limit() -> None:
    """It refuses each key that it does not know, also an empty one."""
    assert Terms(memory=LEAST_MEMORY).to_text() == f'{{"memory":{LEAST_MEMORY}}}'
    assert NO_TERMS.to_text() == "{}"


def test_the_order_of_the_names_makes_no_other_build() -> None:
    terms = Terms(plugins=("b", "a", "b"))
    assert terms == Terms(plugins=("a", "b"))
    assert read_terms(terms.to_text()) == terms
    assert hash(terms) == hash(Terms(plugins=("a", "b")))
    assert terms.words() == "the plugin 'a' and the plugin 'b'"


@pytest.mark.parametrize(
    ("offered", "takes"),
    [
        ({CACHE}, False),
        ({RULE_PLUGINS_FEATURE}, False),
        ({CACHE, RULE_PLUGINS_FEATURE}, True),
    ],
)
def test_the_feature_of_the_plugin_alone_does_not_make_a_builder(offered: set[str], takes: bool) -> None:
    """A derivation can require it too, so a pynixd that reads no plugins from terms offers it as well."""
    names = {BuildWithTermsRequest.name, *(f"feature_matrix:{X86}:{feature}" for feature in offered)}
    asked = effective_required_features(with_terms(request("x"), PLUGIN))
    assert (asked <= advertised_matrix(names)[X86]) is takes


@pytest.mark.parametrize(
    ("required", "terms", "vouched"),
    [
        ("", NO_TERMS, True),
        ("", Terms(memory=LEAST_MEMORY), True),
        ("", PLUGIN, True),
        ("", UNSIGNED, False),
        (CACHE, NO_TERMS, True),
        (CACHE, UNSIGNED, True),
        ("unsandboxed", NO_TERMS, False),
        ("unsandboxed", PLUGIN, False),
    ],
)
def test_pynixd_answers_for_a_plugin_unless_the_terms_say_no_and_the_path_does_not_name_it(
    required: str, terms: Terms, vouched: bool
) -> None:
    asked = request("x")
    asked.derivation.env["requiredSystemFeatures"] = required
    assert vouched_for(required.split(), terms) is vouched
    assert answers_for(with_terms(asked, terms)) is vouched


# ── What a rule may ask ───────────────────────────────────────────


def _facts(env: dict[str, str] | None = None, *, path: str = "/nix/store/0-out") -> DrvFacts:
    parsed = _parsed(env=env)
    parsed.outputs = [DrvOut(hash_algo="", hash_value="", output_name="out", path=path)]
    return facts_of(DRV, parsed, outline(parsed))


ALL = {CACHE, "containerfile", "marking", "extra-a", "extra-c"}


@pytest.mark.parametrize(
    ("names", "env", "added"),
    [
        ([], {}, ()),
        (["marking", "marking"], {}, ("marking",)),
        (["marking", "extra-c", "extra-a"], {}, ("extra-a", "extra-c", "marking")),
        (["extra-a"], KEY | {"requiredSystemFeatures": CACHE}, ("extra-a",)),
        ([CACHE], KEY, (CACHE,)),
        ([CACHE], {**KEY, "requiredSystemFeatures": CACHE}, ()),
        (["containerfile"], {"requiredSystemFeatures": "uid-range"}, ("containerfile",)),
    ],
)
def test_the_plugins_that_a_rule_adds(names: list[str], env: dict[str, str], added: tuple[str, ...]) -> None:
    assert added_plugins(names, _facts(env), offered=ALL, unsigned=True, signs_each_path=False) == added


@pytest.mark.parametrize(
    ("names", "env", "says"),
    [
        (
            ["sccache"],
            {},
            "no builder and no pool has the plugin 'sccache'.* can name: containerfile, extra-a, extra-c, impure-cache, marking",
        ),
        (["big-parallel"], {}, "has the plugin 'big-parallel'"),
        ([CACHE, "marking"], KEY, "and this one gets 'impure-cache' and 'marking'"),
        ([CACHE, "extra-a", "marking"], KEY, "and this one gets 'impure-cache' and 'marking'"),
        (["extra-b"], {}, "has the plugin 'extra-b'"),
        (
            [CACHE],
            {**KEY, "requiredSystemFeatures": "containerfile uid-range"},
            "gets 'containerfile' and 'impure-cache'",
        ),
        ([CACHE], {}, "needs the attribute 'impureCacheKey'"),
        (["containerfile"], {}, "requires the feature 'uid-range'"),
    ],
)
def test_what_no_builder_can_do_fails_before_the_inputs(names: list[str], env: dict[str, str], says: str) -> None:
    with pytest.raises(RouteError, match=says):
        added_plugins(names, _facts(env), offered=ALL, unsigned=True, signs_each_path=False)


def test_a_builder_that_runs_no_program_takes_none() -> None:
    """It would succeed, without the variable that the rule gives it."""
    fetch = _facts().model_copy(update={"builder": "builtin:fetchurl"})
    assert added_plugins([], fetch, offered=ALL, unsigned=True, signs_each_path=False) == ()
    with pytest.raises(RouteError, match="'builtin:fetchurl' is a part of pynixd"):
        added_plugins(["extra-a"], fetch, offered=ALL, unsigned=True, signs_each_path=False)


def test_an_output_with_no_path_and_a_store_that_signs_each_path_take_none() -> None:
    with pytest.raises(RouteError, match="paths known before the build"):
        added_plugins(["marking"], _facts(path=""), offered=ALL, unsigned=True, signs_each_path=False)
    with pytest.raises(RouteError, match="a store in a bucket"):
        added_plugins(["marking"], _facts(), offered=ALL, unsigned=True, signs_each_path=True)
    assert (
        added_plugins(
            [CACHE],
            _facts({**KEY, "requiredSystemFeatures": CACHE}, path=""),
            offered=ALL,
            unsigned=True,
            signs_each_path=True,
        )
        == ()
    )


def test_a_signed_output_of_a_plugin_needs_no_known_path_and_can_go_to_a_bucket() -> None:
    assert added_plugins(["marking"], _facts(path=""), offered=ALL, unsigned=False, signs_each_path=True) == (
        "marking",
    )


def test_a_derivation_that_requires_the_plugin_builds_where_it_did() -> None:
    """An older builder has it, and offers it to no rule."""
    assert (
        added_plugins(
            [CACHE], _facts({"requiredSystemFeatures": CACHE}), offered=set(), unsigned=True, signs_each_path=False
        )
        == ()
    )


def test_a_builder_that_has_not_answered_may_have_the_plugin() -> None:
    assert added_plugins(["later"], _facts(), offered=None, unsigned=True, signs_each_path=False) == ("later",)


def _pool(**settings: Any) -> ProvisioningPoolSettings:
    return ProvisioningPoolSettings(name="big", template="t", systems=[X86], **settings)


def test_a_pool_predicts_that_its_machines_take_plugins_from_a_rule() -> None:
    assert _pool(derivation_plugins=[ImpureCachePluginSpec(kind="impure-cache")]).all_features >= {
        CACHE,
        RULE_PLUGINS_FEATURE,
    }
    assert RULE_PLUGINS_FEATURE not in _pool().all_features


def test_the_plugins_that_a_rule_can_name_are_those_of_the_pools_and_the_builders() -> None:
    world = World()
    assert world.scheduler.plugins_for_rules() == set()
    world.ctx.settings.provisioning.pools[0].derivation_plugins = [ImpureCachePluginSpec(kind="impure-cache")]
    assert world.scheduler.plugins_for_rules() == {CACHE}

    machine = world.ctx.stores[world.machine_joins()]
    machine._feature_matrix = {X86: {"kvm", "marking"}}
    assert world.scheduler.plugins_for_rules() == {CACHE}, "it takes none from a rule"
    machine._feature_matrix = {X86: {"kvm", "marking", RULE_PLUGINS_FEATURE}}
    assert world.scheduler.plugins_for_rules() == {CACHE, "marking"}
    del cast("Any", world.ctx.stores)[machine.store_id]
    assert world.scheduler.plugins_for_rules() == {CACHE}
    world.scheduler.coming.remember(machine.store_id, {X86: {"marking", RULE_PLUGINS_FEATURE}}, None)
    assert world.scheduler.plugins_for_rules() == {CACHE, "marking"}, "a builder that dials in, and is away"

    world.ctx.settings.stores[StoreId("far")] = ExternalUnixStoreSpec(
        store_id=StoreId("far"), socket_path=Path("/s"), no_schedule=False
    )
    assert world.scheduler.plugins_for_rules() is None, "a builder that is down"


async def _ruling(
    host: tuple[Rule, ...], client: object = None, *, pool_has: tuple[str, ...] = (CACHE,), signs: bool = True
) -> Ruling:
    engine, _ = _engine(host)
    engine.ctx.settings.rules.sign_plugin_outputs = signs
    pool = engine.ctx.settings.provisioning.pools[0]
    pool.derivation_plugins = [ImpureCachePluginSpec(kind="impure-cache")] if pool_has else []
    options = {} if client is None else {PynixdOption.RULE: json.dumps(client)}
    async with engine.running():
        return await engine.route(engine.rules_for([_client(options)]), DRV, _parsed(env=KEY), BuildMode.NORMAL)


ADDS = {"sandbox": {"plugins": [CACHE]}}


@pytest.mark.parametrize(
    ("host", "client", "decides"),
    [
        ([ADDS], None, "/0.nix"),
        ([ADDS, {"sandbox": {}}], {"sandbox": None}, "/0.nix"),
        ([ADDS, ADDS], None, "/1.nix"),
        ([ADDS], {"sandbox": {"plugins": []}}, None),
        # The one that counts is checked, and no other.
        ([{"sandbox": {"plugins": ["wrong"]}}], ADDS, "pynixd-rule"),
    ],
)
async def test_the_last_rule_that_names_plugins_decides(
    host: list[object], client: object, decides: str | None
) -> None:
    ruling = await _ruling(_host(*host), client)
    assert (None if ruling.plugins is None else ruling.plugins.rule) == decides
    assert ruling.terms == (NO_TERMS if decides is None else PLUGIN)


@pytest.mark.parametrize("signs", [True, False])
async def test_the_setting_reaches_the_terms(signs: bool) -> None:
    ruling = await _ruling(_host(ADDS), signs=signs)
    assert ruling.terms == (PLUGIN if signs else UNSIGNED)


async def test_a_plugin_that_nobody_has_names_the_rule() -> None:
    with pytest.raises(RuleFailure, match=r"^'/0\.nix': no builder and no pool has the plugin 'impure-cache'"):
        await _ruling(_host(ADDS), pool_has=())


async def test_the_place_of_a_rule_must_have_the_plugin() -> None:
    """The control: with the plugin in the pool, the same place is right."""
    ruling = await _ruling(_host({**BIG, **ADDS}))
    assert ruling.place is not None

    engine, _ = _engine(_host({**BIG, **ADDS}))
    pools = engine.ctx.settings.provisioning.pools
    pools.append(
        _pool(derivation_plugins=[ImpureCachePluginSpec(kind="impure-cache")]).model_copy(update={"name": "other"})
    )
    async with engine.running():
        with pytest.raises(RuleFailure, match="pool 'big' does not build for"):
            await engine.route(engine.rules_for([_client()]), DRV, _parsed(env=KEY), BuildMode.NORMAL)


async def test_the_counter_and_the_log_know_a_rule_with_a_plugin_alone() -> None:
    counter = metrics.ROUTES.labels(result="sandbox", source="host")._value
    before = float(counter.get())
    with structlog.testing.capture_logs() as logs:
        await _ruling(_host(ADDS))
    assert float(counter.get()) - before == 1
    [event] = [each for each in logs if each["event"] == "route_taken"]
    assert event["plugins"] == "'/0.nix' adds the plugin 'impure-cache'"


@pytest.mark.parametrize(("signs", "says"), [(True, ""), (False, ", and pynixd does not sign what they make")])
async def test_the_plan_says_the_plugin_and_when_nobody_signs(
    monkeypatch: pytest.MonkeyPatch, signs: bool, says: str
) -> None:
    monkeypatch.setattr("pynixd.scheduler.Scheduler.plugins_for_rules", lambda _self: frozenset({"marking"}))
    adds = {"by name": True, "p1": {"sandbox": {"plugins": ["marking"]}}}
    assert await _plan(_host(NOTHING, adds), {}, signs=signs) == [
        f"'/1.nix' adds the plugin 'marking' to 1 of 2 builds{says}: p1-1\n"
    ]


async def test_the_plugin_reaches_the_build_and_all_that_ask_before_it() -> None:
    limits = {Limit.MEMORY: SetLimit(LEAST_MEMORY, "r", RouteSource.HOST)}
    ruling = Ruling(limits=limits, plugins=SetPlugins((CACHE,), "r", RouteSource.HOST))
    _, _, engine = await _ensure(lambda: ruling)
    [goal] = engine.build_goals
    assert terms_of(goal.request) == Terms(memory=LEAST_MEMORY, plugins=(CACHE,))
    assert engine.early_features
    assert all(named >= {CACHE, RULE_PLUGINS_FEATURE} for named in engine.early_features)


# ── The builder ───────────────────────────────────────────────────


def _sandbox(**spec: Any) -> Any:
    plugins = (PythonPluginSpec(kind="python", factory="tests._conftest.derivation_plugin:make"),)
    settings = {"store_id": StoreId("local"), "store_path": Path("/s"), "derivation_plugins": plugins, **spec}
    return local_store_for(LocalSocketStoreSpec(**settings)).sandbox_builder


def test_only_a_sandbox_on_the_host_with_plugins_offers_them_to_a_rule(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(sandbox_builder, "limits_memory", lambda: False)
    assert _sandbox().term_features == {RULE_PLUGINS_FEATURE}
    assert _sandbox(derivation_plugins=()).term_features == set()
    in_a_vm = _sandbox()
    in_a_vm.build_vm = object()
    assert in_a_vm.term_features == set()


@pytest.mark.parametrize(("sandbox", "offers"), [("true", True), ("relaxed", True), ("false", False)])
@pytest.mark.parametrize("elsewhere", [True, False])
def test_a_store_with_no_sandbox_offers_no_plugin_to_a_rule(sandbox: str, offers: bool, elsewhere: bool) -> None:
    """One whose files lie elsewhere always has the sandbox."""
    own = {"store_dir": Path("/s/store"), "state_dir": Path("/s/state"), "log_dir": Path("/s/log")}
    builder = _sandbox(**({} if elsewhere else own))
    config = {"system": {"value": X86}, "sandbox": {"value": sandbox}}
    settings = builder._with_own_settings(sandbox_builder.build_settings(config, None, enforce_sandbox=False))
    assert (RULE_PLUGINS_FEATURE in settings.system_features) is (offers or elsewhere)
    assert "marking" in settings.system_features


@pytest.mark.parametrize(
    ("terms", "output", "bucket", "says"),
    [
        (Terms(plugins=("marking",), unsigned=True), KNOWN, False, None),
        (Terms(plugins=("big-parallel",)), KNOWN, False, "this store cannot do that"),
        (Terms(plugins=("marking",), unsigned=True), FLOATING, False, "paths known before the build"),
        (Terms(plugins=("marking",)), FLOATING, False, None),
        (Terms(plugins=("marking",), unsigned=True), KNOWN, True, "which signs each path"),
        (Terms(plugins=("marking",)), KNOWN, True, None),
    ],
)
def test_the_builder_checks_what_its_front_should_not_send(
    terms: Terms, output: DerivationOutput, bucket: bool, says: str | None
) -> None:
    asked = request("x")
    asked.derivation.outputs["out"] = output
    sandbox = _sandbox()
    sandbox._signs_each_path = bucket
    said = sandbox._plugin_unsupported(with_terms(asked, terms))
    assert said is None if says is None else says in str(said)


# ── The outputs ───────────────────────────────────────────────────


class Rows(UnvouchedPaths):
    """The rows of the local store."""

    def __init__(self, *held: str) -> None:
        self.held = {StorePath(path) for path in held}

    async def among(self, paths: Collection[StorePath]) -> set[StorePath]:
        return self.held & set(paths)

    async def add(self, paths: Collection[StorePath]) -> None:
        self.held |= set(paths)

    async def forget(self, paths: Collection[StorePath]) -> None:
        self.held -= set(paths)


async def _run(
    terms: Terms,
    rows: Rows,
    *,
    here: bool = False,
    status: BuildResultStatus = BuildResultStatus.BUILT,
    mode: BuildMode = BuildMode.NORMAL,
    outputs: tuple[str, ...] = (OUT,),
    valid: tuple[str, ...] = (),
    builder_has: tuple[str, ...] = (),
) -> tuple[QueuedBuild, FakeSandbox, set[StorePath]]:
    """One build here or on a builder; and the rows as they were while it ran. *valid*: the outputs that this store has."""
    asked = request("x", outputs={path[-3:]: path for path in outputs}).model_copy(update={"build_mode": mode})
    queue = BuildQueue()
    build_id, _ = await queue.enqueue(with_terms(asked, terms), from_goal_path=True, goal_request_id=RequestId(1))
    build = queue.by_id[build_id]
    then = set[StorePath]()
    sandbox = FakeSandbox()
    far = FakeStore(StoreId("far"))
    answer = answering(status)

    async def noted(asked: Any = None) -> Any:
        then.update(rows.held)
        return await answer(asked)

    async def has(paths: Collection[StorePath], *, substitute: bool = False) -> set[StorePath]:
        del substitute
        return {path for path in paths if str(path) in builder_has}

    far.conn.answer = noted
    far.conn.features = {BuildWithTermsRequest.name}
    far.query_valid_paths = has  # type: ignore[method-assign,assignment]  # what the builder has
    local = FakeLocal([info(path) for path in valid])
    executor = fake_executor(queue, {far.store_id: far}, here=sandbox, stream=Streamed(), local=local)
    executor._unvouched_paths = cast("Any", rows)
    target = far
    if here:
        sandbox.settings = cast("Any", SimpleNamespace(build_cores=1))
        sandbox.build = noted
        target = cast("Any", executor.local_builder)
    await executor.run(build, target)
    return build, sandbox, then


@pytest.mark.parametrize("signed", [NO_TERMS, PLUGIN])
@pytest.mark.parametrize("here", [True, False])
async def test_the_outputs_are_noted_before_the_build_and_nobody_signs_them(here: bool, signed: Terms) -> None:
    _, sandbox, then = await _run(UNSIGNED, rows := Rows(), here=here)
    assert then == rows.held == {StorePath(OUT)}
    assert (sandbox.signed, sandbox.hooks) == ([], [])

    _, sandbox, then = await _run(signed, rows := Rows(), here=here)
    assert then == rows.held == set()
    if not here:
        assert (sandbox.signed, sandbox.hooks) == ([{StorePath(OUT)}], [{StorePath(OUT)}]), "the control"


async def test_a_plugin_changes_no_output_that_is_there_already() -> None:
    """A build of `dev` alone leaves the `out` of a plain build as it is; a check changes none, a repair each."""
    await _run(UNSIGNED, rows := Rows(), outputs=(OUT, DEV), valid=(OUT,))
    assert rows.held == {StorePath(DEV)}
    await _run(UNSIGNED, rows := Rows(), here=True, mode=BuildMode.CHECK, valid=(OUT,))
    assert rows.held == set()
    await _run(UNSIGNED, rows := Rows(), here=True, mode=BuildMode.REPAIR, valid=(OUT,))
    assert rows.held == {StorePath(OUT)}


@pytest.mark.parametrize("here", [True, False])
async def test_a_plain_build_of_a_path_that_was_gone_takes_the_row_away(here: bool) -> None:
    build, sandbox, then = await _run(NO_TERMS, rows := Rows(OUT), here=here)
    assert then == {StorePath(OUT)}, "a build that fails can go to a builder that has the old output"
    assert rows.held == set()
    assert not build.left_unvouched
    if not here:
        assert sandbox.signed == sandbox.hooks == [{StorePath(OUT)}]


@pytest.mark.parametrize("here", [True, False])
async def test_a_plain_build_that_fails_leaves_the_row(here: bool) -> None:
    await _run(NO_TERMS, rows := Rows(OUT), here=here, status=BuildResultStatus.MISC_FAILURE)
    assert rows.held == {StorePath(OUT)}


@pytest.mark.parametrize("status", [BuildResultStatus.ALREADY_VALID, BuildResultStatus.BUILT])
async def test_a_builder_that_still_has_the_old_output_does_not_get_it_signed(status: BuildResultStatus) -> None:
    """Nothing in its answer says so: with two outputs, `BUILT` is right when it made one of them."""
    _, sandbox, _ = await _run(NO_TERMS, rows := Rows(OUT, DEV), outputs=(OUT, DEV), status=status, builder_has=(OUT,))
    made = {StorePath(DEV)} if status is BuildResultStatus.BUILT else set()
    assert rows.held == {StorePath(OUT), StorePath(DEV)} - made
    assert sandbox.signed == ([made] if made else [set()])
    assert sandbox.hooks == ([made] if made else [])

    _, sandbox, _ = await _run(NO_TERMS, Rows(), status=BuildResultStatus.ALREADY_VALID)
    assert sandbox.signed == [{StorePath(OUT)}], "the control"


async def test_an_output_that_is_still_there_keeps_its_row_and_gets_no_signature() -> None:
    """A build of `dev` alone leaves the `out` that is valid as it is."""
    build, sandbox, _ = await _run(NO_TERMS, rows := Rows(OUT, DEV), outputs=(OUT, DEV), valid=(OUT,))
    assert rows.held == build.left_unvouched == {StorePath(OUT)}
    assert sandbox.signed == sandbox.hooks == [{StorePath(DEV)}]


async def test_a_plain_check_does_not_answer_for_the_old_output() -> None:
    """A check makes the output again and keeps the one that is there."""
    build, sandbox, _ = await _run(NO_TERMS, rows := Rows(OUT), mode=BuildMode.CHECK, valid=(OUT,))
    assert rows.held == build.left_unvouched == {StorePath(OUT)}
    assert (sandbox.signed, sandbox.hooks) == ([set()], [])

    _, sandbox, _ = await _run(NO_TERMS, Rows(), mode=BuildMode.CHECK, valid=(OUT,))
    assert sandbox.signed == sandbox.hooks == [{StorePath(OUT)}], "the control"


@pytest.mark.parametrize("terms", [UNSIGNED, PLUGIN, NO_TERMS])
async def test_no_store_takes_an_output_that_pynixd_does_not_answer_for(terms: Terms) -> None:
    """Neither one of a plugin, nor one that was left by an older build beside a new one."""
    queue = BuildQueue()
    build_id, _ = await queue.enqueue(with_terms(request("x", outputs={"out": OUT, "dev": DEV}), terms))
    queue.by_id[build_id].left_unvouched = frozenset({StorePath(DEV)})
    taken: list[set[StorePath]] = []
    store = SimpleNamespace(take_built_outputs=lambda _local, paths: taken.append(paths))
    server = SimpleNamespace(ctx=SimpleNamespace(stores={"cache": store}, local_store=None))

    answer = BuildDerivationResponse(result=BuildResult(status=int(BuildResultStatus.BUILT)))
    Server._hand_on_built_outputs(cast("Any", server), queue.by_id[build_id], answer)

    assert taken == ([] if terms == UNSIGNED else [{StorePath(OUT)}])


@pytest.mark.parametrize("held", [True, False])
async def test_who_joined_the_build_of_another_does_not_sign_its_realisation(tmp_path: Path, held: bool) -> None:
    """The request that joined has no plugin itself, so only the row says it."""
    key = tmp_path / "key"
    key.write_text(SecretKey.generate("k").to_string())

    async def key_files() -> list[str]:
        return [str(key)]

    rows = Rows(OUT) if held else Rows()
    signer = Signer(
        cast("Any", SimpleNamespace(features=frozenset())),
        key_files,
        sign_added_paths=False,
        unvouched=cast("Any", rows),
    )
    made = Realisation(id=DrvOutput(f"sha256:{'0' * 64}!out"), out_path=StorePath(OUT))

    [signed] = await signer.sign_realisations([made])
    assert bool(signed.signatures) is not held

    [signed] = await signer.sign_built([made], StorePath(DRV))
    assert bool(signed.signatures) is not held
