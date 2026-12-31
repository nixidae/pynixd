"""``sandbox.tree`` in a rule's answer, from the rule to the builder: ``docs/design/named-trees.md``."""

from __future__ import annotations

import json
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

import pytest
import structlog

from nix_daemon_protocol.ids import StoreId
from pynixd.command_options import PynixdOption
from pynixd.config import (
    ExternalUnixStoreSpec,
    ImpureCacheBucketSpec,
    ImpureCachePluginSpec,
    LocalSocketStoreSpec,
    ProvisioningPoolSettings,
    PythonPluginSpec,
)
from pynixd.reach import RouteSource
from pynixd.routes import RouteError, RuleFailure, Ruling, SetPlugins, SetTree, read_route
from pynixd.serde import BuildMode
from pynixd.store import local_store_for, sandbox_builder
from pynixd.system_features import terms_of, with_terms
from pynixd.terms import (
    NO_TERMS,
    RULE_PLUGINS_FEATURE,
    TERM_FEATURES,
    TREE_NAMES_FEATURE,
    Terms,
    TermsError,
    read_terms,
)
from pynixd_store.builder.plugin import SHARED_TREE, SavedTree
from tests._conftest.execution import request
from tests.unit.test_host_rules import NOTHING, _client, _engine, _host, _plan
from tests.unit.test_pool_only import World
from tests.unit.test_routes import DRV, _ensure, _parsed

if TYPE_CHECKING:
    from pynixd.routes import Rule

X86 = "x86_64-linux"
CACHE = "impure-cache"
KEY = {"impureCacheKey": "k"}
PHONE = SavedTree("phone")
IN_A_BUCKET = ImpureCachePluginSpec(
    kind="impure-cache", bucket=ImpureCacheBucketSpec(url="s3://cache/pool?region=eu-north-1")
)
ON_THE_DISK = ImpureCachePluginSpec(kind="impure-cache")
ADDS = {"sandbox": {"plugins": [CACHE]}}


def _tree(**tree: object) -> dict[str, object]:
    return {"sandbox": {"tree": tree}}


async def _ruling(
    host: tuple[Rule, ...],
    client: object = None,
    *,
    pool_has: ImpureCachePluginSpec = IN_A_BUCKET,
    env: dict[str, str] = KEY,
) -> Ruling:
    engine, _ = _engine(host)
    engine.ctx.settings.provisioning.pools[0].derivation_plugins = [pool_has]
    options = {} if client is None else {PynixdOption.RULE: json.dumps(client)}
    async with engine.running():
        return await engine.route(engine.rules_for([_client(options)]), DRV, _parsed(env=env), BuildMode.NORMAL)


# ── The rules ─────────────────────────────────────────────────────


@pytest.mark.parametrize(
    ("host", "client", "tree", "rule"),
    [
        ([ADDS], None, None, None),
        ([ADDS, _tree()], {"sandbox": {"tree": None}}, None, None),
        ([ADDS], _tree(to="phone"), PHONE, "pynixd-rule"),
        ([ADDS, _tree(to="phone")], None, PHONE, "/1.nix"),
        ([ADDS, _tree(to="phone")], _tree(to="laptop"), SavedTree("laptop"), "pynixd-rule"),
        # Each field by itself: the client renews the host's tree, and not the shared one.
        ([ADDS, _tree(to="phone")], _tree(empty=True), SavedTree("phone", empty=True), "pynixd-rule"),
        ([ADDS, _tree(to="phone", empty=True)], _tree(empty=False), PHONE, "pynixd-rule"),
        ([ADDS, _tree(seed="x")], _tree(to="phone"), SavedTree("phone", seed="x"), "pynixd-rule"),
        ([_tree(to="phone"), ADDS], None, PHONE, "/0.nix"),
        ([ADDS, _tree(to="main", seed="main", empty=False)], None, SHARED_TREE, "/1.nix"),
    ],
)
async def test_the_last_rule_that_names_a_field_decides(
    host: list[object], client: object, tree: SavedTree | None, rule: str | None
) -> None:
    ruling = await _ruling(_host(*host), client)
    assert (None if ruling.tree is None else (ruling.tree.tree, ruling.tree.rule)) == (
        None if tree is None else (tree, rule)
    )
    assert ruling.terms == Terms(plugins=(CACHE,), tree=None if tree == SHARED_TREE else tree)


async def test_a_derivation_that_requires_the_plugin_can_have_a_named_tree() -> None:
    ruling = await _ruling(_host(_tree(to="phone")), env=KEY | {"requiredSystemFeatures": CACHE})
    assert ruling.terms == Terms(tree=PHONE)


@pytest.mark.parametrize("tree", [_tree(to="phone"), _tree(to="main")])
async def test_a_tree_without_the_plugin_fails_and_names_the_rule(tree: object) -> None:
    with pytest.raises(RuleFailure, match=r"^'pynixd-rule': 'sandbox.tree' needs a build with the plugin"):
        await _ruling(_host(), tree)


async def test_a_name_where_nobody_has_a_bucket_fails_before_a_machine_starts() -> None:
    with pytest.raises(RuleFailure, match=r"^'/0\.nix': no builder and no pool can give the build the tree 'phone'"):
        await _ruling(_host({"sandbox": {"plugins": [CACHE], "tree": {"to": "phone"}}}), pool_has=ON_THE_DISK)
    ruling = await _ruling(_host(ADDS), _tree(to="main"), pool_has=ON_THE_DISK)
    assert ruling.terms == Terms(plugins=(CACHE,)), "the shared tree needs no bucket"


async def test_a_pool_without_the_bucket_is_no_place_for_a_named_tree() -> None:
    engine, _ = _engine(_host({"pool": {"name": "big"}, "sandbox": {"plugins": [CACHE], "tree": {"to": "phone"}}}))
    pools = engine.ctx.settings.provisioning.pools
    pools[0].derivation_plugins = [ON_THE_DISK]
    pools.append(_pool(IN_A_BUCKET).model_copy(update={"name": "other"}))
    async with engine.running():
        with pytest.raises(RuleFailure, match="pool 'big' does not build for"):
            await engine.route(engine.rules_for([_client()]), DRV, _parsed(env=KEY), BuildMode.NORMAL)


@pytest.mark.parametrize(
    ("tree", "says"),
    [
        ({"to": "a/b"}, r"sandbox\.tree\.to: a tree has a name of 1 to 64"),
        ({"seed": ""}, r"sandbox\.tree\.seed: a tree has a name of 1 to 64"),
        ({"to": 1}, r"sandbox\.tree\.to: "),
        ({"empty": "yes"}, r"sandbox\.tree\.empty: "),
        ({"from": "main"}, r"sandbox\.tree\.from: Extra inputs"),
        ("phone", r"sandbox\.tree: "),
    ],
)
def test_a_wrong_answer_names_the_key(tree: object, says: str) -> None:
    with pytest.raises(RouteError, match=says):
        read_route({"sandbox": {"tree": tree}})


async def test_the_plan_and_the_log_name_the_tree(monkeypatch: pytest.MonkeyPatch) -> None:
    # The derivations of a plan have no key, so they get no plugin.
    monkeypatch.setattr("pynixd.goals.engine.check_tree", lambda *_, **__: None)
    monkeypatch.setattr("pynixd.scheduler.Scheduler.names_trees", lambda _self: True)
    by_name = {"by name": True, "p1": _tree(to="phone")}
    client = {PynixdOption.RULE: json.dumps(by_name)}
    assert await _plan(_host(NOTHING), client) == ["'pynixd-rule' uses the tree 'phone' for 1 of 2 builds: p1-1\n"]
    with structlog.testing.capture_logs() as logs:
        await _ruling(_host(ADDS, _tree(to="phone")))
    [event] = [each for each in logs if each["event"] == "route_taken"]
    assert event["tree"] == "'/1.nix' uses the tree 'phone'"


async def test_the_tree_reaches_the_build_and_all_that_ask_before_it() -> None:
    ruling = Ruling(
        plugins=SetPlugins((CACHE,), "r", RouteSource.HOST), tree=SetTree(PHONE, "pynixd-rule", RouteSource.CLIENT)
    )
    _, _, engine = await _ensure(lambda: ruling)
    [goal] = engine.build_goals
    assert terms_of(goal.request) == Terms(plugins=(CACHE,), tree=PHONE)
    assert engine.early_features
    assert all(named >= {CACHE, TREE_NAMES_FEATURE} for named in engine.early_features)


# ── The terms ─────────────────────────────────────────────────────


def test_the_terms_hold_a_tree_only_when_somebody_named_one() -> None:
    assert Terms(plugins=(CACHE,)).to_text() == '{"plugins":["impure-cache"]}'
    assert TREE_NAMES_FEATURE not in Terms(plugins=(CACHE,)).features
    for tree in (PHONE, SavedTree(empty=True), SavedTree("a", seed="b", empty=True)):
        terms = Terms(plugins=(CACHE,), tree=tree)
        assert read_terms(terms.to_text()) == terms
        assert terms.features == {CACHE, RULE_PLUGINS_FEATURE, TREE_NAMES_FEATURE}
    assert Terms(plugins=(CACHE,), tree=PHONE).words() == "the plugin 'impure-cache' and the tree 'phone'"
    assert NO_TERMS.tree is None


@pytest.mark.parametrize("tree", ['{"to":"../x"}', '{"to":"a","later":1}', '{"empty":1}', '"phone"'])
def test_the_builder_reads_no_other_tree(tree: str) -> None:
    with pytest.raises(TermsError, match="tree"):
        read_terms(f'{{"tree":{tree}}}')


# ── Who can do it ─────────────────────────────────────────────────


def _pool(plugin: ImpureCachePluginSpec) -> ProvisioningPoolSettings:
    return ProvisioningPoolSettings(name="big", template="t", systems=[X86], derivation_plugins=[plugin])


def test_a_pool_predicts_names_only_with_a_bucket() -> None:
    assert TREE_NAMES_FEATURE in _pool(IN_A_BUCKET).all_features
    assert TREE_NAMES_FEATURE not in _pool(ON_THE_DISK).all_features
    assert TREE_NAMES_FEATURE in TERM_FEATURES


def test_who_can_name_a_tree() -> None:
    world = World()
    pool = world.ctx.settings.provisioning.pools[0]
    pool.derivation_plugins = [ON_THE_DISK]
    assert world.scheduler.names_trees() is False
    pool.derivation_plugins = [IN_A_BUCKET]
    assert world.scheduler.names_trees() is True
    pool.derivation_plugins = []
    machine = world.ctx.stores[world.machine_joins()]
    machine._feature_matrix = {X86: {CACHE, RULE_PLUGINS_FEATURE}}
    assert world.scheduler.names_trees() is False
    machine._feature_matrix = {X86: {CACHE, RULE_PLUGINS_FEATURE, TREE_NAMES_FEATURE}}
    assert world.scheduler.names_trees() is True
    del cast("Any", world.ctx.stores)[machine.store_id]
    world.ctx.settings.stores[StoreId("far")] = ExternalUnixStoreSpec(
        store_id=StoreId("far"), socket_path=Path("/s"), no_schedule=False
    )
    assert world.scheduler.names_trees() is None, "a builder that is down"


def _sandbox(plugin: ImpureCachePluginSpec | PythonPluginSpec) -> Any:
    spec = LocalSocketStoreSpec(store_id=StoreId("local"), store_path=Path("/s"), derivation_plugins=(plugin,))
    return local_store_for(spec).sandbox_builder


@pytest.fixture
def no_programs(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(sandbox_builder, "limits_memory", lambda: False)
    monkeypatch.setattr("pynixd.plugins.Programs.found", lambda: None)


@pytest.mark.usefixtures("no_programs")
def test_a_sandbox_offers_names_only_with_a_bucket() -> None:
    assert _sandbox(IN_A_BUCKET).term_features == {RULE_PLUGINS_FEATURE, TREE_NAMES_FEATURE}
    assert _sandbox(ON_THE_DISK).term_features == {RULE_PLUGINS_FEATURE}


@pytest.mark.usefixtures("no_programs")
@pytest.mark.parametrize(("sandbox", "offers"), [("true", True), ("false", False)])
def test_a_store_with_no_sandbox_offers_no_names(sandbox: str, offers: bool) -> None:
    spec = LocalSocketStoreSpec(
        store_id=StoreId("local"),
        store_path=Path("/s"),
        derivation_plugins=(IN_A_BUCKET,),
        store_dir=Path("/s/store"),
        state_dir=Path("/s/state"),
        log_dir=Path("/s/log"),
    )
    builder: Any = local_store_for(spec).sandbox_builder
    config = {"system": {"value": X86}, "sandbox": {"value": sandbox}}
    settings = builder._with_own_settings(sandbox_builder.build_settings(config, None, enforce_sandbox=False))
    assert (TREE_NAMES_FEATURE in settings.system_features) is offers


@pytest.mark.usefixtures("no_programs")
@pytest.mark.parametrize(
    ("plugin", "terms", "refused"),
    [
        (IN_A_BUCKET, Terms(plugins=(CACHE,), tree=PHONE), False),
        (IN_A_BUCKET, Terms(tree=PHONE), True),
        (ON_THE_DISK, Terms(plugins=(CACHE,), tree=PHONE), True),
        (ON_THE_DISK, Terms(plugins=(CACHE,)), False),
    ],
)
def test_the_builder_checks_what_its_front_should_not_send(
    plugin: ImpureCachePluginSpec, terms: Terms, refused: bool
) -> None:
    said = _sandbox(plugin)._plugin_unsupported(with_terms(request("x"), terms))
    assert (said is not None) is refused
    if said is not None:
        assert "the tree 'phone', and this store cannot do that" in said
