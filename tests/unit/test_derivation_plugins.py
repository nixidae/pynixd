"""Derivation plugins (nixidae/nixidae#1918): one plugin per feature, and a factory the configuration names."""

from __future__ import annotations

from pathlib import Path

import pytest
from pydantic import ValidationError

from nix_daemon_protocol.basic_derivation import BasicDerivation
from pynixd.config import LocalSocketStoreSpec, PythonPluginSpec
from pynixd.experiments import active
from pynixd.plugins import derivation_plugins, load_derivation_plugin
from pynixd_store.builder.plugin import DerivationPlugin, DerivationPlugins, PluginContext, PluginError
from tests._conftest.derivation_plugin import MarkingPlugin

FACTORY = "tests._conftest.derivation_plugin:make"
CONTEXT = PluginContext(Path("/var/lib/test-state"))


def _drv(features: str) -> BasicDerivation:
    env = {"requiredSystemFeatures": features} if features else {}
    return BasicDerivation(outputs={}, input_srcs=set(), platform="x86_64-linux", builder="/bin/sh", args=[], env=env)


def _plugin(feature: str, name: str = "marking") -> MarkingPlugin:
    return MarkingPlugin(name=name, feature=feature, state_dir=CONTEXT.state_dir, network=False)


def test_a_derivation_gets_the_plugin_of_the_feature_it_requires() -> None:
    plugins = DerivationPlugins.of([_plugin("a"), _plugin("b", "other")])

    assert plugins.features == {"a", "b"}
    assert plugins.for_derivation(_drv("kvm b")) == _plugin("b", "other")
    assert plugins.for_derivation(_drv("kvm")) is None
    assert plugins.for_derivation(_drv("")) is None


def test_two_plugins_for_one_feature_do_not_load() -> None:
    with pytest.raises(PluginError, match="the plugins first and second both serve the feature 'a'"):
        DerivationPlugins.of([_plugin("a", "first"), _plugin("a", "second")])


def test_a_derivation_that_requires_two_plugins_is_refused() -> None:
    plugins = DerivationPlugins.of([_plugin("a"), _plugin("b", "other")])

    with pytest.raises(PluginError, match="requires the features 'a', 'b', of more than one plugin"):
        plugins.for_derivation(_drv("b a"))


def test_the_factory_gets_its_options_and_the_store_context() -> None:
    plugin = load_derivation_plugin(FACTORY, {"feature": "f", "network": True}, CONTEXT)

    assert isinstance(plugin, DerivationPlugin)
    assert plugin == MarkingPlugin(name="marking", feature="f", state_dir=CONTEXT.state_dir, network=True)


@pytest.mark.parametrize(
    ("factory", "message"),
    [
        ("tests._conftest.derivation_plugin", "is not 'module:callable'"),
        ("tests._conftest.derivation_plugin:", "is not 'module:callable'"),
        ("tests._conftest.no_such_module:make", "cannot import the plugin module 'tests._conftest.no_such_module'"),
        ("tests._conftest.derivation_plugin:absent", "has no callable 'absent'"),
        ("tests._conftest.derivation_plugin:MOUNT", "has no callable 'MOUNT'"),
        ("tests._conftest.derivation_plugin:not_a_plugin", "made a object, not a derivation plugin"),
    ],
)
def test_a_broken_factory_does_not_load(factory: str, message: str) -> None:
    with pytest.raises(PluginError, match=message):
        load_derivation_plugin(factory, {}, CONTEXT)


def test_the_configuration_names_plugins_by_kind() -> None:
    spec = LocalSocketStoreSpec.model_validate(
        {"store_path": "/tmp/s", "derivation_plugins": [{"kind": "python", "factory": FACTORY, "options": {"a": 1}}]}
    )

    assert spec.derivation_plugins == (PythonPluginSpec(kind="python", factory=FACTORY, options={"a": 1}),)
    assert derivation_plugins(spec.derivation_plugins, CONTEXT).features == {"marking"}
    assert [row.switch for row in active(spec, "local")] == ["derivation_plugins"]


def test_an_unknown_plugin_kind_does_not_validate() -> None:
    with pytest.raises(ValidationError):
        LocalSocketStoreSpec.model_validate({"store_path": "/tmp/s", "derivation_plugins": [{"kind": "nope"}]})


def test_no_plugin_is_the_default() -> None:
    spec = LocalSocketStoreSpec.model_validate({"store_path": "/tmp/s"})

    assert spec.derivation_plugins == ()
    assert "derivation_plugins" not in [row.switch for row in active(spec, "local")]
