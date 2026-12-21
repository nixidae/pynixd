"""The `impure-cache` derivation plugin: its configuration kind and the parts that touch no mount."""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest

from nix_daemon_protocol.basic_derivation import BasicDerivation
from pynixd.config import ImpureCachePluginSpec, LocalSocketStoreSpec
from pynixd.plugins import derivation_plugins
from pynixd_store.builder.env import SANDBOX_BUILD_DIR
from pynixd_store.builder.impure_cache import (
    FEATURE,
    IN_SANDBOX,
    ImpureCachePlugin,
    caches,
    close_key,
    delete_cache,
    key_refusal,
    open_key,
)
from pynixd_store.builder.plugin import PluginContext

if TYPE_CHECKING:
    from pathlib import Path


def _drv(env: dict[str, str]) -> BasicDerivation:
    return BasicDerivation(outputs={}, input_srcs=set(), platform="x86_64-linux", builder="/bin/sh", args=[], env=env)


def test_the_configuration_names_the_plugin(tmp_path: Path) -> None:
    spec = LocalSocketStoreSpec.model_validate({"store_path": "/tmp/s", "derivation_plugins": [{"kind": FEATURE}]})
    plugins = derivation_plugins(spec.derivation_plugins, PluginContext(tmp_path))

    assert spec.derivation_plugins == (ImpureCachePluginSpec(kind="impure-cache"),)
    assert plugins.by_feature[FEATURE] == ImpureCachePlugin(tmp_path / "plugins" / "impure-cache")


def test_the_configuration_may_move_the_trees(tmp_path: Path) -> None:
    specs = [ImpureCachePluginSpec(kind="impure-cache", cache_root=tmp_path / "elsewhere")]

    assert derivation_plugins(specs, PluginContext(tmp_path)).by_feature[FEATURE] == ImpureCachePlugin(
        tmp_path / "elsewhere"
    )


def test_the_spec_names_the_plugins_feature(tmp_path: Path) -> None:
    assert ImpureCachePluginSpec.feature == ImpureCachePlugin(tmp_path).feature == "impure-cache"


def test_the_tree_is_inside_the_build_directory() -> None:
    """nixpkgs' linker wrapper refused every Chromium proc-macro link with `impure path ... used in link` while the
    tree was at `/impure-cache`: it accepts absolute paths in the store, `/tmp` and `$NIX_BUILD_TOP` only."""
    assert IN_SANDBOX.startswith(f"{SANDBOX_BUILD_DIR}/")


@pytest.mark.parametrize(
    ("env", "refusal"),
    [
        ({}, "needs the attribute 'impureCacheKey'"),
        ({"impureCacheKey": "../escape"}, "must match"),
        ({"impureCacheKey": "x" * 65}, "must match"),
        ({"impureCacheKey": "domicile-engine-aarch64-linux-06c90870"}, None),
    ],
)
def test_a_derivation_names_one_valid_cache(env: dict[str, str], refusal: str | None) -> None:
    got = key_refusal(_drv(env))

    if refusal is None:
        assert got is None
    else:
        assert got is not None
        assert refusal in got


def test_a_cache_in_use_is_not_deleted(tmp_path: Path) -> None:
    lock = open_key(tmp_path, "k")
    (tmp_path / "k" / "tree" / "f").write_text("x")
    try:
        assert delete_cache(tmp_path, "k") is None
        assert (tmp_path / "k" / "tree" / "f").exists()
    finally:
        close_key(lock)

    assert delete_cache(tmp_path, "k") is not None
    assert not (tmp_path / "k").exists()
    assert [piece.name for piece in caches(tmp_path)] == []
