"""The `impure-cache` derivation plugin: its configuration kind and the parts that touch no mount."""

from __future__ import annotations

import threading
from typing import TYPE_CHECKING

import anyio
import anyio.to_thread
import pytest

from nix_daemon_protocol.basic_derivation import BasicDerivation
from nix_daemon_protocol.store_path import StorePath
from pynixd.config import ImpureCachePluginSpec, LocalSocketStoreSpec
from pynixd.plugins import derivation_plugins
from pynixd_store.builder import impure_cache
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
from pynixd_store.builder.plugin import PluginBuild, PluginContext
from tests._conftest.full_pool import full_pool_of_threads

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


async def test_a_full_pool_of_threads_keeps_no_key(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The builds that wait for the key fill the pool, and the one that has it wants to give it back."""
    monkeypatch.setattr(impure_cache, "_TEARDOWN_SECONDS", 1)
    there: list[str] = []
    monkeypatch.setattr(impure_cache, "mount_clone", lambda *_, **__: there.append("clone") or tmp_path / "clone")
    monkeypatch.setattr(impure_cache, "unmount", lambda _: there.pop())
    build = PluginBuild(StorePath(f"/nix/store/{'0' * 32}-x.drv"), _drv({"impureCacheKey": "k"}), None, on_host=True)
    async with full_pool_of_threads():
        with anyio.fail_after(5):
            async with ImpureCachePlugin(tmp_path).prepare(build):
                assert there == ["clone"]
                assert delete_cache(tmp_path, "k") is None, "the control"
        assert there == []
        assert delete_cache(tmp_path, "k") is not None


async def test_a_build_that_leaves_while_it_waits_does_not_keep_the_key(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The wait is a thread that a cancel leaves behind. It gets the lock when the other build ends, and each later
    build of the key would wait for it until pynixd ends."""
    waits, done = threading.Event(), threading.Event()

    def watched(cache_root: Path, key: str) -> int:
        waits.set()
        try:
            return open_key(cache_root, key)
        finally:
            done.set()

    first = open_key(tmp_path, "k")
    monkeypatch.setattr(impure_cache, "open_key", watched)
    build = PluginBuild(StorePath(f"/nix/store/{'0' * 32}-x.drv"), _drv({"impureCacheKey": "k"}), None, on_host=True)
    try:
        async with anyio.create_task_group() as tg:

            async def wait() -> None:
                async with ImpureCachePlugin(tmp_path).prepare(build):
                    pytest.fail("two builds have one key")

            tg.start_soon(wait)
            assert await anyio.to_thread.run_sync(waits.wait, 10)
            tg.cancel_scope.cancel()
    finally:
        close_key(first)

    assert await anyio.to_thread.run_sync(done.wait, 10)
    # The lock of the next build. It blocks for ever when the thread kept it.
    with anyio.fail_after(10):
        close_key(await anyio.to_thread.run_sync(open_key, tmp_path, "k", abandon_on_cancel=True))
