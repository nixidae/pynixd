"""The `containerfile` derivation plugin (nixidae/nixidae#1944): what it refuses, relaxes and adds, and how the
collector reclaims its caches (nixidae/nixidae#1946).

The end-to-end builds, with each engine, are `tests/root/test_containerfile.py`: they need build users.
"""

from __future__ import annotations

import os
from pathlib import Path

import pytest

from nix_daemon_protocol.basic_derivation import BasicDerivation
from nix_daemon_protocol.store_path import StorePath
from pynixd.config import ContainerfilePluginSpec, LocalSocketStoreSpec
from pynixd.plugins import derivation_plugins
from pynixd_store.builder import containerfile, users as build_users
from pynixd_store.builder.containerfile import (
    CACHE_IN_SANDBOX,
    CACHE_MAX_VARIABLE,
    CACHE_VARIABLE,
    FEATURE,
    ContainerfilePlugin,
)
from pynixd_store.builder.plugin import DerivationPlugins, PluginBuild, PluginContext, SandboxBind, SandboxShape

DRV_PATH = StorePath(path="/nix/store/00000000000000000000000000000000-image.drv")


def _drv(features: str = f"{FEATURE} uid-range") -> BasicDerivation:
    return BasicDerivation(
        outputs={},
        input_srcs=set(),
        platform="x86_64-linux",
        builder="/bin/sh",
        args=[],
        env={"requiredSystemFeatures": features},
    )


def _user(count: int = build_users.IDS_PER_BUILD) -> build_users.BuildUser:
    """A slot that starts at this process's own uid, so the test may chown to it."""
    return build_users.BuildUser(uid=os.getuid(), gid=os.getgid(), fd=-1, count=count)


def _build(
    drv: BasicDerivation | None = None, user: build_users.BuildUser | None = None, *, on_host: bool = True
) -> PluginBuild:
    return PluginBuild(DRV_PATH, drv or _drv(), user if user is not None else _user(), on_host=on_host)


@pytest.fixture
def _no_world_writable_check(monkeypatch: pytest.MonkeyPatch) -> None:
    # `tmp_path` sits under the world-writable `/tmp`, which the check refuses; one test checks the check.
    monkeypatch.setattr(build_users, "check_not_world_writable", lambda path: None)


def test_a_build_of_a_slot_is_accepted() -> None:
    assert ContainerfilePlugin(Path("/c")).refusal(_build()) is None


@pytest.mark.parametrize(
    ("build", "words"),
    [
        (_build(_drv(FEATURE)), "needs 'uid-range' too"),
        (_build(on_host=False), "builds only in pynixd's sandbox on the host"),
        (_build(user=_user(count=1)), "needs a build user of 65536 ids"),
    ],
)
def test_a_build_without_a_slot_on_the_host_is_refused(build: PluginBuild, words: str) -> None:
    refused = ContainerfilePlugin(Path("/c")).refusal(build)

    assert refused is not None
    assert words in refused.replace("\x1b[35;1m", "").replace("\x1b[0m", "")


def test_the_sandbox_gets_the_network_and_no_syscall_filter() -> None:
    assert ContainerfilePlugin(Path("/c")).shape(_drv()) == SandboxShape(network=True, filter_syscalls=False)


@pytest.mark.usefixtures("_no_world_writable_check")
async def test_each_slot_gets_its_own_cache(tmp_path: Path) -> None:
    plugin = ContainerfilePlugin(tmp_path / "cache")
    async with plugin.prepare(_build()) as additions:
        cache = tmp_path / "cache" / f"uid-{os.getuid()}"
        assert additions.binds == (SandboxBind(CACHE_IN_SANDBOX, cache),)
        assert additions.env == {CACHE_VARIABLE: CACHE_IN_SANDBOX}
    assert cache.stat().st_mode & 0o777 == 0o700
    (cache / "layer").touch()

    async with plugin.prepare(_build()):
        assert (cache / "layer").exists(), "a second build of the slot lost the first one's cache"


@pytest.mark.usefixtures("_no_world_writable_check")
async def test_the_cache_cap_reaches_the_builder(tmp_path: Path) -> None:
    async with ContainerfilePlugin(tmp_path / "cache", cache_max_bytes=4096).prepare(_build()) as additions:
        assert additions.env == {CACHE_VARIABLE: CACHE_IN_SANDBOX, CACHE_MAX_VARIABLE: "4096"}


@pytest.mark.usefixtures("_no_world_writable_check")
async def test_a_link_in_place_of_the_cache_fails_the_build(tmp_path: Path) -> None:
    (tmp_path / "cache").mkdir()
    (tmp_path / "cache" / f"uid-{os.getuid()}").symlink_to(tmp_path)

    with pytest.raises(RuntimeError, match="is not a directory of the slot's root"):
        async with ContainerfilePlugin(tmp_path / "cache").prepare(_build()):
            pass


async def test_a_cache_under_a_world_writable_directory_fails_the_build(tmp_path: Path) -> None:
    shared = tmp_path / "shared"
    shared.mkdir()
    shared.chmod(0o777)

    with pytest.raises(build_users.BuildUserError, match="world-writable"):
        async with ContainerfilePlugin(shared / "cache").prepare(_build()):
            pass


def test_the_collector_reclaims_the_plugins_state() -> None:
    plugin = ContainerfilePlugin(Path("/c"))

    assert DerivationPlugins.of([plugin]).reclaiming == (plugin,)


@pytest.mark.usefixtures("_no_world_writable_check")
async def test_a_build_marks_its_cache_used_when_it_ends(tmp_path: Path) -> None:
    plugin = ContainerfilePlugin(tmp_path / "cache")
    async with plugin.prepare(_build()):
        pass
    lock = tmp_path / "cache" / f"uid-{os.getuid()}.lock"
    os.utime(lock, (0, 0))

    async with plugin.prepare(_build()):
        (piece,) = await plugin.reclaimable()
        assert piece.last_used == 0, "the mark moved before the build ended"

    (piece,) = await plugin.reclaimable()
    assert piece.name == f"uid-{os.getuid()}"
    assert piece.last_used == lock.stat().st_mtime > 0


@pytest.mark.usefixtures("_no_world_writable_check")
async def test_reclaim_deletes_an_idle_cache_and_counts_its_bytes(tmp_path: Path) -> None:
    plugin = ContainerfilePlugin(tmp_path / "cache")
    async with plugin.prepare(_build()) as additions:
        cache = additions.binds[0].source
        (cache / "layer").write_bytes(b"x" * 65536)
        os.link(cache / "layer", cache / "same-layer")
    (piece,) = await plugin.reclaimable()

    freed = await plugin.reclaim(piece, None)

    assert freed is not None
    assert 65536 <= freed < 2 * 65536, "a hard link's blocks counted twice, or the file's not at all"
    assert not cache.exists()
    assert sorted(path.name for path in (tmp_path / "cache").iterdir()) == [f"uid-{os.getuid()}.lock"]
    async with plugin.prepare(_build()):
        assert cache.is_dir(), "the next build of the slot got no cache"


@pytest.mark.usefixtures("_no_world_writable_check")
async def test_reclaim_keeps_a_cache_that_a_build_uses(tmp_path: Path) -> None:
    plugin = ContainerfilePlugin(tmp_path / "cache")
    async with plugin.prepare(_build()) as additions:
        (piece,) = await plugin.reclaimable()

        assert await plugin.reclaim(piece, None) is None
        assert additions.binds[0].source.is_dir()


@pytest.mark.usefixtures("_no_world_writable_check")
async def test_reclaim_follows_no_link_out_of_the_cache(tmp_path: Path) -> None:
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "kept").touch()
    plugin = ContainerfilePlugin(tmp_path / "cache")
    async with plugin.prepare(_build()) as additions:
        (additions.binds[0].source / "escape").symlink_to(outside)
    (piece,) = await plugin.reclaimable()

    await plugin.reclaim(piece, None)

    assert (outside / "kept").exists()


async def test_a_half_deleted_cache_is_garbage(tmp_path: Path) -> None:
    left = tmp_path / "cache" / ".deleting-uid-1-abcd"
    (left / "layer").mkdir(parents=True)
    (tmp_path / "cache" / "not-a-slot").mkdir()
    plugin = ContainerfilePlugin(tmp_path / "cache")

    (piece,) = await plugin.reclaimable()
    assert (piece.name, piece.garbage) == (left.name, True)
    assert await plugin.reclaim(piece, None) is not None
    assert not left.exists()


async def test_no_cache_root_holds_nothing(tmp_path: Path) -> None:
    assert await ContainerfilePlugin(tmp_path / "absent").reclaimable() == []


def test_the_configuration_names_the_plugin(tmp_path: Path) -> None:
    spec = LocalSocketStoreSpec.model_validate({"store_path": "/tmp/s", "derivation_plugins": [{"kind": FEATURE}]})
    plugins = derivation_plugins(spec.derivation_plugins, PluginContext(tmp_path))

    assert spec.derivation_plugins == (ContainerfilePluginSpec(kind="containerfile"),)
    assert plugins.by_feature[FEATURE] == ContainerfilePlugin(tmp_path / "plugins" / "containerfile")


def test_the_configuration_may_move_the_cache(tmp_path: Path) -> None:
    specs = [ContainerfilePluginSpec(kind="containerfile", cache_dir=tmp_path / "elsewhere")]

    assert derivation_plugins(specs, PluginContext(tmp_path)).by_feature[FEATURE] == containerfile.ContainerfilePlugin(
        tmp_path / "elsewhere"
    )


def test_the_configuration_may_cap_the_cache(tmp_path: Path) -> None:
    specs = [ContainerfilePluginSpec(kind="containerfile", cache_max_bytes=10**9)]

    assert derivation_plugins(specs, PluginContext(tmp_path)).by_feature[FEATURE] == ContainerfilePlugin(
        tmp_path / "plugins" / FEATURE, cache_max_bytes=10**9
    )
    with pytest.raises(ValueError, match="greater than 0"):
        ContainerfilePluginSpec(kind="containerfile", cache_max_bytes=0)
