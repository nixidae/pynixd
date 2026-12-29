"""The plugins of the kind ``extra``: ``docs/design/build-terms.md``. The mounts are in ``tests/root/test_extra_plugin.py``."""

from __future__ import annotations

import contextlib
import errno
import os
import threading
from pathlib import Path
from typing import Any

import anyio
import anyio.to_thread
import pytest
from pydantic import ValidationError

from nix_daemon_protocol.basic_derivation import BasicDerivation
from nix_daemon_protocol.derivation_output import DerivationOutput
from nix_daemon_protocol.store_path import StorePath
from pynixd import trusted_file
from pynixd.config import ExtraPluginSpec, ImpureCachePluginSpec, LocalSocketStoreSpec, ProvisioningPoolSettings
from pynixd.plugins import derivation_plugins
from pynixd.trusted_file import Owners, UntrustedFileError, open_trusted_directory
from pynixd_store.builder import extra
from pynixd_store.builder.capabilities import RULE_PLUGINS_FEATURE
from pynixd_store.builder.extra import ExtraPath, ExtraPlugin
from pynixd_store.builder.plugin import (
    DerivationPlugins,
    PluginBuild,
    PluginContext,
    PluginError,
    SandboxAdditions,
    SandboxBind,
    SandboxShape,
)
from tests._conftest.derivation_plugin import MarkingPlugin
from tests._conftest.full_pool import full_pool_of_threads

CCACHE = {"kind": "extra", "name": "ccache", "paths": [{"source": "/var/cache/ccache", "target": "/build/ccache"}]}
DEEP = {"kind": "extra", "name": "deep", "paths": [{"source": "/var/cache/deep", "target": "/deep"}]}
FLAGS = {"kind": "extra", "name": "flags", "env": {"FLAGS": "-O1"}}


def _pool(*plugins: dict[str, Any]) -> ProvisioningPoolSettings:
    return ProvisioningPoolSettings.model_validate(
        {"name": "p", "template": "t", "systems": ["x86_64-linux"], "derivation_plugins": list(plugins)}
    )


def _store(*plugins: dict[str, Any]) -> LocalSocketStoreSpec:
    return LocalSocketStoreSpec.model_validate({"store_path": "/tmp/s", "derivation_plugins": list(plugins)})


# ── The settings ──────────────────────────────────────────────────


def test_a_pool_and_a_store_offer_the_feature_of_the_name(tmp_path: Path) -> None:
    assert _pool(CCACHE, FLAGS).all_features >= {"extra-ccache", "extra-flags", RULE_PLUGINS_FEATURE}
    plugins = derivation_plugins(_store(CCACHE, FLAGS).derivation_plugins, PluginContext(tmp_path))
    assert plugins.features == {"extra-ccache", "extra-flags"}


@pytest.mark.parametrize(
    ("change", "says"),
    [
        ({"name": "Upper"}, "should match pattern"),
        ({"name": "../x"}, "should match pattern"),
        ({"paths": []}, "does nothing"),
        ({"env": {"A-B": "x"}}, "no name of a variable"),
        ({"env": {"A": "x\0"}}, "NUL"),
        ({"env": {"NIX_REMOTE": "x"}}, "pynixd sets the variable 'NIX_REMOTE' itself"),
        ({"env": {"PATH": "x"}}, "pynixd sets the variable 'PATH' itself"),
        ({"paths": [{"source": "cache", "target": "/build/x"}]}, "'cache' is not an absolute path"),
        ({"paths": [{"source": "/a", "target": "/x"}, {"source": "/b", "target": "/x/y"}]}, "overlap"),
        ({"paths": [{"source": "/a", "target": "/build/x", "readonly": True}]}, "readonly"),
        *(
            ({"paths": [{"source": "/a", "target": target}]}, says)
            for target, says in [
                ("build/x", "not an absolute path"),
                ("/", "empty parts"),
                ("", "not an absolute path"),
                ("/build/", "empty parts"),
                ("/build/../etc", "without '.', '..'"),
                ("/build//x", "empty parts"),
                ("/build", "in the way of '/build'"),
                ("/build/x/y", "not directly in '/build'"),
                ("/nix/store/x", "in the way of '/nix'"),
                ("/etc/ssl", "in the way of '/etc'"),
                ("/dev/shm", "in the way of '/dev'"),
                ("/tmp/x", "in the way of '/tmp'"),
            ]
        ),
    ],
)
def test_what_the_settings_refuse(change: dict[str, Any], says: str) -> None:
    with pytest.raises(ValidationError, match=says):
        ExtraPluginSpec.model_validate(CCACHE | change)


@pytest.mark.parametrize("target", ["/build/x", "/buildx", "/ccache", "/var/cache/x"])
def test_a_target_that_no_sandbox_makes(target: str) -> None:
    assert ExtraPluginSpec.model_validate(CCACHE | {"paths": [{"source": "/a", "target": target}]}).paths


@pytest.mark.parametrize("make", [_pool, _store])
@pytest.mark.parametrize(
    ("other", "says"),
    [
        (CCACHE, "more than once"),
        (FLAGS | {"name": "b", "env": {"FLAGS": "-O2"}}, "both set 'FLAGS'"),
        (CCACHE | {"name": "b"}, "overlap"),
        (CCACHE | {"name": "b", "paths": [{"source": "/b", "target": "/deep/b"}]}, "overlap"),
    ],
)
def test_two_plugins_that_do_not_go_together_stop_the_start(make: Any, other: dict[str, Any], says: str) -> None:
    with pytest.raises(ValidationError, match=says):
        make(CCACHE, DEEP, FLAGS, other)


def test_no_other_plugin_takes_the_prefix(tmp_path: Path) -> None:
    with pytest.raises(PluginError, match="for the kind 'extra'"):
        DerivationPlugins.of([MarkingPlugin(name="m", feature="extra-m", state_dir=tmp_path, network=False)])


# ── One build ─────────────────────────────────────────────────────


def _drv(env: dict[str, str] | None = None, **outputs: str) -> BasicDerivation:
    return BasicDerivation(
        outputs={name: DerivationOutput(path=path) for name, path in outputs.items()},
        input_srcs=set(),
        platform="x86_64-linux",
        builder="/bin/sh",
        args=[],
        env=env or {},
    )


def _build(drv: BasicDerivation | None = None, **more: Any) -> PluginBuild:
    fields: dict[str, Any] = {"on_host": True, "env": {"PATH": "/none"}, "targets": ["/build", "/bin/sh", "/opt/lib"]}
    return PluginBuild(StorePath(f"/nix/store/{'0' * 32}-x.drv"), drv or _drv(), None, **(fields | more))


def _plugin(tmp_path: Path, *paths: ExtraPath, env: dict[str, str] | None = None) -> ExtraPlugin:
    return ExtraPlugin("a", tmp_path / "plugin", lambda path, _make: os.open(path, os.O_RDONLY), env or {}, paths)


def _source(tmp_path: Path) -> Path:
    source = tmp_path / "source"
    source.mkdir(mode=0o700, exist_ok=True)
    return source


def test_several_go_beside_one_other_plugin(tmp_path: Path) -> None:
    specs = [*_store(CCACHE, FLAGS).derivation_plugins, ImpureCachePluginSpec(kind="impure-cache")]
    plugins = derivation_plugins(specs, PluginContext(tmp_path))
    drv = _drv({"requiredSystemFeatures": "extra-flags"})
    got = plugins.for_build(drv, ("impure-cache", "extra-ccache"))
    assert [plugin.feature for plugin in got] == ["impure-cache", "extra-ccache", "extra-flags"]


def test_the_shapes_of_the_plugins_add_up() -> None:
    network, setuid = SandboxShape(network=True), SandboxShape(filter_syscalls=False)
    assert SandboxShape.of([]) == SandboxShape()
    assert SandboxShape.of([network, SandboxShape(), setuid]) == SandboxShape(network=True, filter_syscalls=False)


@pytest.mark.parametrize(
    ("drv", "taken"),
    [
        (_drv(), False),
        (_drv({"FLAG": "x"}), False),
        (_drv({"FLAGS": ""}), True),
        (_drv(FLAGS="/nix/store/x"), True),
        (_drv({"__json": '{"FLAGS": ["a"]}'}), True),
        (_drv({"__json": '{"flags": ["a"]}'}), False),
        (_drv({"__json": '{"outputs": ["out", "FLAGS"]}'}), True),
        (_drv({"__json": '{"env": {"FLAGS": "-O3"}}'}), True),
        (_drv({"__json": '{"env": "FLAGS"}'}), False),
    ],
)
async def test_a_variable_that_the_build_has_already_fails_it(
    tmp_path: Path, drv: BasicDerivation, taken: bool
) -> None:
    prepared = _plugin(tmp_path, env={"FLAGS": "-O1"}).prepare(_build(drv))
    with pytest.raises(PluginError, match="sets the variable 'FLAGS'") if taken else contextlib.nullcontext():
        async with prepared as additions:
            assert additions == SandboxAdditions(env={"FLAGS": "-O1"})


async def test_a_variable_that_pynixd_sets_counts_too(tmp_path: Path) -> None:
    """The variable of a file from ``passAsFile`` comes this way."""
    with pytest.raises(PluginError, match="'PATH'"):
        async with _plugin(tmp_path, env={"PATH": "/x"}).prepare(_build()):
            pytest.fail("two values for one variable")


@pytest.mark.parametrize(
    ("target", "there"), [("/build/x", None), ("/optional", None), ("/opt", "/opt/lib"), ("/opt/lib/x", "/opt/lib")]
)
def test_a_path_that_the_sandbox_has_already_fails_the_build(tmp_path: Path, target: str, there: str | None) -> None:
    refused = _plugin(tmp_path, ExtraPath(_source(tmp_path), target)).refusal(_build())
    assert refused is None if there is None else f"the sandbox has '{there}' already" in str(refused)


def test_outside_the_sandbox_of_the_host_it_builds_nothing(tmp_path: Path) -> None:
    assert "not in a VM or pod" in str(_plugin(tmp_path, env={"A": "b"}).refusal(_build(on_host=False)))


def test_two_additions_that_clash() -> None:
    def adds(*targets: str, **env: str) -> SandboxAdditions:
        return SandboxAdditions(tuple(SandboxBind(target, Path("/s")) for target in targets), env)

    assert adds("/build/a", A="1").clash(adds("/build/ab", B="1")) is None
    assert adds(A="1").clash(adds(A="1")) == "the variable 'A'"
    assert adds("/build/a").clash(adds("/build/a/b")) == "'/build/a'"
    assert adds("/build/a/b").clash(adds("/build/a")) == "'/build/a/b'"


# ── The mounts, as far as they need no root ───────────────────────


@pytest.fixture
def mounted(monkeypatch: pytest.MonkeyPatch) -> list[Path]:
    """The clones that are there now."""
    there: list[Path] = []

    def clone(plugin_dir: Path, source: int, build: str, *, owner: object, read_only: bool) -> Path:
        del source, build, owner, read_only
        there.append(plugin_dir / str(len(there)))
        return there[-1]

    monkeypatch.setattr(extra, "mount_clone", clone)
    monkeypatch.setattr(extra, "unmount", there.remove)
    return there


async def test_a_source_that_fails_takes_the_clones_before_it_away(tmp_path: Path, mounted: list[Path]) -> None:
    good, missing = ExtraPath(_source(tmp_path), "/build/a"), ExtraPath(tmp_path / "missing", "/build/b")
    async with _plugin(tmp_path, good).prepare(_build()) as additions:
        assert [bind.target for bind in additions.binds] == ["/build/a"]
        assert len(mounted) == 1
    assert mounted == []
    with pytest.raises(PluginError, match="missing' is missing"):
        async with _plugin(tmp_path, good, missing).prepare(_build()):
            pytest.fail("a build without its path")
    assert mounted == []


async def test_a_full_pool_of_threads_keeps_no_clone(
    tmp_path: Path, mounted: list[Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Forty builds can wait for a lock there, and the deadlines count the wait for a place."""
    monkeypatch.setattr(extra, "_TEARDOWN_SECONDS", 1)
    async with full_pool_of_threads():
        with anyio.fail_after(5):
            async with _plugin(tmp_path, ExtraPath(_source(tmp_path), "/build/a")).prepare(_build()):
                assert len(mounted) == 1
        assert mounted == []


@pytest.mark.parametrize(
    ("code", "write", "final"),
    [(errno.EINVAL, True, True), (errno.EINVAL, False, False), (errno.EMFILE, True, False)],
)
async def test_a_fault_of_the_machine_leaves_the_build_to_another_one(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, code: int, write: bool, final: bool
) -> None:
    """A :exc:`PluginError` ends the build for good. Each machine of a pool has the same file system, and not the same load."""

    def fails(*_: object, **__: object) -> Path:
        raise OSError(code, os.strerror(code))

    monkeypatch.setattr(extra, "mount_clone", fails)
    with pytest.raises(PluginError if final else OSError):
        async with _plugin(tmp_path, ExtraPath(_source(tmp_path), "/build/a", write=write)).prepare(_build()):
            pytest.fail("a build without its path")


@pytest.mark.parametrize(
    ("mode", "write", "refused"), [(0o700, True, False), (0o755, True, True), (0o755, False, False)]
)
async def test_a_directory_to_write_in_is_closed_to_others(
    tmp_path: Path, mounted: list[Path], mode: int, write: bool, refused: bool
) -> None:
    """A build can leave a setuid file of root there, and ``nosuid`` is on the clone alone."""
    source = tmp_path / "source"
    source.mkdir()
    source.chmod(mode)
    with pytest.raises(PluginError, match="needs mode 0700") if refused else contextlib.nullcontext():
        async with _plugin(tmp_path, ExtraPath(source, "/build/a", write=write)).prepare(_build()):
            assert len(mounted) == 1


def test_a_source_does_not_hold_the_clones(tmp_path: Path) -> None:
    with pytest.raises(PluginError, match="holds pynixd's own state"):
        _plugin(tmp_path, ExtraPath(tmp_path.parent, "/build/a"))


@pytest.mark.parametrize("cancelled", [True, False])
async def test_a_source_that_does_not_answer(
    tmp_path: Path, mounted: list[Path], monkeypatch: pytest.MonkeyPatch, cancelled: bool
) -> None:
    """The mount of a server that is gone. Its thread stays, and the clone that it makes later goes away at once."""
    monkeypatch.setattr(extra, "OPEN_SECONDS", 60 if cancelled else 0.1)
    asked, answers, freed = threading.Event(), threading.Event(), threading.Event()

    def hangs(path: Path, _make: bool) -> int:
        asked.set()
        answers.wait(30)
        return os.open(path, os.O_RDONLY)

    def unmount(clone: Path) -> None:
        mounted.remove(clone)
        freed.set()

    monkeypatch.setattr(extra, "unmount", unmount)
    plugin = ExtraPlugin("a", tmp_path / "plugin", hangs, {}, (ExtraPath(_source(tmp_path), "/build/a"),))

    async def build() -> None:
        async with plugin.prepare(_build()):
            pytest.fail("a build without its path")

    if cancelled:
        async with anyio.create_task_group() as tasks:
            tasks.start_soon(build)
            assert await anyio.to_thread.run_sync(asked.wait, 10)
            tasks.cancel_scope.cancel()
    else:
        with pytest.raises(PluginError, match=r"did not open in 0\.1 seconds"):
            await build()
    assert not freed.is_set()
    answers.set()
    assert await anyio.to_thread.run_sync(freed.wait, 10)
    assert mounted == []


# ── The source ────────────────────────────────────────────────────


@pytest.fixture
def root(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    monkeypatch.setattr(trusted_file, "_ROOT", tmp_path)
    tmp_path.chmod(0o755)
    (tmp_path / "srv").mkdir(mode=0o755)
    return tmp_path


OWNERS = Owners(frozenset({os.getuid()}), Path("/nix/store"))


def test_a_missing_directory_is_made_only_when_asked(root: Path) -> None:
    with pytest.raises(FileNotFoundError):
        open_trusted_directory(Path("/srv/a/b"), OWNERS)
    assert not (root / "srv/a").exists()
    for _ in range(2):
        os.close(open_trusted_directory(Path("/srv/a/b"), OWNERS, make=True))
    assert [(root / name).stat().st_mode & 0o777 for name in ("srv/a", "srv/a/b")] == [0o755, 0o700]


def test_nothing_is_made_where_others_can_write(root: Path) -> None:
    (root / "srv").chmod(0o777)
    with pytest.raises(UntrustedFileError, match="everybody can write '/srv'"):
        open_trusted_directory(Path("/srv/a"), OWNERS, make=True)
    assert not (root / "srv/a").exists()


def test_a_file_is_no_source(root: Path) -> None:
    (root / "srv/file").write_text("")
    with pytest.raises(UntrustedFileError, match="'/srv/file' is not a directory"):
        open_trusted_directory(Path("/srv/file"), OWNERS)
