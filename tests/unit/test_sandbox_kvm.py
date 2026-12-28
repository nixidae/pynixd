"""pynixd's sandbox binds `/dev/kvm` into a build that requires `kvm`, on a store whose features name it.

Without it a QEMU or libkrun build finds no device (nixidae/nixidae#1648). `linux-derivation-builder.cc:755`
(Nix 2.35.6) reads the store's features alone, so every build there gets the device: a `NIX-DEVIATION` in
`local._binds`.
"""

from __future__ import annotations

import dataclasses
from typing import TYPE_CHECKING, cast

from pynixd_store.builder import local
from pynixd_store.builder.settings import BuildSettings
from pynixd_store.builder.site import KVM_DEVICE, BuildPaths, VmSite

if TYPE_CHECKING:
    from pathlib import Path

    import pytest

    from pynixd_store.builder.spec import ChildSpec
    from pynixd_store.builder.vm import BuildVm
    from pynixd_store.engine import StoreEngine


def _bound(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, features: set[str], *, requires: set[str], device: bool
) -> set[str]:
    kvm = tmp_path / "kvm"
    if device:
        kvm.touch()
    monkeypatch.setattr(local, "KVM_DEVICE", str(kvm))
    root = tmp_path / "root"
    (root / "etc").mkdir(parents=True)
    settings = dataclasses.replace(
        BuildSettings.from_nix_config({}, {"system": "x86_64-linux", "sandbox": "true"}),
        system_features=frozenset(features),
    )
    paths = BuildPaths(tmp_path, tmp_path / "build", tmp_path, root)
    # No input and no sandbox-paths closure: the engine is never asked for a path.
    binds = local._binds(
        cast("StoreEngine", None),
        paths,
        set(),
        set(),
        settings,
        sandboxed=True,
        required_features=requires,
        outputs=(),
    )
    return {target for target, _, _ in binds}


def test_a_build_that_requires_kvm_gets_the_device(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    bound = _bound(tmp_path, monkeypatch, {"kvm", "big-parallel"}, requires={"kvm"}, device=True)
    assert str(tmp_path / "kvm") in bound


def test_another_build_of_that_store_gets_none(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    bound = _bound(tmp_path, monkeypatch, {"kvm", "big-parallel"}, requires={"big-parallel"}, device=True)
    assert str(tmp_path / "kvm") not in bound


def test_a_store_without_kvm_binds_no_device(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    bound = _bound(tmp_path, monkeypatch, {"big-parallel"}, requires={"kvm"}, device=True)
    assert str(tmp_path / "kvm") not in bound


def test_a_host_without_the_device_binds_nothing_missing(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    assert str(tmp_path / "kvm") not in _bound(tmp_path, monkeypatch, {"kvm"}, requires={"kvm"}, device=False)


def test_a_build_in_the_vm_binds_no_host_device(tmp_path: Path) -> None:
    """The guest's `/dev` has no KVM, so the host's device is no source there (nixidae/nixidae#1666)."""
    spec = cast("ChildSpec", {"binds": [(KVM_DEVICE, KVM_DEVICE, False), ("/dev/null", "/dev/null", False)]})
    site = VmSite(cast("BuildVm", None), tmp_path, frozenset(), ())
    site.configure(spec, 0)
    assert spec["binds"] == [("/dev/null", "/dev/null", False)]
