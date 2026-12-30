"""An output below a directory that became a symlink (`_check_way` in `pynixd_store/builder/outputs.py`)."""

from __future__ import annotations

import os
from typing import TYPE_CHECKING

import pytest

from nix_daemon_protocol.derivation_output import DerivationOutput
from nix_daemon_protocol.store_path import StorePath
from pynixd_store.builder import outputs
from pynixd_store.builder.outputs import BuildFailure

if TYPE_CHECKING:
    from pathlib import Path

DRV = StorePath("/nix/store/0123456789abcdfghijklmnpqrsvwxyz-x.drv")
OUT = StorePath("/nix/store/1123456789abcdfghijklmnpqrsvwxyz-x")


def _collect(root: Path, *, check: bool = False) -> outputs.Collected:
    return outputs.collect_outputs(
        DRV,
        {"out": DerivationOutput(path=str(OUT))},
        scratch={"out": OUT},
        known={"out": OUT},
        drv_name="x",
        chroot_root=root,
        real_store_dir=root.parent / "real",
        store_dir="/nix/store",
        input_paths=set(),
        valid=set(),
        discard=set(),
        check=check,
    )


@pytest.mark.parametrize("check", [False, True])
@pytest.mark.parametrize("replaced", ["nix", "nix/store"])
def test_an_output_behind_a_link_is_the_hosts_and_is_rejected(tmp_path: Path, replaced: str, check: bool) -> None:
    root, host = tmp_path / "root", tmp_path / "host"
    (host / "nix/store").mkdir(parents=True)
    of_the_host = host / "nix/store" / OUT.name
    of_the_host.write_text("the host's")
    of_the_host.chmod(0o600)
    (root / replaced).parent.mkdir(parents=True)
    (root / replaced).symlink_to(host / replaced)

    with pytest.raises(BuildFailure, match="with a symlink; rejecting its outputs"):
        _collect(root, check=check)
    assert of_the_host.stat().st_mode & 0o777 == 0o600, "nothing changed the host's file"


def test_an_output_may_be_a_link_itself(tmp_path: Path) -> None:
    root = tmp_path / "root"
    (root / "nix/store").mkdir(parents=True)
    os.symlink("/nowhere", root / "nix/store" / OUT.name)
    assert list(_collect(root).infos) == ["out"]
