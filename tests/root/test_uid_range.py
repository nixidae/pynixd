"""pynixd's builder for a derivation that requires `uid-range`, as Nix's chroot builder.

The build takes a whole `auto-allocate-uids` slot, 65536 ids (`linux-derivation-builder.cc:444`), and its
builder is root in the sandbox (`sandboxUid`, `:430`) with `/sys` (`:841`) and a writable `/etc` (`:880`).
The guest's `root` suite runs these as root, in a QEMU guest: a container's read-only `/sys` refuses the
build's own. Anywhere else they skip.
"""

from __future__ import annotations

import contextlib
import os
import signal
import subprocess
from pathlib import Path
from typing import TYPE_CHECKING

import pytest

from pynixd_store.builder import cgroup
from tests._conftest.constants import _NO_PROBE_FEATURE_MATRIX
from tests._conftest.helpers import rmtree_robust
from tests._conftest.metrics import fallthroughs
from tests._conftest.nix_config import for_test_store
from tests._conftest.reference_daemon import Side, serve
from tests.conftest import NIX_BIN, make_test_spec, run_subproc

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

HERE = Path("/var/lib/pynixd-root-tests/uid-range")
IDS_PER_BUILD = 1 << 16
START_ID = 1
"""The lowest `start-id` Nix allows (`user-lock.cc:177`), so the slot fits a guest of 65537 ids too."""

pytestmark = pytest.mark.skipif(os.geteuid() != 0, reason="build users need root")

WHO = (
    'derivation { name = "range-who"; system = builtins.currentSystem; builder = "/bin/sh"; '
    'requiredSystemFeatures = [ "uid-range" ]; '
    'args = [ "-c" "read u < /proc/self/uid_map; read g < /proc/self/gid_map; '
    "test -d /sys/kernel && s=sys || s=nosys; echo x > /etc/probe && e=etc || e=noetc; "
    'echo $u / $g / $s / $e > $out; echo seen > /shared/by-builder" ]; }'
)


@pytest.fixture(autouse=True)
def _clean() -> None:
    rmtree_robust(HERE)


@contextlib.asynccontextmanager
async def _serve(tmp_path: Path, side: Side) -> AsyncIterator[str]:
    root = HERE / side.name / "store"
    socket = tmp_path / f"{side.name}.sock"
    nix_config = for_test_store(substituters=(), experimental_features=("auto-allocate-uids", "cgroups"))
    nix_config.auto_allocate_uids = True
    nix_config.start_id = START_ID
    nix_config.id_count = IDS_PER_BUILD
    # The guest's `nix.conf` names its features, and `uid-range` is not one (`getDefaultSystemFeatures`).
    nix_config.system_features = ["uid-range"]
    spec = make_test_spec(
        store_id="local",
        store_path=root,
        no_probe=True,
        feature_matrix={system: {*features, "uid-range"} for system, features in _NO_PROBE_FEATURE_MATRIX.items()},
        nix_config=nix_config,
    )
    async with serve(side, spec, socket):
        yield f"unix://{socket}?root={root}"


async def _build_who(tmp_path: Path, side: Side) -> tuple[str, os.stat_result, os.stat_result]:
    shared = HERE / f"shared-{side.name}"
    shared.mkdir(parents=True)
    shared.chmod(0o777)
    async with _serve(tmp_path, side) as url:
        rc, out, err, _both = await run_subproc(
            [
                NIX_BIN,
                "build",
                "--store",
                url,
                "--impure",
                "--no-link",
                "--print-out-paths",
                "--option",
                "extra-sandbox-paths",
                f"/shared={shared}",
                "--expr",
                WHO,
            ]
        )
    assert rc == 0, err
    real = HERE / side.name / "store" / out.strip().lstrip("/")
    return " ".join(real.read_text().split()), real.stat(), (shared / "by-builder").stat()


async def test_a_uid_range_build_is_root_over_a_whole_slot(tmp_path: Path) -> None:
    """Sandbox root maps to the slot's first uid, 65536 ids long, and gets `/sys` and a writable `/etc`."""
    before = fallthroughs("BuildDerivation")
    maps, output, written = await _build_who(tmp_path, Side.pynixd)

    assert fallthroughs("BuildDerivation") == before, "the daemon built the pynixd side's build"
    assert maps == f"0 {START_ID} {IDS_PER_BUILD} / 0 {START_ID} {IDS_PER_BUILD} / sys / etc"
    assert (written.st_uid, written.st_gid) == (START_ID, START_ID), "the slot's first uid did not write"
    assert output.st_uid == 0, "a registered output belongs to root"


async def test_a_uid_range_build_writes_what_the_daemons_writes(tmp_path: Path) -> None:
    there = await _build_who(tmp_path, Side.daemon)
    here = await _build_who(tmp_path, Side.pynixd)

    assert here[0] == there[0]
    assert (here[2].st_uid, here[2].st_gid) == (there[2].st_uid, there[2].st_gid)


FIXED = (
    'derivation { name = "range-fixed"; system = builtins.currentSystem; builder = "/bin/sh"; '
    'requiredSystemFeatures = [ "uid-range" ]; outputHashMode = "flat"; outputHashAlgo = "sha256"; '
    'outputHash = "96cb2f272d519ff60e8963d1431afd3c4b78b42224e2c22cee01bf075cc7ec63"; '
    'args = [ "-c" "test -d /sys/kernel && echo fod > $out" ]; }'
)


async def _build_fixed(tmp_path: Path, side: Side) -> tuple[int, str]:
    async with _serve(tmp_path, side) as url:
        rc, _out, err, _both = await run_subproc(
            [NIX_BIN, "build", "--store", url, "--impure", "--no-link", "--expr", FIXED], expected_retcode=None
        )
    return rc, err


async def test_a_fixed_output_uid_range_build_fails_on_sys_as_nixs_does(tmp_path: Path) -> None:
    """NIX-DEFECT (#23): `linux-derivation-builder.cc:841` mounts a sysfs for every `uid-range` build, and a
    fixed-output build keeps the host's network (`:576`). The kernel mounts a sysfs only for the owner of the
    network namespace, so Nix fails such a build with EPERM. pynixd copies the failure: it binds the host's
    `/sys` only for a build that a derivation plugin gave the network, an experiment a store turns on
    (`child.py`; the network cases of `test_containerfile.py`). Lillecarl/nix#453."""
    rc, err = await _build_fixed(tmp_path, Side.daemon)
    assert rc != 0, "Nix built it: the defect is fixed, and this test can compare the two"
    assert "mounting /sys" in err, err

    rc, err = await _build_fixed(tmp_path, Side.pynixd)
    assert rc != 0, "pynixd gave the host's /sys to a build that no plugin opened"
    assert "/sys': Operation not permitted" in err, err


async def test_the_cgroups_a_build_made_go_with_it() -> None:
    """A `uid-range` build owns its cgroup, and systemd in it makes more. The kernel removes no cgroup with children.
    `destroyCgroup` (`cgroup.cc:80`) goes through them first. nixidae/nixidae#2286."""
    async with cgroup.build_cgroup() as build:
        assert build is not None, "this suite gives pynixd a delegated cgroup"
        deepest = build / "system.slice" / "a.service"
        deepest.mkdir(parents=True)
        (build / "init.scope").mkdir()
        with subprocess.Popen(["sleep", "600"]) as left:
            (deepest / "cgroup.procs").write_text(str(left.pid))
            assert build.is_dir()
            (build / "cgroup.kill").write_text("1")
            assert left.wait(10) == -signal.SIGKILL
    assert not build.exists()
