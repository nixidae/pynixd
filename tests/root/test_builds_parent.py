"""Builds below a cgroup that the machine's administrator made, outside pynixd's own (nixidae/nixidae#2324)."""

from __future__ import annotations

import os
import signal
import subprocess
from pathlib import Path
from typing import TYPE_CHECKING

import pytest

from pynixd.config import PressureSettings
from pynixd_store.builder import cgroup
from tests._conftest.helpers import rmtree_robust
from tests._conftest.reference_daemon import Side, serve
from tests.conftest import NIX_BIN, make_test_spec, run_subproc
from tests.root._own import ROOT

if TYPE_CHECKING:
    from collections.abc import Iterator

HERE = ROOT / "builds-parent"

pytestmark = pytest.mark.skipif(os.geteuid() != 0, reason="root makes the cgroup")

WORK = (
    'derivation { name = "work-%s"; system = builtins.currentSystem; builder = "/bin/sh"; '
    'args = [ "-c" "i=0; while [ $i -lt 100000 ]; do i=$((i+1)); done; echo done > $out" ]; }'
)


@pytest.fixture
def parent(monkeypatch: pytest.MonkeyPatch) -> Iterator[Path]:
    """What a systemd service with ``Delegate=`` and ``DelegateSubgroup=holder`` has."""
    rmtree_robust(HERE)
    monkeypatch.setattr(cgroup, "_placed", None)
    monkeypatch.setattr(cgroup, "_lock", None)
    enable = " ".join(f"+{name}" for name in cgroup.CONTROLLERS)
    (cgroup.ROOT / "cgroup.subtree_control").write_text(enable)
    path = cgroup.ROOT / f"builds-parent-{ROOT.name}"
    (path / "holder").mkdir(parents=True)
    with subprocess.Popen(["sleep", "600"]) as holder:
        (path / "holder/cgroup.procs").write_text(str(holder.pid))
        yield path
        assert holder.poll() is None, "pynixd ended a process that is not its own"
        (path / "cgroup.kill").write_text("1")
    if (lock := cgroup._lock) is not None:
        os.close(lock)
    assert cgroup._remove_tree(path)


async def _build(url: str, name: str) -> tuple[int, str]:
    rc, _out, err, _both = await run_subproc(
        [NIX_BIN, "build", "--store", url, "--impure", "--no-link", "--expr", WORK % name], expected_retcode=None
    )
    return rc, err


async def test_builds_run_below_the_named_cgroup_and_pynixd_does_not(
    tmp_path: Path, parent: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # `_own_builds` alone moves pynixd. The cgroup of this process says nothing: the suite's workers share one, and the
    # first build of another worker moves every process in it.
    moves: list[str] = []
    monkeypatch.setattr(cgroup, "_own_builds", lambda: moves.append("moved"))
    spec = make_test_spec(store_path=HERE / "store", no_probe=True, pressure=PressureSettings(builds_parent=parent))
    async with serve(Side.pynixd, spec, tmp_path / "pynixd.sock"):
        url = f"unix://{tmp_path}/pynixd.sock?root={HERE}/store"
        placed = cgroup.placed()
        assert placed is not None and placed.parent == parent
        rc, err = await _build(url, "below")
        assert rc == 0, err
        used = cgroup.fields((placed / "cpu.stat").read_text())["usage_usec"]
        assert used > 0, "the build ran elsewhere"
        assert not moves, "pynixd left the cgroup it started in"
        own = cgroup.own_cgroup(Path("/proc/self/cgroup").read_text())
        assert own is not None
        assert not (cgroup.ROOT / own.lstrip("/")).is_relative_to(parent), "pynixd is among its builds"

        # As a stop of the unit does: a build outside it would have the weight of pynixd.
        placed.rmdir()
        rc, err = await _build(url, "without")
        assert rc != 0
        assert "no cgroup for the build" in err


async def test_the_store_does_not_start_without_the_named_cgroup(tmp_path: Path) -> None:
    missing = cgroup.ROOT / "no-such.slice"
    spec = make_test_spec(store_path=HERE / "store", no_probe=True, pressure=PressureSettings(builds_parent=missing))
    with pytest.raises(BaseException, match=r"no-such\.slice"):
        async with serve(Side.pynixd, spec, tmp_path / "pynixd.sock"):
            pass


def test_the_next_pynixd_ends_what_a_killed_one_left(parent: Path) -> None:
    left = parent / f"{cgroup.PLACED_PREFIX}killed"
    build = left / "build-1-0"
    build.mkdir(parents=True)
    with subprocess.Popen(["sleep", "600"]) as orphan:
        (build / "cgroup.procs").write_text(str(orphan.pid))
        made = cgroup.place_below(parent)
        assert orphan.wait(10) == -signal.SIGKILL
    assert not left.exists()
    assert made.is_dir()


def test_a_cgroup_that_holds_a_process_itself_is_refused(parent: Path) -> None:
    """A unit without ``DelegateSubgroup=``: the kernel gives the children of such a cgroup no controller."""
    busy = parent / "busy"
    busy.mkdir()
    enable = " ".join(f"+{name}" for name in cgroup.CONTROLLERS)
    (parent / "cgroup.subtree_control").write_text(enable)
    with subprocess.Popen(["sleep", "600"]) as inside:
        (busy / "cgroup.procs").write_text(str(inside.pid))
        with pytest.raises(cgroup.CgroupParentError, match="holds processes itself"):
            cgroup.place_below(busy)
        inside.kill()
