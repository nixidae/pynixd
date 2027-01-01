"""Builds below a cgroup that the machine's administrator made, outside pynixd's own (nixidae/nixidae#2324)."""

from __future__ import annotations

import os
import signal
import subprocess
import sys
from pathlib import Path
from typing import TYPE_CHECKING

import anyio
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
def parent(service: tuple[Path, subprocess.Popen[bytes]]) -> Iterator[Path]:
    path, holder = service
    yield path
    assert holder.poll() is None, "pynixd ended a process that is not its own"


@pytest.fixture
def service(monkeypatch: pytest.MonkeyPatch) -> Iterator[tuple[Path, subprocess.Popen[bytes]]]:
    """What a systemd service with ``Delegate=`` and ``DelegateSubgroup=holder`` has, and its process."""
    rmtree_robust(HERE)
    monkeypatch.setattr(cgroup, "_placed", None)
    monkeypatch.setattr(cgroup, "_lock", None)
    enable = " ".join(f"+{name}" for name in cgroup.CONTROLLERS)
    (cgroup.ROOT / "cgroup.subtree_control").write_text(enable)
    path = cgroup.ROOT / f"builds-parent-{ROOT.name}"
    (path / "holder").mkdir(parents=True)
    with subprocess.Popen(["sleep", "600"]) as holder:
        (path / "holder/cgroup.procs").write_text(str(holder.pid))
        yield path, holder
        (path / "cgroup.kill").write_text("1")
    if (lock := cgroup._lock) is not None:
        os.close(lock)
    assert cgroup._remove_tree(path)


async def _build(url: str, name: str) -> tuple[int, str]:
    """Build :data:`WORK`; one whose *name* starts with ``ENDLESS`` never ends by itself."""
    work = (WORK % name).replace("$i -lt 100000", "1") if name.startswith("ENDLESS") else WORK % name
    rc, _out, err, _both = await run_subproc(
        [NIX_BIN, "build", "--store", url, "--impure", "--no-link", "--expr", work], expected_retcode=None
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


@pytest.mark.parametrize("removed", [False, True], ids=["cgroup-left", "cgroup-gone"])
@pytest.mark.parametrize("sent", [signal.SIGTERM, signal.SIGKILL])
async def test_a_build_that_the_stop_of_the_service_killed_is_the_machines_fault(
    tmp_path: Path, service: tuple[Path, subprocess.Popen[bytes]], sent: signal.Signals, removed: bool
) -> None:
    """`builder failed due to signal 15 (Terminated)` is a failure of the derivation, and no other builder gets it.
    systemd removes the cgroup at once, and the read of what the build used then failed. nixidae/nixidae#2361."""
    parent, holder = service
    spec = make_test_spec(store_path=HERE / "store", no_probe=True, pressure=PressureSettings(builds_parent=parent))
    answers: list[tuple[int, str]] = []
    async with serve(Side.pynixd, spec, tmp_path / "pynixd.sock"):
        url = f"unix://{tmp_path}/pynixd.sock?root={HERE}/store"
        placed = cgroup.placed()
        assert placed is not None

        async def builds(name: str) -> None:
            answers.append(await _build(url, name))

        async def running() -> list[int]:
            with anyio.fail_after(30):
                while True:
                    files = [*placed.glob("build-*/cgroup.procs")]
                    if pids := [int(pid) for file in files for pid in file.read_text().split()]:
                        return pids
                    await anyio.sleep(0.01)

        # The control: the service lives, so a kill is the build's own matter.
        async with anyio.create_task_group() as tg:
            tg.start_soon(builds, f"ENDLESS-alone-{sent}-{removed}")
            for pid in await running():
                os.kill(pid, sent)
        async with anyio.create_task_group() as tg:
            tg.start_soon(builds, f"ENDLESS-stopped-{sent}-{removed}")
            # As systemd does: each process of the service, in no order.
            for pid in [*await running(), holder.pid]:
                os.kill(pid, sent)
            holder.wait(10)
            if removed:
                with anyio.fail_after(10):
                    while not cgroup._remove_tree(placed):
                        await anyio.sleep(0.001)
    (alone, alone_said), (stopped, said) = answers
    assert alone != 0 and stopped != 0
    assert "failed due to signal" in alone_said and "service" not in alone_said
    assert "the service that holds the builds of this machine stopped" in said
    assert "signal" not in said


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


@pytest.mark.parametrize("limit", ["max", str(1 << 30)])
def test_the_kernel_keeps_pynixd_itself_out_of_swap(limit: str) -> None:
    """On real cgroups: the file is there only once the unit has given its children the controller (#2169)."""
    (cgroup.ROOT / "cgroup.subtree_control").write_text(" ".join(f"+{name}" for name in cgroup.CONTROLLERS))
    unit = cgroup.ROOT / f"no-swap-{ROOT.name}"
    unit.mkdir()
    (unit / "memory.high").write_text(limit)
    program = (
        "import os, pathlib, sys; unit = pathlib.Path(sys.argv[1]);"
        " (unit / 'cgroup.procs').write_text(str(os.getpid()));"
        " from pynixd_store.builder import cgroup;"
        " assert cgroup.builds() == unit / 'builds';"
        " print((unit / 'pynixd/memory.swap.max').read_text().strip())"
    )
    try:
        found = subprocess.run([sys.executable, "-c", program, str(unit)], capture_output=True, text=True, check=True)
    finally:
        assert cgroup._remove_tree(unit)
    assert found.stdout.strip() == ("max" if cgroup._memory_limited(cgroup.ROOT) or limit != "max" else "0")


async def test_pynixd_has_its_own_cgroup_from_the_start(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The kernel can swap out what pynixd got before it is in its own cgroup."""
    moves: list[str] = []
    monkeypatch.setattr(cgroup, "_placed", None)
    monkeypatch.setattr(cgroup, "_own_builds", lambda: moves.append("moved"))
    rmtree_robust(HERE)
    async with serve(Side.pynixd, make_test_spec(store_path=HERE / "store", no_probe=True), tmp_path / "pynixd.sock"):
        assert moves == ["moved"]
