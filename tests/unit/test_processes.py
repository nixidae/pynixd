"""A process root names its unit, its session and its age: what tells a leak from a job (nixidae/nixidae#2018)."""

from __future__ import annotations

import os
from typing import TYPE_CHECKING

import pytest

from pynixd_store.processes import COMMAND_LENGTH, Process, boot_time, by_session, read_process, unit_of
from pynixd_store.root_labels import PROCESSES, Holder, label_roots
from tests.unit.temp_root_owner import live_temp_root

if TYPE_CHECKING:
    from pathlib import Path

BOOTED = 1_000_000
TICKS = os.sysconf("SC_CLK_TCK")
A, B, C = (f"0000000000000000000000000000000{n}-{name}" for n, name in ((1, "a"), (2, "b"), (3, "c")))


def _process(proc: Path, pid: int, *, session: int, started: int, unit: str, command: str, exe: Path) -> None:
    entry = proc / str(pid)
    (entry / "fd").mkdir(parents=True)
    (entry / "exe").symlink_to(exe)
    (entry / "maps").write_text("")
    (entry / "environ").write_bytes(b"")
    numbers = ["S", "1", str(pid), str(session), *["0"] * 15, str(started * TICKS), "0"]
    (entry / "stat").write_text(f"{pid} (a) b) {' '.join(numbers)}\n")
    (entry / "cgroup").write_text(f"0::/system.slice/{unit}\n")
    (entry / "cmdline").write_bytes(command.replace(" ", "\0").encode() + b"\0")


@pytest.mark.parametrize(
    ("cgroup", "unit"),
    [
        ("0::/system.slice/pynixd.service\n", "pynixd.service"),
        ("0::/user.slice/user-1000.slice/user@1000.service/app.slice/run-7.scope\n", "run-7.scope"),
        ("0::/system.slice/pynixd.service/builds/12\n", "pynixd.service"),
        ("0::/kubepods/pod1/abc\n", "abc"),
        ("0::/\n", ""),
        ("4:memory:/x\n1:name=systemd:/system.slice/a.service\n0::/\n", "a.service"),
        ("", ""),
    ],
)
def test_the_unit_is_the_innermost_service_or_scope(cgroup: str, unit: str) -> None:
    assert unit_of(cgroup) == unit


def test_this_process_reads_as_itself() -> None:
    """The offsets into ``stat``, against the kernel's own file."""
    from pathlib import Path  # noqa: PLC0415 -- the module needs it for types alone

    proc = Path("/proc")
    me = read_process(proc, os.getpid(), boot_time(proc))
    assert me is not None
    assert (me.pid, me.session) == (os.getpid(), os.getsid(0))
    assert "py" in me.command
    assert me.since > boot_time(proc) > 0


def test_a_session_under_one_unit_is_one_group() -> None:
    def process(pid: int, session: int, unit: str, since: int) -> Process:
        return Process(pid, session, unit, since, "")

    groups = by_session(
        [
            process(12, 10, "a.scope", 5),
            process(10, 10, "a.scope", 3),
            process(11, 10, "b.scope", 4),
            process(20, 0, "", 1),
            process(21, 0, "", 1),
        ]
    )
    assert sorted([process.pid for process in group] for group in groups) == [[10, 12], [11], [20], [21]]


def test_each_session_of_processes_is_a_root(tmp_path: Path) -> None:
    """Two sessions, one of two processes; and a temporary roots file per owner, one a client of this process."""
    store, state, proc = tmp_path / "store", tmp_path / "state", tmp_path / "proc"
    store.mkdir()
    for name in ("gcroots", "profiles", "temproots"):
        (state / name).mkdir(parents=True)
    proc.mkdir()
    (proc / "stat").write_text(f"cpu 0\nbtime {BOOTED}\n")
    long = "tool " + "x" * 300
    _process(proc, 10, session=10, started=100, unit="old.scope", command="python -m pytest", exe=store / A)
    _process(proc, 11, session=10, started=900, unit="old.scope", command="worker", exe=store / B)
    _process(proc, 12, session=12, started=950, unit="new.service", command=long, exe=store / A)

    with (
        live_temp_root(state, "12", f"{store / C}\0".encode()),
        live_temp_root(state, "9-pynixd-1", f"{store / C}\0".encode()),
    ):
        roots = label_roots(
            state, str(store), proc, host_root=None, holders={"9-pynixd-1": Holder("unix client u", 77)}
        )

    found = {root.label: root for root in roots}
    assert set(found) == {"proc:old.scope:10", "proc:new.service:12", "temproot:12", "temproot:9-pynixd-1"}
    old, new = found["proc:old.scope:10"], found["proc:new.service:12"]
    assert old.group == PROCESSES
    assert old.seeds == {str(store / A), str(store / B)}
    assert (old.since, old.detail) == (BOOTED + 100, "python -m pytest (and 1 more)")
    assert len(new.detail) == COMMAND_LENGTH
    assert (found["temproot:12"].since, found["temproot:12"].detail) == (BOOTED + 950, new.detail)
    assert (found["temproot:9-pynixd-1"].since, found["temproot:9-pynixd-1"].detail) == (77, "unix client u")
