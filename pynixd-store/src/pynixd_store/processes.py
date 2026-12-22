"""Who a process is: its unit, its session, its age and its command, from ``/proc``.

A row per process would change with every fork, and one row for all of them
hides a leak: three abandoned process trees held 12.8 GB as ``proc``
(nixidae/nixidae#2018). A session under one cgroup unit is stable, because a
fork keeps both.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Iterable

COMMAND_LENGTH = 160
"""A longer command is cut: a build's command line can hold every input."""


@dataclass(frozen=True, slots=True)
class Process:
    pid: int
    session: int
    """The pid of its session leader (``setsid``); ``0`` for one that has none in this pid namespace."""
    unit: str
    """The innermost systemd service or scope of its cgroup, else the cgroup's last name; empty for neither."""
    since: int
    """When it started, in seconds since the epoch."""
    command: str


def boot_time(proc_dir: Path) -> int:
    """``btime`` of ``/proc/stat``; ``0`` when it cannot be read."""
    try:
        lines = (proc_dir / "stat").read_text().splitlines()
    except OSError:
        return 0
    return next((int(line.split()[1]) for line in lines if line.startswith("btime ")), 0)


def unit_of(cgroup: str) -> str:
    """The unit in the text of ``/proc/<pid>/cgroup``: of the one v2 line, or of systemd's own v1 hierarchy."""
    paths = {}
    for line in cgroup.splitlines():
        number, _, rest = line.partition(":")
        controllers, _, path = rest.partition(":")
        paths["v2" if number == "0" else controllers] = path
    parts = Path(paths.get("name=systemd") or paths.get("v2") or "/").parts
    units = [part for part in parts if part.endswith((".service", ".scope"))]
    return units[-1] if units else (parts[-1] if len(parts) > 1 else "")


def read_process(proc_dir: Path, pid: int, booted: int) -> Process | None:
    """The process *pid*, or ``None`` when it ended or ``/proc`` does not say. *booted* is :func:`boot_time`."""
    entry = proc_dir / str(pid)
    try:
        # The name in parentheses may hold any byte, a parenthesis among them; the numbers follow the last one.
        head, _, tail = (entry / "stat").read_text(errors="replace").rpartition(")")
        numbers = tail.split()
        session, ticks = int(numbers[3]), int(numbers[19])
    except (OSError, IndexError, ValueError):
        return None
    try:
        unit = unit_of((entry / "cgroup").read_text(errors="replace"))
    except OSError:
        unit = ""
    try:
        words = (entry / "cmdline").read_bytes().rstrip(b"\0").replace(b"\0", b" ").decode(errors="replace")
    except OSError:
        words = ""
    command = " ".join(words.split()) or head.partition("(")[2]
    if len(command) > COMMAND_LENGTH:
        command = command[: COMMAND_LENGTH - 3] + "..."
    return Process(pid, session, unit, booted + ticks // os.sysconf("SC_CLK_TCK") if booted else 0, command)


def by_session(processes: Iterable[Process]) -> list[list[Process]]:
    """The processes of each session under one unit, the oldest first. One with no session is alone."""
    groups: dict[tuple[str, int], list[Process]] = {}
    for process in processes:
        groups.setdefault((process.unit, process.session or -process.pid), []).append(process)
    return [sorted(group, key=lambda process: (process.since, process.pid)) for group in groups.values()]
