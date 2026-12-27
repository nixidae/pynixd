"""Record each child process a test started that still runs after the test's fixtures closed.

`test_logging` is autouse, so pytest sets it up before each fixture a test requests and tears it down
after them: at its teardown every store, server and builder the test opened has closed. A child of
the worker that runs then, and did not run when the test began, has outlived what started it: a
`nix-daemon`, an `ssh`, a builder. A session fixture that a test asks for starts its children during
that test, so it names them with `outlives_tests`.

A zombie is not counted: it has exited, and only its reaping waits on the loop. Nor is a process just before
that state: the kernel has taken its memory, so it runs no more code.
"""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any, Final

LEFT_PROCESS: Final = "test_child_process_left_running"

_PROC: Final = Path("/proc")

Process = tuple[int, int]
"""A pid and its start time (field 22 of `/proc/PID/stat`): the kernel gives a pid again, never both (#1689)."""

_SESSION_LIVED: set[Process] = set()


def exited(stat: str) -> bool:
    """Whether a `/proc/PID/stat` is of a zombie, or of a process whose memory is gone (`vsize`, field 23, is 0)."""
    fields = stat.rsplit(")", 1)[1].split()
    return fields[0] == "Z" or fields[20] == "0"


def _started(stat: str) -> tuple[str, int, int]:
    """The state, the parent and the start time of a `/proc/PID/stat`."""
    # `comm` may hold spaces and parentheses; the fields after its last `)` are fixed, from field 3.
    fields = stat.rsplit(")", 1)[1].split()
    return fields[0], int(fields[1]), int(fields[19])


def outlives_tests(pid: int) -> None:
    """Mark *pid* as a child that lives past the test that started it, on purpose: a session fixture's."""
    try:
        _, _, start = _started((_PROC / str(pid) / "stat").read_text())
    except OSError:
        return  # it has exited, and nothing can outlive a test as it
    _SESSION_LIVED.add((pid, start))


def _children(parent: int) -> dict[Process, str]:
    """The live children of *parent*, with their command lines."""
    found: dict[Process, str] = {}
    for entry in _PROC.iterdir():
        if not entry.name.isdigit():
            continue
        try:
            # `stat` last: an exit between the two reads then shows in it.
            cmdline = (entry / "cmdline").read_bytes()
            stat = (entry / "stat").read_text()
        except OSError:
            continue  # it exited while we read
        _, ppid, start = _started(stat)
        if ppid == parent and not exited(stat):
            found[int(entry.name), start] = cmdline.replace(b"\0", b" ").decode(errors="replace").strip()
    return found


def begin() -> set[Process]:
    """The worker's live children now."""
    return set(_children(os.getpid()))


def end(before: set[Process]) -> list[dict[str, Any]]:
    """The worker's live children that were not in *before*, as events."""
    return [
        {"event": LEFT_PROCESS, "pid": process[0], "cmdline": cmdline[:300]}
        for process, cmdline in _children(os.getpid()).items()
        if process not in before and process not in _SESSION_LIVED
    ]
