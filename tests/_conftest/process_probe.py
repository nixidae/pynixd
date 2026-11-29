"""Record each child process a test started that still runs after the test's fixtures closed.

`test_logging` is autouse, so pytest sets it up before each fixture a test requests and tears it down
after them: at its teardown every store, server and builder the test opened has closed. A child of
the worker that runs then, and did not run when the test began, has outlived what started it: a
`nix-daemon`, an `ssh`, a builder. A session fixture that a test asks for starts its children during
that test, so it names them with `outlives_tests`.

A zombie is not counted: it has exited, and only its reaping waits on the loop.
"""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any, Final

LEFT_PROCESS: Final = "test_child_process_left_running"

_PROC: Final = Path("/proc")

_SESSION_LIVED: set[int] = set()


def outlives_tests(pid: int) -> None:
    """Mark *pid* as a child that lives past the test that started it, on purpose: a session fixture's."""
    _SESSION_LIVED.add(pid)


def _children(parent: int) -> dict[int, str]:
    """The live children of *parent*, with their command lines."""
    found: dict[int, str] = {}
    for entry in _PROC.iterdir():
        if not entry.name.isdigit():
            continue
        try:
            stat = (entry / "stat").read_text()
            cmdline = (entry / "cmdline").read_bytes()
        except OSError:
            continue  # it exited while we read
        # `comm` may hold spaces and parentheses; the fields after its last `)` are fixed.
        state, ppid = stat.rsplit(")", 1)[1].split()[:2]
        if int(ppid) == parent and state != "Z":
            found[int(entry.name)] = cmdline.replace(b"\0", b" ").decode(errors="replace").strip()
    return found


def begin() -> set[int]:
    """The worker's live children now."""
    return set(_children(os.getpid()))


def end(before: set[int]) -> list[dict[str, Any]]:
    """The worker's live children that were not in *before*, as events."""
    return [
        {"event": LEFT_PROCESS, "pid": pid, "cmdline": cmdline[:300]}
        for pid, cmdline in _children(os.getpid()).items()
        if pid not in before and pid not in _SESSION_LIVED
    ]
