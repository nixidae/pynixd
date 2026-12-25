"""A limit on every build of this process that moves with what the machine's other work uses.

cgroup v2 weighs a cgroup against its siblings alone. ``builds`` has pynixd as its one sibling, so ``cpu.idle`` and
``io.weight`` there put builds behind pynixd, and say nothing about another service or another pod. What a process may
write in its own delegation, and what counts against all others, is a limit. So each of :mod:`memory_floor
<pynixd_store.builder.memory_floor>`, :mod:`cpu_yield <pynixd_store.builder.cpu_yield>` and :mod:`disk_yield
<pynixd_store.builder.disk_yield>` reads what the others use, and moves one. nixidae/nixidae#1544.
"""

from __future__ import annotations

import contextlib
from typing import TYPE_CHECKING, Final

import anyio
import anyio.to_thread

from . import cgroup

if TYPE_CHECKING:
    from collections.abc import Callable
    from pathlib import Path

IDLE_SECONDS: Final = 0.5
"""Seconds between two moves while no build runs: the next one starts under the last limit."""
LIFT_SECONDS: Final = 5.0
"""The bound on lifting a limit when its loop ends."""


class Limit:
    """A limit's file, written only when the limit changes.

    A write is no harmless repeat. One to ``cpu.max`` forgives what the cgroup ran over its quota and wakes its throttled
    tasks: at ten writes each second, builds with 0.05 of a core used a whole one. One to ``io.max`` starts the wait of a
    held I/O again: one that has to wait for longer than the time between two writes never left.
    """

    def __init__(self, path: Path) -> None:
        self._path = path
        self._written = ""

    def write(self, text: str) -> None:
        if text != self._written:
            self._path.write_text(text)
            self._written = text


def busy(builds: Path) -> bool:
    """Whether a build runs in *builds*."""
    return cgroup.fields((builds / "cgroup.events").read_text())["populated"] == 1


async def steer(
    builds: Path,
    step: Callable[[], None],
    lift: Callable[[], None] | None,
    seconds: float,
    idle_seconds: float,
) -> None:
    """Call *step* every *seconds* while a build runs, every *idle_seconds* while none does, until cancelled; then *lift*.

    No kernel event says that other work wants more of a machine, so this polls. *step* blocks: it runs in a thread.
    """
    try:
        while True:
            await anyio.to_thread.run_sync(step)
            running = await anyio.to_thread.run_sync(busy, builds)
            await anyio.sleep(seconds if running else idle_seconds)
    finally:
        if lift is not None:
            with anyio.move_on_after(LIFT_SECONDS, shield=True):
                await anyio.to_thread.run_sync(_lifted, lift)


def _lifted(lift: Callable[[], None]) -> None:
    with contextlib.suppress(OSError):
        lift()
