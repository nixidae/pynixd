"""Tell a build that gets nowhere for lack of memory by what it reads (``docs/design/builds-that-get-nowhere.md``).

The kernel drops the files of such a build, and the build reads them again at once. Memory pressure stays low, as the disk
answers fast.
"""

from __future__ import annotations

import contextlib
from dataclasses import dataclass
from typing import TYPE_CHECKING, Final

from pynixd_store.builder.cgroup import fields, io_bytes
from pynixd_store.builder.memory_floor import held_by

from .psi import BuildsSample, StuckBuild, reclaimable_bytes

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping
    from pathlib import Path

    from pynixd_store.active_builds import ActiveBuild

PART_SECONDS: Final = 600.0
PARTS: Final = 3
"""So many parts in a row have to show it. A kernel build read 3,251 GiB in ten minutes and was done after 17.5."""
TIMES: Final = 50
"""How many times what the builds here can hold, read in :data:`PARTS` parts, is no progress."""
LEAST_BYTES: Final = 100 * 2**30
"""Less than this is none. Good builds of 30 minutes or longer on dynhetz read at most 70 GiB in 30 minutes."""


@dataclass(frozen=True, slots=True)
class Used:
    """What a build read from a disk so far, and what it holds that the kernel cannot drop."""

    read_bytes: int | None
    """``None`` for a build in a VM: its guest drops and reads files below a limit of its own."""
    kept_bytes: int
    held_bytes: int = 0
    """What is missing from the memory that the kernel calls available: less than :attr:`kept_bytes` by the slab that it
    takes back."""


def used_by(builds: Iterable[ActiveBuild]) -> dict[Path, tuple[str, Used]]:
    """What each of *builds* used, by its cgroup, with its derivation; without those that have no cgroup. Blocking."""
    used = {}
    for build in builds:
        if build.cgroup is not None:
            # The build may have ended since: an open file of a removed cgroup answers ENODEV.
            with contextlib.suppress(OSError):
                read, _written = io_bytes((build.cgroup / "io.stat").read_text())
                current = int((build.cgroup / "memory.current").read_text())
                stat = fields((build.cgroup / "memory.stat").read_text())
                kept, missing = held_by(current, stat).kept, max(0, current - reclaimable_bytes(stat))
                used[build.cgroup] = build.derivation, Used(None if build.in_vm else read, kept, missing)
    return used


class _Watch:
    """One attempt of a build, part after part."""

    def __init__(self, read_bytes: int, now: float) -> None:
        self._began, self._before = now, read_bytes
        self._could_hold: list[int] = []
        self._parts: list[StuckBuild] = []

    def note(self, read_bytes: int, could_hold: int, now: float) -> None:
        self._could_hold.append(could_hold)
        if (passed := now - self._began) < PART_SECONDS:
            return
        if passed >= 2 * PART_SECONDS:
            self._parts.clear()  # Nobody looked for a while, so this is no part.
        else:
            # The mean: other work that ends for a moment leaves the builds much more than they have most of the time.
            hold = sum(self._could_hold) // len(self._could_hold)
            read = int((read_bytes - self._before) * PART_SECONDS / passed)
            self._parts = [*self._parts[1 - PARTS :], StuckBuild(read, hold)]
        self._began, self._before, self._could_hold = now, read_bytes, []

    @property
    def stuck(self) -> StuckBuild | None:
        if len(self._parts) < PARTS or any(
            part.read_bytes * PARTS <= max(LEAST_BYTES, TIMES * part.could_hold_bytes) for part in self._parts
        ):
            return None
        return StuckBuild(
            sum(part.read_bytes for part in self._parts), max(part.could_hold_bytes for part in self._parts)
        )


class ReadWatch:
    """The builds of one store."""

    def __init__(self) -> None:
        self._watches: dict[Path, _Watch] = {}

    def sample(self, used: Mapping[Path, tuple[str, Used]], available_bytes: int, now: float) -> BuildsSample:
        """What the builds of *used* hold, and :meth:`look`."""
        return BuildsSample(
            {name: one.held_bytes for name, one in used.values()}, self.look(used, available_bytes, now)
        )

    def look(self, used: Mapping[Path, tuple[str, Used]], available_bytes: int, now: float) -> dict[str, StuckBuild]:
        """The builds of *used* that get nowhere, by derivation. The builds here may use *available_bytes* more.

        An attempt that is new, such as one on fewer cores, has another cgroup and starts at no bytes.
        """
        could_hold = available_bytes + sum(one.kept_bytes for _name, one in used.values())
        before, self._watches = self._watches, {}
        stuck = {}
        for cgroup, (name, one) in used.items():
            if one.read_bytes is None:
                continue
            watch = self._watches[cgroup] = before.get(cgroup) or _Watch(one.read_bytes, now)
            watch.note(one.read_bytes, could_hold, now)
            if (found := watch.stuck) is not None:
                stuck[name] = found
        return stuck
