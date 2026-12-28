"""Have the kernel swap only as its last resort while builds run (nixidae/nixidae#2208).

The memory floor leaves nothing for which the kernel must swap, and it swaps all the same. A build that writes 1 MiB at a
time wants one block of that size for the page cache. When free memory is in pieces, ``kswapd`` frees pages until it has
such a block, and takes idle memory of other work too, with 2.4 GiB available. No cgroup file stops that for work outside
the cgroup. Two settings of the machine do, together: ``vm.swappiness`` at 1, and the multi-generational LRU off.

- Not ``vm.swappiness`` at 0: the kernel then kills a service that reaches its own ``memory.max`` and could have swapped,
  while the machine has memory free.
- Not 1 alone: the multi-generational LRU still swapped out up to 654 MiB. Without it, the kernel takes page cache for as
  long as there is enough, and 1 rounds the share of idle memory down to nothing.
"""

from __future__ import annotations

import contextlib
import fcntl
import json
import os
import time
from functools import partial
from typing import TYPE_CHECKING, Final

import anyio
import anyio.to_thread
import structlog

from . import cgroup
from .memory_floor import AFTER_SECONDS, SAMPLE_SECONDS
from .steer import busy, steer

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator
    from pathlib import Path

LEAST_DIRTY: Final = 16 * 1024 * 1024
"""More unwritten page cache than this, and pynixd copies into or out of its store, which is a write like a build's."""
SWAPPINESS: Final = "swappiness"
LRU_GEN: Final = "lru_gen"
HELD: Final = {SWAPPINESS: 1, LRU_GEN: 0}
"""What each setting is while builds run."""
MOST: Final = {SWAPPINESS: 200, LRU_GEN: 7}
"""The highest value that the kernel takes for each setting. The lowest is 0."""
SAVED_BYTES: Final = 4096
"""More than :class:`SwapHold` ever writes to its file."""

_log = structlog.get_logger(__name__)


def saved_values(saved: Path) -> dict[str, int]:
    """The settings in *saved*, without what no :class:`SwapHold` wrote there.

    Whoever ran in an earlier builder could write the file, and an error here would end each later one.
    """
    with saved.open("rb") as file:
        text = file.read(SAVED_BYTES)
    if not text:
        return {}
    try:
        values = json.loads(text)
    except (ValueError, RecursionError):
        values = None
    if not isinstance(values, dict):
        _log.warning("swap_hold_saved_unreadable", path=str(saved))
        return {}
    good = {
        name: values[name] for name, most in MOST.items() if type(values.get(name)) is int and 0 <= values[name] <= most
    }
    if good != values:
        _log.warning("swap_hold_saved_refused", path=str(saved), kept=good)
    return good


def works(builds: Path, own: Path) -> bool:
    """Whether a build runs in *builds*, or pynixd, whose cgroup *own* is, copies into or out of its store."""
    if busy(builds):
        return True
    # Of pynixd and its builds together, where they are one below the other.
    stat = cgroup.fields((own / "memory.stat").read_text())
    return stat["file_dirty"] >= LEAST_DIRTY


class SwapHold:
    """Holds *swappiness* (``vm.swappiness``) and *lru_gen* (``/sys/kernel/mm/lru_gen/enabled``) at :data:`HELD`.

    It holds them while *works*, and for :data:`AFTER_SECONDS` more. *saved* has the machine's own values meanwhile, and
    is empty without the hold: the next one restores what a killed one left. Two of them may share it, as at the update of a builder. So each locks it while it reads or moves the
    settings: the kernel sets the bits of ``lru_gen/enabled`` one by one, and a read during another's write of 7 often
    gives 1.
    """

    def __init__(self, works: Callable[[], bool], swappiness: Path, lru_gen: Path, saved: Path | None) -> None:
        self._works, self._saved = works, saved
        # A kernel without the multi-generational LRU has no file for it.
        self._files = {name: path for name, path in ((SWAPPINESS, swappiness), (LRU_GEN, lru_gen)) if path.exists()}
        self._until = 0.0
        self._own: dict[str, int] = {}
        """What to write back."""
        if saved is not None and saved.exists():
            self._own = saved_values(saved)

    @property
    def on(self) -> bool:
        """Whether a later step has something to write back."""
        return bool(self._own) or time.monotonic() < self._until

    def _read(self, name: str) -> int:
        return int(self._files[name].read_text(), 0)  # `lru_gen/enabled` is hexadecimal

    def step(self) -> None:
        if self._works():
            self._until = time.monotonic() + AFTER_SECONDS
        if time.monotonic() < self._until:
            with self._alone():
                self._hold()
        else:
            self.lift()

    def _hold(self) -> None:
        now = {name: self._read(name) for name in self._files}
        if now[SWAPPINESS] == 0:
            return  # An administrator's choice, and nothing is swapped.
        moved = {name: value for name, value in now.items() if value != HELD[name]}
        if moved:
            self._own |= moved
            self._save()
            for name in moved:
                self._files[name].write_text(str(HELD[name]))

    def lift(self) -> None:
        """Give the machine its own values back, once: another pynixd may hold them too."""
        if not self._own:
            return
        with self._alone():
            self._restore()

    @contextlib.contextmanager
    def _alone(self) -> Iterator[None]:
        if self._saved is None:
            yield
            return
        with self._saved.open("a") as file:
            fcntl.flock(file, fcntl.LOCK_EX)
            yield

    def _restore(self) -> None:
        for name, value in self._own.items():
            if name in self._files and self._read(name) == HELD[name]:
                self._files[name].write_text(str(value))
        self._own = {}
        self._save()

    def _save(self) -> None:
        """In one write over the old text. Emptied first, a pynixd that is killed between the two loses the machine's values."""
        if self._saved is None:
            return
        text = json.dumps(self._own).encode() if self._own else b""
        with self._saved.open("r+b", buffering=0) as file:
            file.write(text.ljust(self._saved.stat().st_size) if text else text)
            file.truncate(len(text))


async def keep(swappiness: Path, lru_gen: Path, saved: Path | None) -> None:
    """Hold the settings while builds of this process run, until cancelled; return at once where it cannot."""
    builds = await anyio.to_thread.run_sync(cgroup.builds)
    if builds is None:
        _log.warning("swap_hold_off", reason="no delegated cgroup with a memory controller")
        return
    for file in (swappiness, lru_gen):
        missing = file is lru_gen and not await anyio.Path(file).exists()
        if not missing and not await anyio.to_thread.run_sync(os.access, file, os.R_OK | os.W_OK):
            _log.warning("swap_hold_off", reason="pynixd may not write the file", path=str(file))
            return
    own = await anyio.to_thread.run_sync(cgroup.daemon, builds)
    hold = await anyio.to_thread.run_sync(SwapHold, partial(works, builds, own), swappiness, lru_gen, saved)
    _log.info("swap_hold_on", swappiness=str(swappiness), lru_gen=str(lru_gen))
    # As often without a build: the next one may write before a slower look sees it.
    await steer(builds, hold.step, hold.lift, SAMPLE_SECONDS, SAMPLE_SECONDS)
