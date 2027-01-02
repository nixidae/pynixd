"""Do for a pynixd what it may not do itself: free page cache of the machine's other work, and hold two settings of its
kernel while builds run.

Whoever writes a cgroup's ``memory.reclaim`` chooses the amount, and may have that cgroup swapped out. So a pynixd that
runs builds in a container gets no such file. :func:`serve` runs in a container of its own and holds the file. pynixd
chooses when, as it knows whether builds run, and :func:`serve` decides the rest: the amount is what the machine lacks of the floor, nothing is swapped, and
:class:`Cache <pynixd_store.builder.memory_floor.Cache>` waits while others read back what they lost. The settings are
those of :class:`SwapHold <pynixd_store.builder.swap_hold.SwapHold>`, at its values alone. The hold ends by itself when
pynixd is silent, so a killed one leaves nothing behind.

:class:`Request` is pynixd's end. A datagram says that the machine is short, or that builds run, and nothing else. It has
no answer, so pynixd never waits for the kernel, and there is no connection for a restart of either end to break.
"""

from __future__ import annotations

import contextlib
import socket
import time
from typing import TYPE_CHECKING, Final

import anyio.to_thread
import structlog

from . import cgroup, swap_hold
from .memory_floor import MEMINFO, SAMPLE_SECONDS, Cache, meminfo_bytes, swapless
from .steer import steer
from .swap_hold import SwapHold

if TYPE_CHECKING:
    from pathlib import Path

SHORT: Final = b"short"
"""The machine has less free memory than the floor."""
WORKS: Final = b"works"
"""Builds run, or pynixd copies into or out of its store (:func:`swap_hold.works <pynixd_store.builder.swap_hold.works>`)."""
LONGEST: Final = 16

_log = structlog.get_logger(__name__)


class Request:
    """Tells the :func:`serve` at *path* what the machine needs. ``free`` takes the place of a ``Cache`` of pynixd's own."""

    def __init__(self, path: Path) -> None:
        self._path = str(path)
        self._socket = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM | socket.SOCK_NONBLOCK)
        self._unheard = False

    def free(self, size: int) -> None:
        """Say that the machine is short, when *size* is more than nothing."""
        if size > 0:
            self._say(SHORT)

    async def hold_swap(self) -> None:
        """Say that builds of this process run for as long as they do, until cancelled; return at once where it cannot."""
        builds = await anyio.to_thread.run_sync(cgroup.builds)
        if builds is None:
            _log.warning("swap_hold_off", reason="no delegated cgroup with a memory controller")
            return
        own = await anyio.to_thread.run_sync(cgroup.daemon, builds)

        def step() -> None:
            if swap_hold.works(builds, own):
                self._say(WORKS)

        # As often without a build: the next one may write before a slower look sees it.
        await steer(builds, step, None, SAMPLE_SECONDS, SAMPLE_SECONDS)

    def _say(self, what: bytes) -> None:
        try:
            self._socket.sendto(what, self._path)
        except BlockingIOError:
            pass  # It has requests that it did not read yet, and the next step sends another.
        except OSError as e:
            if not self._unheard:
                _log.warning("machine_memory_unheard", path=self._path, error=str(e))
            self._unheard = True
            return
        if self._unheard:
            _log.info("machine_memory_heard", path=self._path)
        self._unheard = False


class Server:
    """Does what whoever writes to *path* asks for.

    Page cache goes through *cache*, until *floor* bytes of the machine are free; ``None``: it frees none. *swap* names the
    files of a :class:`SwapHold`, in its order; ``None``: it holds nothing.
    """

    def __init__(
        self, path: Path, cache: Cache | None, floor: int, swap: tuple[Path, Path, Path | None] | None
    ) -> None:
        self._cache, self._floor = cache, floor
        self._works = False
        self._hold = None if swap is None else SwapHold(lambda: self._works, *swap)
        path.unlink(missing_ok=True)
        self._socket = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM)
        self._socket.bind(str(path))
        path.chmod(0o600)

    def step(self) -> None:
        """Take every request that is there, and serve each kind once. Without one it waits, unless it holds a setting."""
        said = self._requests()
        self._works = WORKS in said
        if self._hold is not None:
            self._hold.step()
        if SHORT in said and self._cache is not None:
            self._cache.free(self._floor - meminfo_bytes(MEMINFO.read_text(), "MemFree"))

    def _requests(self) -> set[bytes]:
        said = set()
        if self._hold is None or not self._hold.on:
            said.add(self._socket.recv(LONGEST))
        with contextlib.suppress(BlockingIOError):
            while True:
                said.add(self._socket.recv(LONGEST, socket.MSG_DONTWAIT))
        return said

    def close(self) -> None:
        """Give the machine its own settings back."""
        if self._hold is not None:
            self._hold.lift()
        self._socket.close()


def serve(path: Path, reclaim: Path, floor: int, swap: tuple[Path, Path, Path | None] | None) -> None:
    """Run a :class:`Server` for ever, at most one step each :data:`SAMPLE_SECONDS`, however many requests come."""
    cache = Cache(reclaim, floor)
    if (reason := swapless(reclaim)) is not None:
        _log.warning("memory_floor_may_swap", reason=reason, path=str(reclaim))
        cache = None
    with contextlib.closing(Server(path, cache, floor, swap)) as server:
        _log.info("machine_memory_on", path=str(path), floor_bytes=floor, holds_swap=swap is not None)
        while True:
            server.step()
            time.sleep(SAMPLE_SECONDS)
