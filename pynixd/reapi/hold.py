"""The roots of what clients know: no collector takes a path this server told a client about, while one is there.

Siso asks once for a blob and remembers the answer as long as it runs. A blob that is gone then fails the whole
build: ``Execute`` answers FAILED_PRECONDITION, which Siso neither retries nor runs locally (``run_remote.go``).
"""

from __future__ import annotations

import contextlib
from typing import TYPE_CHECKING, Final

import anyio

from ..exceptions import PynixdError

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable, Iterator

    from pynixd_store.temp_roots import TempRoots

LINGER_SECONDS: Final = 3600.0
"""How long the paths are held after the last client left: gRPC closes a connection idle for 30 minutes."""


class HoldError(PynixdError):
    """pynixd cannot write a temporary root."""


class Hold:
    """Temporary roots that live while a connection does, and :data:`LINGER_SECONDS` after the last one."""

    def __init__(self, session: Callable[[], TempRoots], linger: float = LINGER_SECONDS) -> None:
        self._session = session
        self._linger = linger
        self._roots = session()
        self._held: set[str] = set()
        self._connections = 0
        self._changed = anyio.Event()

    def connected(self) -> None:
        self._connections += 1
        self._notify()

    def disconnected(self) -> None:
        self._connections -= 1
        self._notify()

    @contextlib.contextmanager
    def using(self) -> Iterator[None]:
        """As a connection: an action runs on after its client left."""
        self.connected()
        try:
            yield
        finally:
            self.disconnected()

    def _notify(self) -> None:
        self._changed.set()
        self._changed = anyio.Event()

    async def add(self, paths: Iterable[str]) -> None:
        new = {path for path in paths if path not in self._held}
        if not new:
            return
        held, roots = self._held, self._roots
        if not await roots.add_many(new):
            raise HoldError(f"pynixd cannot write a temporary root for {min(new)}")
        held |= new

    async def run(self) -> None:
        """Let go of the paths once no client was there for the linger. Until cancelled."""
        while True:
            changed = self._changed
            if self._connections or not self._held:
                await changed.wait()
                continue
            with anyio.move_on_after(self._linger) as waited:
                await changed.wait()
            if waited.cancelled_caught and not self._connections:
                await self._let_go()

    async def _let_go(self) -> None:
        old, self._roots, self._held = self._roots, self._session(), set()
        await old.close()

    async def close(self) -> None:
        await self._roots.close()
