"""AutoGC: `LocalStore::autoGC` (`gc.cc:1012`) for a store whose paths are on this machine's disk.

`min-free` measures this machine's disk, so a store with no files here has no AutoGC. The store's
wiring says when pynixd collects and when it builds: the service holds no route.
"""

from __future__ import annotations

import weakref
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

import anyio
import anyio.to_thread
import structlog

from nix_daemon_protocol.protocol import GCAction
from pynixd_store import collect
from pynixd_store.autogc import AutoGC, AutoGCSettings, free_space

from .session import current

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Mapping
    from pathlib import Path

    from nix_daemon_protocol.protocol import Verbosity
    from pynixd_store.engine import StoreEngine

    from .connection import ClientConn

log = structlog.get_logger(__name__)


async def _report(level: Verbosity, text: str) -> None:
    """A collection line of AutoGC, which no client asked for."""
    log.debug("auto_gc_line", level=level.name, text=text)


@dataclass
class AutoGcService:
    """The `LocalStore::autoGC` state of each client session, as each Nix worker keeps its own."""

    #: The store's Nix settings, where `min-free` and `max-free` are.
    config: Callable[[], Awaitable[Mapping[str, Any]]]  # Any: `nix config show --json` values have no fixed type
    #: The state of a new session.
    new_session: Callable[[], AutoGC]
    #: Whether pynixd collects this store (op 20). When the daemon collects, the daemon's worker runs `autoGC`.
    collects: Callable[[], bool]
    #: Whether pynixd builds into this store (op 36).
    builds: Callable[[], bool]
    _sessions: weakref.WeakKeyDictionary[ClientConn, AutoGC] = field(
        default_factory=weakref.WeakKeyDictionary, init=False, repr=False
    )

    @classmethod
    def on_disk(
        cls,
        engine: StoreEngine,
        store_dir: Path,
        spawn: Callable[[Callable[[], Awaitable[None]]], object],
        *,
        collects: Callable[[], bool],
        builds: Callable[[], bool],
    ) -> AutoGcService:
        """AutoGC over *engine*, measuring the disk that holds *store_dir*."""

        async def free() -> int:
            return await anyio.to_thread.run_sync(free_space, str(store_dir))

        async def collect_dead(max_freed: int, overrides: Mapping[str, str]) -> None:
            """The collection of `autoGC` (`gc.cc:1077`): the dead paths, until *max_freed* bytes are gone."""
            await engine.collect_garbage(
                collect.GCOptions(GCAction.DELETE_DEAD, max_freed=max_freed),
                settings=await engine.gc_settings(overrides),
                report=_report,
            )

        return cls(
            engine.nix_config,
            lambda: AutoGC(free=free, collect=collect_dead, spawn=spawn),
            collects,
            builds,
        )

    async def _session(self) -> tuple[AutoGC, AutoGCSettings, Mapping[str, str]] | None:
        """The session's AutoGC and its `min-free` settings; `None` when pynixd does not collect or `min-free` is 0."""
        conn = current().client
        if conn is None or not self.collects():
            return None
        overrides = conn.options.overrides if conn.options is not None else {}
        settings = AutoGCSettings.from_nix_config(await self.config(), overrides)
        if not settings.enabled:
            return None
        auto_gc = self._sessions.get(conn)
        if auto_gc is None:
            auto_gc = self._sessions[conn] = self.new_session()
        return auto_gc, settings, overrides

    async def before_import(self) -> None:
        """`autoGC()` before an import writes its NAR (`local-store.cc:1151`, `:1533`): it waits for a collection."""
        found = await self._session()
        if found is not None:
            auto_gc, settings, overrides = found
            await auto_gc.check(settings, overrides, wait=True)

    async def while_building(self) -> None:
        """`autoGC(false)` while a request builds (`worker.cc:294`): it starts a collection and does not wait.

        NIX-DEVIATION (#27): `Worker::run` checks at each pass of its loop,
        which wakes on a goal's output and at least every 10 s while
        `min-free` is set (`worker.cc:395`). A request of pynixd has no such
        loop, so this checks every `min-free-check-interval`, the rate limit
        of each check in Nix too. Free space has no notification to wait on.
        Measure a check that comes later than Nix's to reverse it.

        A build on the daemon route leaves this to the daemon's worker, which
        has the client's `min-free` and checks as it builds: both collecting
        took every dead path where Nix leaves one (`gc-auto.sh:44`).
        """
        if not self.builds():
            return
        found = await self._session()
        if found is None:
            return
        auto_gc, settings, overrides = found
        while True:
            await auto_gc.check(settings, overrides, wait=False)
            await anyio.sleep(max(settings.check_interval, 1))
