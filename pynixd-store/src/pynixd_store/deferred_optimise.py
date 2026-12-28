"""``auto-optimise-store`` for built outputs after the build answers: one pass at a time, off the build's path.

Linking the 1.18M files of a Domicile output took 94 s before its build answered (nixidae/nixidae#2186). With
:attr:`StoreEngine.optimiser <pynixd_store.engine.StoreEngine.optimiser>` set, the build registers its outputs
with a row each in ``PynixdOptimiseQueue``, in the registration's transaction, and this pass links them later.

The pass hashes each file when it links it. A name stored at the build would go stale when the path is deleted
and built again before the pass, and :func:`optimise._share <pynixd_store.optimise._share>` checks only the size.

For each queued path it holds a temporary root and the path's lock, then checks the path is still valid. The root
keeps a collection from deleting files the pass is linking: a ``.links`` entry made for a deleted file keeps one
name, and an automatic collection, which looks up only the entries of the files it deletes, never frees it.

The pass waits while a build runs on the store, before each path and before each batch of files in the walk: both
read one disk, and in run 30 the pass doubled the next build's 49 s unpack (nixidae/nixidae#2203). A running build
already holds its outputs' locks, so it never waits for the lock of the path the pass holds. On a store that always
builds, the pass links in the gaps between builds; until then the paths only take more room.

A peer may pull an output as a delta before the pass reaches it: :meth:`StoreEngine.outgoing
<pynixd_store.engine.StoreEngine.outgoing>` then hashes each file the index does not name yet, on the same disk.
"""

from __future__ import annotations

import time
from dataclasses import dataclass
from typing import TYPE_CHECKING, Final

import anyio
import anyio.from_thread
import anyio.to_thread
import structlog

from . import native, optimise

if TYPE_CHECKING:
    from collections.abc import Callable
    from pathlib import Path

    from .active_builds import ActiveBuilds
    from .engine import StoreEngine

log = structlog.get_logger(__name__)

_BATCH: Final = 100
"""Queued paths read at once. A row is a whole store path, so a batch is minutes of linking."""

_RECOVERED: Final = 100_000
"""Queued paths a start reads as left by the last run: more than any store holds."""


def _link(
    real: Path,
    real_store_dir: Path,
    links_dir: Path,
    checkpoint: Callable[[], None],
    *,
    recovered: bool,
    shared: optimise.SharedFiles | None,
) -> tuple[optimise.OptimiseStats, int]:
    restored = optimise.restore_directories(real) if recovered else 0
    links_dir.mkdir(parents=True, exist_ok=True)
    stats = optimise.OptimiseStats()
    optimise.optimise_tree(
        real,
        real_store_dir=real_store_dir,
        links_dir=links_dir,
        stats=stats,
        threads=native.threads(),
        checkpoint=checkpoint,
        shared=shared,
    )
    return stats, restored


async def _wait_for_builds(builds: ActiveBuilds, progress: OptimiseProgress) -> None:
    if not builds.busy:
        return
    started = time.monotonic()
    progress.waiting = True
    try:
        await builds.wait_idle()
    finally:
        progress.waiting = False
        progress.wait_seconds += time.monotonic() - started


def yield_to_builds(builds: ActiveBuilds, progress: OptimiseProgress) -> Callable[[], None]:
    """The walk's checkpoint, called in its worker thread before each batch: cancellation, then a wait while a build
    runs. Without a build it reads one flag and never enters the loop."""

    def checkpoint() -> None:
        anyio.from_thread.check_cancelled()
        if builds.busy:
            anyio.from_thread.run(_wait_for_builds, builds, progress)

    return checkpoint


@dataclass(slots=True)
class OptimiseProgress:
    """What the pass linked since the store started, and its last drain, for ``pynixd state``.

    The pass runs after the build answers, so the build's span cannot carry it. Times are wall clock, to line up with
    the controller's logs and spans.
    """

    busy: bool = False
    paths: int = 0
    files_linked: int = 0
    bytes_freed: int = 0
    link_seconds: float = 0.0
    """Time spent linking paths, the waits for their locks and for builds left out."""
    waiting: bool = False
    """The pass waits for the store's builds to end."""
    wait_seconds: float = 0.0
    """Time the pass waited for builds."""
    drain_started_at: float | None = None
    drain_finished_at: float | None = None
    """``None`` while the first drain runs; a later drain leaves the last one's time until it ends."""


class DeferredOptimiser:
    """The queue's one worker. :meth:`run` is the engine owner's task; :meth:`drain` links what is queued now."""

    def __init__(self, engine: StoreEngine) -> None:
        self._engine = engine
        self.progress = OptimiseProgress()
        self._woken = anyio.Event()
        self._settled = anyio.Event()
        self._wakes = 0
        self._lock = anyio.Lock()
        self._recovered: set[str] = set()

    def wake(self) -> None:
        """New rows are queued: the worker drains them."""
        self._wakes += 1
        if self._settled.is_set():
            self._settled = anyio.Event()
        self._woken.set()

    async def settled(self) -> None:
        """Return once a drain after the last :meth:`wake` found the queue empty."""
        await self._settled.wait()

    async def recover(self) -> None:
        """Note the rows a previous run left: a crash may have left a directory of theirs writable."""
        self._recovered = set(await self._engine.db.optimise_queue.pending(_RECOVERED))
        if self._recovered:
            log.info("deferred_optimise_recovered", paths=len(self._recovered))

    async def run(self) -> None:
        await self.recover()
        while True:
            try:
                await self.drain()
            except Exception:
                # The rows stay queued; the next wake, or the next start, tries them again.
                log.exception("deferred_optimise_failed")
            await self._woken.wait()
            self._woken = anyio.Event()

    async def drain(self) -> None:
        """Link every queued path, oldest first, until the queue is empty."""
        queue = self._engine.db.optimise_queue
        progress = self.progress
        async with self._lock:
            progress.busy = True
            progress.drain_started_at = time.time()
            try:
                # A wake after a read found the queue empty may name a row that read missed: read again.
                while True:
                    wakes = self._wakes
                    while paths := await queue.pending(_BATCH):
                        for path in paths:
                            await self._one(path)
                            await queue.done([path])
                    if self._wakes == wakes:
                        break
            finally:
                progress.busy = False
                progress.drain_finished_at = time.time()
            self._settled.set()

    async def _one(self, path: str) -> None:
        engine = self._engine
        progress = self.progress
        await _wait_for_builds(engine.active_builds, progress)
        roots = engine.temp_roots()
        try:
            if not await roots.add(path):
                log.warning("deferred_optimise_no_temp_root", path=path)
                return
            async with engine.content.hold(path):
                if not await engine.is_valid_path_uncached(path):
                    return
                started = time.monotonic()
                waited = progress.wait_seconds
                layout = engine.layout
                checkpoint = yield_to_builds(engine.active_builds, progress)
                shared = optimise.SharedFiles() if engine.db.synchronous != "OFF" else None
                try:
                    stats, restored = await anyio.to_thread.run_sync(
                        lambda: _link(
                            layout.real_path(path),
                            layout.real_store_dir,
                            layout.links_dir,
                            checkpoint,
                            recovered=path in self._recovered,
                            shared=shared,
                        )
                    )
                except OSError:
                    # Under the root and the lock nothing removes the files. The row goes: linking is only a saving.
                    log.exception("deferred_optimise_path_failed", path=path)
                    return
                await engine.db.links.record(stats.created)
                self._recovered.discard(path)
                seconds = time.monotonic() - started - (progress.wait_seconds - waited)
                progress.paths += 1
                progress.files_linked += stats.files_linked
                progress.bytes_freed += stats.bytes_freed
                progress.link_seconds += seconds
                log.info(
                    "deferred_optimise_linked",
                    path=path,
                    files_linked=stats.files_linked,
                    bytes_freed=stats.bytes_freed,
                    directories_restored=restored,
                    seconds=round(seconds, 3),
                )
        finally:
            with anyio.CancelScope(shield=True):
                await roots.close()
