"""What the worker threads are used for, and how long calls wait for one.

Every file call of every client goes through anyio's pool of 40 threads. A slow answer can mean that the pool is full, or that
one kind of work is slow, and from outside these look the same.

:class:`WorkerThreadUse` samples and does not wrap the calls: some 300 places call :func:`anyio.to_thread.run_sync`, and so do
anyio's own files. A limiter knows the tasks that hold a place, and such a task's innermost coroutine is anyio's own, with the
function that the thread runs. Each sample counts for the time since the last one, so short calls appear in proportion.

What the numbers do not have:

- The statements of the database: each SQLite connection has a thread of its own.
- A stall of the event loop. No call ends during it, so the sample after it would blame whatever held a thread then. It counts
  for :data:`LONGEST_SAMPLE_SECONDS` at most, and ``pynixd_event_loop_lag_*`` has the stall.
- An abandoned call: its thread runs on, and its place is free.
"""

from __future__ import annotations

import asyncio
import functools
import time
from collections import Counter
from typing import TYPE_CHECKING, Final, Literal, get_args

import anyio
import structlog

from . import metrics
from .health import await_chain
from .operation_parts import ANYIO_CALL

if TYPE_CHECKING:
    from collections.abc import Callable

log = structlog.get_logger(__name__)

__all__ = ["DEFAULT_LIMITER", "Use", "WorkerThreadUse", "use_of"]

Use = Literal["optimise", "lock", "sync", "build", "nar", "hash", "collection", "watch", "other"]
"""A fixed set: each is a series for each limiter. ``lock`` waits for a file lock. ``watch`` waits for a change of the garbage
collector roots, and holds one thread for as long as pynixd runs."""

DEFAULT_LIMITER: Final = "default"
SAMPLE_SECONDS: Final = 0.25
LONGEST_SAMPLE_SECONDS: Final = 2 * SAMPLE_SECONDS
SAMPLES_TO_REPORT: Final = 4
"""How many samples in a row find calls waiting before a log line says so."""

_BY_NAME: Final[dict[str, Use]] = {
    "PathLock.acquire": "lock",
    "wait_gc_lock_exclusive": "lock",
    "wait_gc_lock_shared": "lock",
    "KeyLock.open_key": "lock",
    "open_slot": "lock",
    "scan_store_dir": "collection",
    "list_links": "collection",
    "unlink_if_exists": "collection",
    "sync": "sync",
    "_sync": "sync",
    "sync_filesystem": "sync",
    "BackgroundSync._syncfs": "sync",
    "_optimise": "optimise",
}
"""By the function that the thread runs, where its module says something else."""

_SHARED: Final = frozenset({"delete_path", "scan_for_references"})
"""Functions that several kinds of work use: the module that calls decides."""

# The first that fits.
_BY_MODULE: Final[tuple[tuple[str, Use], ...]] = (
    ("pynixd_store.optimise", "optimise"),
    ("pynixd_store.deferred_optimise", "optimise"),
    ("pynixd_store.builder", "build"),
    ("pynixd_store.drv_", "hash"),
    ("pynixd_store.verify", "hash"),
    ("pynixd_store.manifest", "hash"),
    ("pynixd_store.collect", "collection"),
    ("pynixd_store.content", "collection"),
    ("pynixd_store.gc", "collection"),
    ("pynixd_store.autogc", "collection"),
    ("pynixd_store.liveness", "collection"),
    ("pynixd_store.roots", "collection"),
    ("pynixd_store.temp_roots", "collection"),
    ("pynixd.gc", "collection"),
    ("pynixd.liveness_watch", "watch"),
    ("pynixd_store.add", "nar"),
    ("pynixd_store.nar_", "nar"),
    ("pynixd_store.source", "nar"),
    ("pynixd_store.framed_dump", "nar"),
    ("pynixd_store.open_delta", "nar"),
    ("pynixd.delta", "nar"),
    ("pynixd.http_server", "nar"),
    ("pynixd.reapi", "nar"),
    ("pynixd.store.binary_cache", "nar"),
    ("pynixd.store.gha_cache", "nar"),
    ("pynixd.store.local_binary_cache", "nar"),
    ("pynixd.store.s3_bucket", "nar"),
)


def use_of(func: object, caller: str) -> Use:
    """The use of a thread that runs *func* for the module *caller*."""
    while isinstance(func, functools.partial):
        func = func.func
    module, name = getattr(func, "__module__", None) or "", getattr(func, "__qualname__", "")
    if (use := _BY_NAME.get(name)) is not None:
        return use
    for named in (caller, module) if name in _SHARED else (module, caller):
        for prefix, use in _BY_MODULE:
            if named.startswith(prefix):
                return use
    return "other"


def _use_of_task(task: object) -> Use:
    """What the thread that *task* holds runs. ``other`` between two steps of anyio, and for a borrower that is no task."""
    if not isinstance(task, asyncio.Task):
        return "other"
    caller = ""
    for frame in await_chain(task.get_coro()):
        if frame.f_code.co_name == ANYIO_CALL:
            return use_of(frame.f_locals.get("func"), caller)
        module = frame.f_globals.get("__name__", "")
        if module.startswith("pynixd"):
            caller = module
    return "other"


class WorkerThreadUse:
    """Sample the pool, and each limiter that :meth:`watch` names, into the ``pynixd_worker_thread*`` metrics."""

    def __init__(self, clock: Callable[[], float] = time.monotonic) -> None:
        self._clock = clock
        self._limiters: dict[str, anyio.CapacityLimiter] = {}
        self._full: Counter[str] = Counter()
        self._failed = False
        self._last = clock()

    def watch(self, name: str, limiter: anyio.CapacityLimiter) -> None:
        """Report *limiter* under *name*, one of a few fixed names."""
        self._limiters[name] = limiter

    async def run(self) -> None:
        """Sample until cancelled."""
        self.watch(DEFAULT_LIMITER, anyio.to_thread.current_default_thread_limiter())
        self._last = self._clock()
        while True:
            await anyio.sleep(SAMPLE_SECONDS)
            try:
                self.sample()
            except Exception:
                # It reads names inside anyio. An error here must not end the server, which one in a background task does.
                if not self._failed:
                    self._failed = True
                    log.exception("worker_threads_not_sampled")

    def sample(self) -> None:
        """Count each limiter's threads and waiting calls for the time since the last sample."""
        now = self._clock()
        passed, self._last = min(now - self._last, LONGEST_SAMPLE_SECONDS), now
        for name, limiter in self._limiters.items():
            state = limiter.statistics()
            uses = Counter(_use_of_task(borrower) for borrower in state.borrowers)
            for use in get_args(Use):
                metrics.WORKER_THREADS.labels(limiter=name, use=use).set(uses[use])
                if uses[use]:
                    metrics.WORKER_THREAD_SECONDS.labels(limiter=name, use=use).inc(uses[use] * passed)
            metrics.WORKER_THREAD_WAITERS.labels(limiter=name).set(state.tasks_waiting)
            metrics.WORKER_THREAD_WAIT_SECONDS.labels(limiter=name).inc(state.tasks_waiting * passed)
            self._report(name, state.tasks_waiting, uses)

    def _report(self, name: str, waiting: int, uses: Counter[Use]) -> None:
        """One line when :data:`SAMPLES_TO_REPORT` samples in a row found calls waiting, and then not until none waited."""
        if not waiting:
            self._full[name] = 0
            return
        self._full[name] += 1
        if self._full[name] == SAMPLES_TO_REPORT:
            log.warning("worker_threads_full", limiter=name, waiting=waiting, uses=dict(uses.most_common()))
