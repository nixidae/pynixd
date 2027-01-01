"""What "healthy" means for pynixd, and the loop measurement behind it.

Two things a probe has to tell apart, and a TCP accept on the data port tells
neither (nixidae/nixidae#432, #53):

- **Wedged.** The kernel completes ``connect()`` from the listen backlog whether
  or not the application ever accepts, so a TCP probe passes against a process
  that has stopped serving entirely.
- **Busy.** A transfer that does not yield stalls the loop, and a stalled loop
  answers nothing. The probe then fails against a process that is working
  correctly, and the restart destroys the evidence.

So health here is two questions. Is the loop running callbacks, and is every
interface the configuration asked for actually serving? Neither is answerable
from outside the process.

:data:`EVENT_LOOP_LAG` is exported whether or not it is over the threshold, because
the useful form of this number is a graph that rises before anything restarts.
"""

from __future__ import annotations

import asyncio
import contextlib
import faulthandler
import gc
import os
import signal
import sys
import threading
import time
import traceback
from collections import deque
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from types import AsyncGeneratorType
from typing import TYPE_CHECKING, Final, NamedTuple

import anyio
import structlog

from . import metrics
from .constants import STALL_TRACEBACK_MAX_BYTES
from .tracing import NO_TRACING

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator, Mapping
    from types import FrameType
    from typing import TextIO

    from .tracing import Tracing

log = structlog.get_logger(__name__)


@dataclass(frozen=True)
class HealthReport:
    """The verdict, and why.

    *checks* carries every check by name so a failing probe says which one
    failed in its own response body. A probe that only says "unhealthy" moves
    the diagnosis to a log nobody has yet.
    """

    ok: bool
    checks: Mapping[str, str] = field(default_factory=dict)

    def as_text(self) -> str:
        head = "ok" if self.ok else "unhealthy"
        body = "\n".join(f"{name}: {state}" for name, state in sorted(self.checks.items()))
        return f"{head}\n{body}\n" if body else f"{head}\n"


DELAY_ACCOUNTING: Final = Path("/proc/sys/kernel/task_delayacct")
"""``1`` when the kernel counts how long a thread waits for the disk."""
TICKS_PER_SECOND: Final = os.sysconf("SC_CLK_TCK")


class _ThreadTimes(NamedTuple):
    """What the kernel counted for one thread until *at*. Times in seconds."""

    at: float
    on_cpu: float
    queued: float
    """Ready to run, and no CPU was free for it."""
    disk: float
    pages: int
    """Pages of memory that a read from the disk brought back."""


def _thread_times(native_id: int, at: float) -> _ThreadTimes | None:
    """The kernel's counters of a thread of this process; ``None`` where no ``/proc`` has them, as on macOS."""
    task = Path(f"/proc/self/task/{native_id}")
    try:
        # proc_pid_stat(5) counts its fields from 1. The name, field 2, may hold spaces and brackets.
        fields = (task / "stat").read_text().rpartition(")")[2].split()
        on_cpu, queued, _ = (task / "schedstat").read_text().split()
    except OSError:
        return None
    return _ThreadTimes(at, int(on_cpu) / 1e9, int(queued) / 1e9, int(fields[39]) / TICKS_PER_SECOND, int(fields[9]))


def _what_it_waited_for(before: _ThreadTimes, after: _ThreadTimes) -> str:
    """One line on where the time of a thread went between two looks."""
    try:
        counted = DELAY_ACCOUNTING.read_text().strip() == "1"
    except OSError:
        counted = False
    disk = f"{after.disk - before.disk:.1f}s for the disk" if counted else "an unknown time for the disk"
    return (
        f"In the last {after.at - before.at:.1f}s the loop's thread ran for {after.on_cpu - before.on_cpu:.1f}s, "
        f"waited {after.queued - before.queued:.1f}s for a free CPU and {disk}, "
        f"and read {after.pages - before.pages} pages of memory back from the disk"
    )


class _Collection(NamedTuple):
    """One run of Python's memory collector, on the clock of :func:`time.perf_counter_ns`."""

    started: int
    ended: int
    generation: int
    collected: int
    uncollectable: int


FULL_COLLECTION: Final = 2
"""The generation of a collection that visits every object."""
TRACED_COLLECTION_NS: Final = 10_000_000
"""A collection of a younger generation becomes a span from this length on: they are short, and thousands an hour."""


STATM: Final = Path("/proc/self/statm")


def _resident_bytes() -> int | None:
    """The memory of this process that is in RAM; ``None`` where no ``/proc`` says it, as on macOS."""
    try:
        return int(STATM.read_text().split()[1]) * os.sysconf("SC_PAGE_SIZE")
    except OSError:
        return None


class StallWatchdog:
    """Dump every thread's Python stack when the loop stops beating.

    The stall this exists for is not reproducible and destroys its own
    evidence: a push sat at 100% CPU for about ten minutes with no progress,
    and the liveness probe then restarted the container. Nothing recorded what
    it was doing, and a benchmark has never produced it.

    So the diagnosis has to come from the process it happens in. The loop
    writes a timestamp every lag sample; this thread watches that timestamp
    and dumps stacks when it goes stale.

    **A thread, because the loop cannot report on itself.** Anything scheduled
    on the loop runs after the stall, where the stack no longer shows what
    held it.

    CPU-bound Python releases the GIL every switch interval, so this thread
    is scheduled even while the loop never yields.

    A C call that holds the GIL defeats this thread, and a signal covers
    it when asked to (*gil_dump*). The thread runs only after the call
    returns, so its dump shows the loop idle: 101 of 107 dumps on dynhetz did
    (nixidae/nixidae#1139). Every beat re-arms a one-shot :data:`ITIMER_REAL`, so
    SIGALRM arrives once per stall, while the call still runs. :mod:`faulthandler`'s
    C handler then dumps the stack of the thread it interrupted.

    One thread, not :func:`faulthandler.dump_traceback_later`. That walks every
    thread's state from a C thread without the lock that guards the list. A
    thread that exits during the walk frees its state under it, and CPython
    3.14.7 segfaults: 3 of 3 runs of 3000 dumps against 20 exiting threads.
    CPython keeps it lock-free on purpose (python/cpython#140815). The signal
    dump reads only the interrupted thread, which cannot exit meanwhile:
    3 of 3 runs survived the same churn.

    **SIGALRM goes to the process, not to one thread.** Linux prefers the
    main thread, the loop's, while it runs. Under that churn 1 to 6 of 3000
    dumps named another thread. Of 2000 stalls, 25 idle and 130 under load
    named another thread or none. A
    dump has no thread id, so the Python dump that follows it says which
    threads exist.

    **The single-thread dump cannot say "Garbage-collecting"**; only the
    all-threads walk prints that. So a collection longer than the threshold
    writes its own line, with its generation and duration.

    **A collection also becomes a trace span**, so that it lines up with the builds and operations it stopped
    (nixidae/nixidae#2169). :meth:`_on_gc` only notes the times; :meth:`_report_collections` does the rest on this thread.

    **A stack does not say why a thread stands still.** CPython runs a collection, and gives up the GIL, between two
    instructions. So this thread first sees the loop's thread at the line after the stall: 14 of 21 dumps named a harmless
    line, in the same second as a full collection (nixidae/nixidae#2511). So the dump also says how much of the time the thread
    ran, and how much it waited for a CPU or for the disk. What is left is a wait for the GIL or a lock.

    One dump per stall, not one per check, or a ten-minute stall writes
    hundreds.
    """

    #: The default cap on the file sink. :attr:`stall_traceback_max_bytes` overrides
    #: it, because whoever points the sink at a volume is the person who knows
    #: what that volume can spare, and a constant can only be changed by a
    #: release.
    MAX_SINK_BYTES = STALL_TRACEBACK_MAX_BYTES

    def __init__(
        self,
        threshold: float,
        *,
        interval: float = 1.0,
        stream: TextIO | None = None,
        path: Path | None = None,
        max_bytes: int | None = None,
        gil_dump: bool = False,
    ) -> None:
        self.threshold = threshold
        self.gil_dump = gil_dump
        self._interval = interval
        self._stream = stream
        self._path = path
        self.max_bytes = self.MAX_SINK_BYTES if max_bytes is None else max_bytes
        self._last_beat = time.monotonic()
        self._armed = True
        self._stop = threading.Event()
        self.dumps = 0
        self.sink_errors = 0
        self.sink_skipped = 0
        self._reported_full = False
        self._loop: asyncio.AbstractEventLoop | None = None
        self._loop_thread: int | None = None
        """The kernel's id of the loop's thread, once started."""
        self._looks: deque[_ThreadTimes] = deque(maxlen=max(4, int(threshold / interval) + 4))
        """The loop's thread at the last checks, back to before the beat that a dump counts from."""
        self._fault_stream: TextIO | None = None
        self._owned_fault_stream: TextIO | None = None
        self.long_collections = 0
        self._gc_started = 0
        self._collections: deque[_Collection] = deque(maxlen=1000)
        self._collections_lost = 0
        self._tracing: Tracing = NO_TRACING

    def beat(self) -> None:
        """Record that the loop is still running callbacks."""
        self._last_beat = time.monotonic()
        self._armed = True
        if self._fault_stream is not None:
            signal.setitimer(signal.ITIMER_REAL, self.threshold)

    def _on_gc(self, phase: str, info: dict[str, int]) -> None:
        """Note how long each collection took.

        Take no lock and write nothing here. A collection starts in whatever code allocates, so this thread may hold
        the lock of a metric, of the log or of the span exporter, and none of them is safe to take twice.
        """
        if phase == "start":
            self._gc_started = time.perf_counter_ns()
            return
        ended, started = time.perf_counter_ns(), self._gc_started
        if not started:
            # It began before this hook was there.
            return
        self._gc_started = 0
        took = ended - started
        generation = info["generation"]
        metrics.MEMORY_COLLECTIONS.record(generation, took / 1e9)
        if generation == FULL_COLLECTION or took >= TRACED_COLLECTION_NS:
            if len(self._collections) == self._collections.maxlen:
                self._collections_lost += 1
            self._collections.append(_Collection(started, ended, generation, info["collected"], info["uncollectable"]))

    def _report_collections(self) -> None:
        """Send a span for each collection noted, and write a line for one that took as long as a stall."""
        if not self._collections:
            return
        to_wall = time.time_ns() - time.perf_counter_ns()
        # Of this moment, up to one interval after the collection: the hook has no time to read them.
        now = {f"pynixd.python_gc.count{n}": count for n, count in enumerate(gc.get_count())}
        if (resident := _resident_bytes()) is not None:
            now["pynixd.python_gc.rss_bytes"] = resident
        while self._collections:
            one = self._collections.popleft()
            self._tracing.span(
                "python memory collection",
                one.started + to_wall,
                one.ended + to_wall,
                {
                    "pynixd.python_gc.generation": one.generation,
                    "pynixd.python_gc.collected": one.collected,
                    "pynixd.python_gc.uncollectable": one.uncollectable,
                    **now,
                },
            )
            took = (one.ended - one.started) / 1e9
            if took < self.threshold:
                continue
            self.long_collections += 1
            at = datetime.fromtimestamp((one.ended + to_wall) / 1e9, tz=UTC).isoformat()
            text = (
                f"pynixd: {at} garbage collection of generation {one.generation} took {took:.2f}s: "
                f"{one.collected} collected, {one.uncollectable} uncollectable"
            )
            print(text, file=self._stream if self._stream is not None else sys.stderr, flush=True)
            self._write_sink(text)
        if lost := self._collections_lost:
            self._collections_lost = 0
            log.warning("python_gc_spans_lost", count=lost)

    def _check(self, now: float) -> bool:
        """Whether a dump is due. Separate from the thread so a test can drive it."""
        if not self._armed or self.threshold <= 0:
            return False
        if now - self._last_beat < self.threshold:
            return False
        self._armed = False
        return True

    def dump(self) -> None:
        """Write every thread's stack.

        :func:`sys._current_frames` rather than :func:`faulthandler.dump_traceback`, which
        needs a real file descriptor and so cannot write to a buffer a test
        holds. faulthandler's advantage is that it runs without the GIL, and
        that does not apply here: this is a Python thread, so it holds the GIL
        to run at all.
        """
        stalled_for = time.monotonic() - self._last_beat
        stream = self._stream if self._stream is not None else sys.stderr
        names = {t.ident: t.name for t in threading.enumerate()}
        lines = [
            f"pynixd: {datetime.now(tz=UTC).isoformat()} event loop has not run a "
            f"callback for {stalled_for:.1f}s; stacks of every thread follow",
            *self._where_the_time_went(),
        ]
        for ident, frame in sys._current_frames().items():  # noqa: SLF001
            lines.append(f"Thread {names.get(ident, '<unknown>')} ({ident}):")
            lines.extend(line.rstrip("\n") for line in traceback.format_stack(frame))
        lines.extend(self._running_task_stack())
        text = "\n".join(lines)
        print(text, file=stream, flush=True)
        self._write_sink(text)
        self.dumps += 1

    def _look(self) -> None:
        """Note the counters of the loop's thread."""
        if self._loop_thread is not None and (now := _thread_times(self._loop_thread, time.monotonic())) is not None:
            self._looks.append(now)

    def _where_the_time_went(self) -> list[str]:
        """What the loop's thread did since the last look before the stall; nothing without a look."""
        self._look()
        if len(self._looks) < 2:  # noqa: PLR2004 -- a difference needs two
            return []
        *earlier, now = self._looks
        before = next((one for one in reversed(earlier) if one.at <= self._last_beat), earlier[0])
        return [_what_it_waited_for(before, now)]

    def _running_task_stack(self) -> list[str]:
        """The await chain of the task the loop is running, outermost first.

        The thread stack above stops at the innermost coroutine frame: the loop
        resumes a task from C, so that frame has no Python caller. A stall in a
        helper every op uses then names the helper and not the op. The chain of
        :attr:`cr_await` from the task's coroutine down names both.

        Read from another thread without the loop's cooperation. The loop is
        not running callbacks, which is the premise of a dump, so the chain
        does not move while it is read.
        """
        if self._loop is None:
            return []
        task = asyncio.current_task(self._loop)
        if task is None:
            return ["Running task: none (the loop is stalled outside a task)"]
        lines = [f"Running task {task.get_name()}, await chain outermost first:"]
        lines.extend(
            f'  File "{frame.f_code.co_filename}", line {frame.f_lineno}, in {frame.f_code.co_qualname}'
            for frame in await_chain(task.get_coro())
        )
        return lines

    def _write_sink(self, text: str) -> None:
        """Also write the dump somewhere a container restart cannot take.

        stderr reaches the container log, and that is the first place to look.
        It is not a place to rely on: a stall that ends in a restart races the
        log shipper, and a pod that is deleted and recreated takes the previous
        container's log with it. This is the failure the watchdog exists for,
        so its only sink must not be the thing that failure destroys.

        Best effort by construction. A dump that cannot be filed must never
        take down the process it is reporting on, so every error here is
        counted and swallowed.

        **Swallowed is not silent.** A dump that stopped landing looks exactly
        like a stall that never happened, which is the same fault as writing
        only to stderr. So both refusals say so on stderr and name the path:
        the one that could not write, and the one that is full. Once each,
        because the next dump would repeat it.

        **The cap keeps the first dumps, not the last.** It appends until the
        file is full and then refuses, rather than rotating. The first stall
        after a deployment is usually the one that explains the stalls after
        it, and a rotation would be the thing that threw it away.
        """
        if self._path is None:
            return
        stream = self._stream if self._stream is not None else sys.stderr
        try:
            if self.max_bytes and self._path.exists() and self._path.stat().st_size >= self.max_bytes:
                self.sink_skipped += 1
                if not self._reported_full:
                    self._reported_full = True
                    print(
                        f"pynixd: the stall dump file {self._path} has reached "
                        f"{self.max_bytes} bytes; further dumps go to stderr only",
                        file=stream,
                        flush=True,
                    )
                return
            self._path.parent.mkdir(parents=True, exist_ok=True)
            with self._path.open("a", encoding="utf-8") as handle:
                handle.write(text + "\n\n")
        except OSError as exc:
            self.sink_errors += 1
            print(f"pynixd: could not write the stall dump to {self._path}: {exc}", file=stream, flush=True)

    def run(self) -> None:
        while not self._stop.wait(self._interval):
            if self._check(time.monotonic()):
                self.dump()
            elif self._armed:
                self._look()
            self._try_to_report_collections()
        self._try_to_report_collections()

    def _try_to_report_collections(self) -> None:
        """:meth:`_report_collections`, whose failure must not end the thread that dumps stalls."""
        try:
            self._report_collections()
        except Exception:
            # The log may be what failed, such as a closed stderr.
            with contextlib.suppress(Exception):
                log.exception("python_gc_report_failed")

    def _signal_dump_target(self) -> TextIO | None:
        """Where the signal dump goes: the sink file when there is one.

        The dump carries no timestamp, so it shares a file with the Python
        dump that follows it. That dump survives a liveness kill only in the
        sink, and so must this one. It bypasses the sink's cap, as a C handler
        cannot check one; a dump is one stack, and one per stall.
        """
        if self._path is not None:
            try:
                self._path.parent.mkdir(parents=True, exist_ok=True)
                self._owned_fault_stream = self._path.open("a", encoding="utf-8")  # noqa: SIM115 -- open until stop()
            except OSError as exc:
                self.sink_errors += 1
                print(f"pynixd: could not open {self._path} for the GIL dump: {exc}", file=sys.stderr, flush=True)
            else:
                return self._owned_fault_stream
        stream = self._stream if self._stream is not None else sys.stderr
        try:
            stream.fileno()
        except (OSError, ValueError):
            # `faulthandler` writes to a descriptor; a buffer has none.
            return None
        return stream

    def start(self, loop: asyncio.AbstractEventLoop | None = None, tracing: Tracing = NO_TRACING) -> threading.Thread:
        """Start the thread. Call it on the loop's thread, which SIGALRM prefers and whose times a dump gives."""
        self._loop = loop
        self._loop_thread = threading.get_native_id()
        self._look()
        self._tracing = tracing
        if self.threshold > 0:
            gc.callbacks.append(self._on_gc)
            if self.gil_dump and (target := self._signal_dump_target()) is not None:
                faulthandler.register(signal.SIGALRM, file=target, all_threads=False, chain=False)
                self._fault_stream = target
                self.beat()
        thread = threading.Thread(target=self.run, name="pynixd-stall-watchdog", daemon=True)
        thread.start()
        return thread

    def stop(self) -> None:
        self._stop.set()
        with contextlib.suppress(ValueError):  # never started, or stopped twice
            gc.callbacks.remove(self._on_gc)
        if self._fault_stream is not None:
            self._fault_stream = None
            # The timer first: SIGALRM with no handler ends the process.
            signal.setitimer(signal.ITIMER_REAL, 0)
            faulthandler.unregister(signal.SIGALRM)
        if self._owned_fault_stream is not None:
            self._owned_fault_stream.close()
            self._owned_fault_stream = None


_ASYNC_GENERATOR_STEPS: Final = frozenset({"async_generator_asend", "async_generator_athrow"})


def await_chain(awaitable: object) -> Iterator[FrameType]:
    """Each frame of a coroutine and of what it awaits, down to the innermost."""
    seen: set[int] = set()
    while awaitable is not None and id(awaitable) not in seen:
        seen.add(id(awaitable))
        frame = (
            getattr(awaitable, "cr_frame", None)
            or getattr(awaitable, "gi_frame", None)
            or getattr(awaitable, "ag_frame", None)
        )
        if frame is not None:
            yield frame
        if type(awaitable).__name__ in _ASYNC_GENERATOR_STEPS:
            # The step of an `async for` or an `anext`. It names its generator to the collector only.
            awaitable = next((o for o in gc.get_referents(awaitable) if isinstance(o, AsyncGeneratorType)), None)
            continue
        awaitable = (
            getattr(awaitable, "cr_await", None)
            or getattr(awaitable, "gi_yieldfrom", None)
            or getattr(awaitable, "ag_await", None)
        )


class WorkerThreadMonitor:
    """Time how long a no-op waits for one of anyio's worker threads.

    Every file call goes through that pool. With each thread blocked, the loop
    still runs and the lag check passes, but nothing touching the store
    finishes: sg1's central said ok through two ``flock`` deadlocks
    (nixidae/nixidae#1647).

    A background probe, not one per request: ``/healthz`` stays synchronous, and
    a probe stuck in the queue is itself the measurement.
    """

    def __init__(self, interval: float = 5.0, clock: Callable[[], float] = time.monotonic) -> None:
        self._interval = interval
        self._clock = clock
        self._waiting_since: float | None = None
        self._stop = anyio.Event()
        self.started = anyio.Event()
        """Set once the first probe is waiting for a thread."""
        self._sampled = anyio.Event()

    @property
    def waiting(self) -> float:
        """How long the probe in flight has waited; 0 between probes."""
        return 0.0 if self._waiting_since is None else self._clock() - self._waiting_since

    async def wait_for_sample(self) -> None:
        """Return once a probe finishes."""
        self._sampled = anyio.Event()
        await self._sampled.wait()

    async def run(self) -> None:
        """Probe until stopped. Intended to run as a background task."""
        while not self._stop.is_set():
            self._waiting_since = self._clock()
            self.started.set()
            await anyio.to_thread.run_sync(_nothing)
            self._waiting_since = None
            self._sampled.set()
            with anyio.move_on_after(self._interval):
                await self._stop.wait()

    def stop(self) -> None:
        self._stop.set()


def _nothing() -> None:
    pass


class LoopLagMonitor:
    """Sample how long the event loop goes without running a ready callback.

    The measurement is the delay a :func:`sleep` overshoots by: the loop was asked to
    wake this task after *interval* and did not, so the difference is time it
    spent not scheduling. That is exactly what a probe experiences.

    :attr:`window_max` is what health asks about, and it decays -- a stall a minute
    ago must not hold the process unhealthy once it is serving again.
    :attr:`lifetime_max` never decays, because the largest stall a process ever had
    is what an operator wants after the fact.
    """

    def __init__(
        self,
        interval: float = 0.25,
        window: float = 30.0,
        clock: Callable[[], float] = time.monotonic,
        watchdog: StallWatchdog | None = None,
    ) -> None:
        self._interval = interval
        self._window = window
        self.watchdog = watchdog
        # Injectable so the decay rule can be tested by moving time rather than
        # by waiting for it. A test that sleeps asserts on the machine.
        self._clock = clock
        self._samples: list[tuple[float, float]] = []
        self.lifetime_max = 0.0
        self.lifetime_max_at: float | None = None
        """When :attr:`lifetime_max` ended, wall clock; ``None`` before the first stall."""
        self._stop = anyio.Event()
        self.started = anyio.Event()
        """Set once a sample exists, so a waiter need not guess at startup."""
        self._sampled = anyio.Event()

    @property
    def window_max(self) -> float:
        cutoff = self._clock() - self._window
        self._samples = [(t, lag) for t, lag in self._samples if t >= cutoff]
        return max((lag for _, lag in self._samples), default=0.0)

    async def wait_for_sample(self) -> None:
        """Return once another sample lands.

        :meth:`start_soon` schedules a task; it does not run one. Anything that wants
        the monitor to have observed something has to wait for the observation,
        not for a duration.
        """
        self._sampled = anyio.Event()
        await self._sampled.wait()

    async def run(self) -> None:
        """Sample until stopped. Intended to run as a background task."""
        while not self._stop.is_set():
            t0 = self._clock()
            await anyio.sleep(self._interval)
            lag = self._clock() - t0 - self._interval
            if lag < 0:
                # A clock that went backwards, or a sleep that returned early.
                # Neither is a stall, and recording it would lower the maximum.
                continue
            self._samples.append((self._clock(), lag))
            if self.watchdog is not None:
                self.watchdog.beat()
            metrics.EVENT_LOOP_LAG_SAMPLES.observe(lag)
            if lag > self.lifetime_max:
                self.lifetime_max = lag
                # Wall clock, so the peak can be lined up against a pod event
                # or somebody else's log. `self._clock` is monotonic and means
                # nothing outside this process.
                self.lifetime_max_at = time.time()
                metrics.EVENT_LOOP_LAG_MAX_AT.set(self.lifetime_max_at)
                metrics.EVENT_LOOP_LAG_MAX.set(self.lifetime_max)
            metrics.EVENT_LOOP_LAG.set(self.window_max)
            self.started.set()
            self._sampled.set()

    def stop(self) -> None:
        self._stop.set()
