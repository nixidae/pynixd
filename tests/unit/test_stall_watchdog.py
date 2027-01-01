"""The watchdog that catches a stall in the act.

A push on nixlab2 sat at 100% CPU for about ten minutes with no progress, then
resumed. Nothing recorded what it was doing: a probe restarts the container,
the restart clears the lifetime-max gauge, and no benchmark here has ever
reproduced it. The transfer fixes cannot be the cause either, because only
42.9 MiB moved in total -- the cost is not proportional to the bytes.

So the evidence has to be taken from inside the process while it is stuck.
The last test is the one that matters: it stalls a real event loop with a
real CPU-bound Python loop and asserts a dump came out. Everything the
watchdog claims rests on the GIL being released during that stall, and only
running it proves that.
"""

from __future__ import annotations

import gc
import io
import re
import signal
import sys
import threading
import time
from pathlib import Path
from typing import TYPE_CHECKING

import anyio
import pytest
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from prometheus_client import REGISTRY

from pynixd import health, metrics
from pynixd.config import TracingSettings
from pynixd.health import LoopLagMonitor, StallWatchdog
from pynixd.tracing import Tracing
from pynixd.tracing_otel import OtelTracing

if TYPE_CHECKING:
    from collections.abc import Mapping

    from pynixd.tracing import AttributeValue


def test_a_beating_loop_is_never_dumped() -> None:
    dog = StallWatchdog(threshold=1.0, stream=io.StringIO())
    now = time.monotonic()
    dog.beat()

    assert dog._check(now + 0.5) is False
    assert dog.dumps == 0


def test_a_stalled_loop_is_dumped_once() -> None:
    """One dump per stall. A ten-minute stall must not write hundreds."""
    out = io.StringIO()
    dog = StallWatchdog(threshold=1.0, stream=out)
    dog.beat()
    now = time.monotonic()

    assert dog._check(now + 2.0) is True
    dog.dump()
    # Still stalled, still past the threshold, and already reported.
    assert dog._check(now + 3.0) is False
    assert dog._check(now + 600.0) is False

    dog.beat()
    assert dog._check(time.monotonic() + 2.0) is True


def test_zero_disables_it() -> None:
    dog = StallWatchdog(threshold=0.0, stream=io.StringIO())
    dog.beat()
    assert dog._check(time.monotonic() + 3600.0) is False


def test_the_dump_also_goes_to_a_file(tmp_path: Path) -> None:
    """stderr alone is not a sink for this.

    The stall this catches usually ends in a liveness restart, which races the
    log shipper, and a pod deleted and recreated takes the previous
    container's log with it. An instrument whose only sink is destroyed by the
    event it records is not an instrument.
    """
    sink = tmp_path / "state" / "stall.log"
    out = io.StringIO()
    dog = StallWatchdog(threshold=0.01, stream=out, path=sink)
    dog.dump()

    assert sink.exists(), "the dump did not reach the file"
    text = sink.read_text()
    assert "has not run a callback" in text
    # A wall clock time, so a dump can be lined up against a pod event. The
    # stall duration alone cannot be.
    assert text.lstrip().startswith("pynixd: 2")
    # Both sinks, not one or the other.
    assert "has not run a callback" in out.getvalue()

    dog.beat()
    dog.dump()
    assert sink.read_text().count("has not run a callback") == 2, "the second dump replaced the first"
    assert dog.sink_errors == 0


def test_a_sink_it_cannot_write_never_raises(tmp_path: Path) -> None:
    """A dump that cannot be filed must not take down what it reports on."""
    blocker = tmp_path / "not-a-dir"
    blocker.write_text("")
    out = io.StringIO()
    dog = StallWatchdog(threshold=0.01, stream=out, path=blocker / "stall.log")

    dog.dump()

    assert dog.dumps == 1, "the dump itself must still count"
    assert dog.sink_errors == 1
    assert "could not write the stall dump" in out.getvalue()


def test_a_full_sink_stops_growing_and_says_so(tmp_path: Path) -> None:
    """A process that stalls for months must not fill the store's volume.

    And it must not go quiet about it. A dump that stopped landing looks
    exactly like a stall that never happened, which is the fault that writing
    to stderr alone had. The refusal names the path, once.
    """
    sink = tmp_path / "stall.log"
    sink.write_bytes(b"x" * StallWatchdog.MAX_SINK_BYTES)
    out = io.StringIO()
    dog = StallWatchdog(threshold=0.01, stream=out, path=sink)

    dog.dump()

    assert sink.stat().st_size == StallWatchdog.MAX_SINK_BYTES
    assert dog.sink_errors == 0
    assert dog.sink_skipped == 1
    assert str(sink) in out.getvalue()
    assert "further dumps go to stderr only" in out.getvalue()
    # The dump itself still reached stderr; only the file copy was refused.
    assert "has not run a callback" in out.getvalue()

    dog.beat()
    dog.dump()
    assert dog.sink_skipped == 2
    assert out.getvalue().count("further dumps go to stderr only") == 1, "the notice repeated"


def test_the_cap_is_configurable(tmp_path: Path) -> None:
    """A constant can only be changed by a release.

    Whoever points the sink at a volume is the person who knows what that
    volume can spare, and it is not whoever wrote the default.
    """
    sink = tmp_path / "stall.log"
    out = io.StringIO()
    dog = StallWatchdog(threshold=0.01, stream=out, path=sink, max_bytes=64)

    dog.dump()
    first = sink.stat().st_size
    assert first > 64, "the first dump is never refused, whatever the cap"

    dog.beat()
    dog.dump()
    assert sink.stat().st_size == first, "the second dump was not refused"
    assert dog.sink_skipped == 1
    assert "64 bytes" in out.getvalue()


def test_zero_removes_the_cap(tmp_path: Path) -> None:
    sink = tmp_path / "stall.log"
    dog = StallWatchdog(threshold=0.01, stream=io.StringIO(), path=sink, max_bytes=0)

    dog.dump()
    dog.beat()
    dog.dump()

    assert dog.sink_skipped == 0
    assert sink.read_text().count("has not run a callback") == 2


def test_the_cap_keeps_the_first_dumps(tmp_path: Path) -> None:
    """Not the last. Rotation would throw away the one that explains the rest.

    The first stall after a deployment is usually the one worth having, so the
    file fills and then refuses rather than rolling.
    """
    sink = tmp_path / "stall.log"
    dog = StallWatchdog(threshold=0.01, stream=io.StringIO(), path=sink, max_bytes=64)
    dog.dump()
    first = sink.read_text()

    for _ in range(3):
        dog.beat()
        dog.dump()

    assert sink.read_text() == first, "a later dump displaced the first"


def test_the_dump_names_the_stalled_thread() -> None:
    out = io.StringIO()
    dog = StallWatchdog(threshold=0.01, stream=out)
    dog.dump()
    text = out.getvalue()

    assert "has not run a callback" in text
    # The stack itself, which is what carries the diagnosis.
    assert "Thread" in text or "File " in text


async def test_it_fires_against_a_real_cpu_bound_stall() -> None:
    """The claim that matters, run rather than argued.

    The watchdog is a thread, and a thread only helps if it is scheduled while
    the loop is not. CPU-bound Python releases the GIL every switch interval,
    so it is -- but that is the whole premise, and a stall inside a C call that
    holds the GIL would defeat it. This is the negative control for the
    premise.
    """
    out = io.StringIO()
    dog = StallWatchdog(threshold=0.2, interval=0.05, stream=out)
    monitor = LoopLagMonitor(interval=0.02, watchdog=dog)
    dog.beat()
    thread = dog.start()
    try:
        async with anyio.create_task_group() as tg:
            tg.start_soon(monitor.run)
            try:
                await monitor.wait_for_sample()
                assert dog.dumps == 0, "a loop that is running must not be dumped"

                # Block the loop the way the reported failure does: Python, on the
                # loop, without awaiting.
                deadline = time.monotonic() + 1.0
                while time.monotonic() < deadline:
                    sum(range(2000))
            finally:
                monitor.stop()
                dog.stop()
                tg.cancel_scope.cancel()
    finally:
        thread.join(timeout=5)

    assert dog.dumps >= 1, "a one second CPU-bound stall produced no dump"
    assert "has not run a callback" in out.getvalue()
    assert threading.current_thread() is threading.main_thread()


@pytest.mark.skipif(sys.platform != "linux", reason="the counters come from /proc")
async def test_a_dump_says_whether_the_thread_ran() -> None:
    """A loop that computes and one that sleeps in a call give the same dump but for this line."""
    ran: dict[str, float] = {}
    for how in ("computes", "sleeps"):
        out = io.StringIO()
        dog = StallWatchdog(threshold=0.3, interval=0.05, stream=out)
        dog.beat()
        thread = dog.start()
        try:
            if how == "sleeps":
                time.sleep(0.8)  # noqa: ASYNC251 -- the stall
            else:
                deadline = time.thread_time() + 0.5
                while time.thread_time() < deadline:
                    sum(range(2000))
        finally:
            dog.stop()
            thread.join(timeout=5)
        [said] = re.findall(r"the loop's thread ran for ([0-9.]+)s, waited [0-9.]+s for a free CPU", out.getvalue())
        ran[how] = float(said)
    assert ran["sleeps"] <= 0.1 < ran["computes"], ran


def test_the_times_count_from_the_look_before_the_stall() -> None:
    out = io.StringIO()
    dog = StallWatchdog(threshold=1.0, stream=out)
    dog._last_beat = now = time.monotonic()
    dog._looks.extend(
        [
            health._ThreadTimes(now - 1.5, 1.0, 1.0, 1.0, 100),
            health._ThreadTimes(now - 0.5, 2.0, 2.0, 2.0, 200),
            health._ThreadTimes(now + 0.5, 2.1, 2.2, 2.0, 205),
            health._ThreadTimes(now + 2.5, 2.1, 4.2, 2.3, 250),
        ]
    )
    dog.dump()
    assert "In the last 3.0s the loop's thread ran for 0.1s, waited 2.2s for a free CPU and " in out.getvalue()
    assert "read 50 pages of memory back from the disk" in out.getvalue()


@pytest.mark.parametrize(("setting", "said"), [("1\n", "0.5s for the disk"), ("0\n", "an unknown time for the disk")])
def test_a_wait_for_the_disk_that_nobody_counts_is_not_zero(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, setting: str, said: str
) -> None:
    accounting = tmp_path / "task_delayacct"
    accounting.write_text(setting)
    monkeypatch.setattr(health, "DELAY_ACCOUNTING", accounting)
    line = health._what_it_waited_for(health._ThreadTimes(1, 0, 0, 0, 0), health._ThreadTimes(2, 0, 0, 0.5, 0))
    assert said in line


async def _stall_child(tmp_path: Path, mode: str) -> tuple[str, str]:
    """Run one stall of `stall_gil_child.py`; its stdout and its log."""
    log = tmp_path / "stall.log"
    child = Path(__file__).with_name("stall_gil_child.py")
    result = await anyio.run_process([sys.executable, str(child), str(log), mode], check=False)
    assert result.returncode == 0, f"exit {result.returncode}: {result.stderr.decode()}"
    return result.stdout.decode(), log.read_text()


async def test_a_c_call_holding_the_gil_is_named_while_it_runs(tmp_path: Path) -> None:
    """The watchdog thread cannot run during such a call; the signal can.

    101 of 107 dumps on dynhetz showed the loop idle, because the Python
    thread dumped after the call returned. nixidae/nixidae#1139.
    """
    _, log = await _stall_child(tmp_path, "c-call")
    assert "_hold_the_gil" in log, "no dump named the call while it ran"


async def test_the_gil_dump_survives_threads_that_exit(tmp_path: Path) -> None:
    """2000 dumps while 20 threads start and exit.

    `faulthandler.dump_traceback_later` segfaulted 3 of 3 runs of this
    shape, as it walks every thread's state with no lock. nixidae/nixidae#1349.
    """
    out, log = await _stall_child(tmp_path, "churn")
    assert "survived 2000 stalls" in out
    named = log.count("_hold_the_gil")
    # SIGALRM goes to the process, so some miss the loop thread: 25 of 2000
    # idle, 130 under the whole standard set at once.
    assert named >= 1000, f"{named} of 2000 dumps named the stalled call"


async def test_a_long_collection_writes_a_line(tmp_path: Path) -> None:
    """The single-thread dump cannot say a collection runs; this line does."""
    out, log = await _stall_child(tmp_path, "gc")
    assert "garbage collection of generation 2 took" in log
    assert "long collections 0" not in out


async def test_the_signal_does_not_cut_a_blocking_call_short(tmp_path: Path) -> None:
    """SIGALRM lands in a sleep; the sleep goes on to its end."""
    out, log = await _stall_child(tmp_path, "syscall")
    slept = float(out.split("slept ", 1)[1].split("s", 1)[0])
    assert slept >= 0.3
    assert "_syscall" in log, "the signal did not arrive during the sleep"


def test_the_gil_dump_is_off_by_default() -> None:
    dog = StallWatchdog(threshold=0.2, interval=0.05, stream=sys.stderr)
    thread = dog.start()
    try:
        assert dog._fault_stream is None
        assert signal.getsignal(signal.SIGALRM) is signal.SIG_DFL
    finally:
        dog.stop()
        thread.join(timeout=5)


def test_the_signal_dump_goes_to_the_sink(tmp_path: Path) -> None:
    """A liveness kill takes stderr; the sink survives, so the dump goes there."""
    sink = tmp_path / "stalls.txt"
    dog = StallWatchdog(threshold=0.2, interval=3600, stream=sys.stderr, path=sink, gil_dump=True)
    thread = dog.start()
    try:
        assert dog._fault_stream is not None
        assert dog._fault_stream.name == str(sink)
    finally:
        dog.stop()
        thread.join(timeout=5)
    assert signal.getitimer(signal.ITIMER_REAL) == (0.0, 0.0)


def _full_collections(sample: str, **labels: str) -> float:
    name = f"pynixd_python_gc_duration_seconds_{sample}"
    return REGISTRY.get_sample_value(name, {"generation": "2", **labels}) or 0.0


def test_a_full_collection_counts_its_time() -> None:
    dog = StallWatchdog(threshold=60.0, interval=3600, stream=io.StringIO())
    thread = dog.start()
    try:
        before, seconds = _full_collections("count"), _full_collections("sum")
        gc.collect()
        assert _full_collections("count") - before >= 1
        assert _full_collections("sum") > seconds
    finally:
        dog.stop()
        thread.join(timeout=5)


def test_the_buckets_of_a_collection_time_add_up() -> None:
    """Prometheus reads a bucket as "this long or shorter", so each holds the ones below it."""
    times = metrics.MemoryCollectionTimes()
    for seconds in (0.0005, 0.2, 0.25, 99.0):
        times.record(2, seconds)
    (family,) = times.collect()
    buckets = {s.labels["le"]: s.value for s in family.samples if s.name.endswith("_bucket")}
    assert (buckets["0.001"], buckets["0.1"], buckets["0.25"], buckets["10.0"], buckets["+Inf"]) == (1, 1, 3, 3, 4)


async def test_a_full_collection_is_a_span_with_its_times() -> None:
    exporter = InMemorySpanExporter()
    tracing = await anyio.to_thread.run_sync(lambda: OtelTracing.start(TracingSettings(), exporter))
    dog = StallWatchdog(threshold=60.0, interval=3600, stream=io.StringIO())
    thread = dog.start(tracing=tracing)
    try:
        before = time.time_ns()
        gc.collect()
        after = time.time_ns()
    finally:
        dog.stop()
        await anyio.to_thread.run_sync(lambda: thread.join(timeout=5))
    await anyio.to_thread.run_sync(lambda: tracing.provider.force_flush())
    await anyio.to_thread.run_sync(tracing.close)

    slack = 100_000_000  # The two clocks are read one after the other, and a busy host may stop the thread between.
    spans = [
        s
        for s in exporter.get_finished_spans()
        if s.start_time and s.end_time and before - slack <= s.start_time < s.end_time <= after + slack
    ]
    assert {s.name for s in spans} == {"python memory collection"}
    (attributes,) = [a for s in spans if (a := dict(s.attributes or {}))["pynixd.python_gc.generation"] == 2]
    assert int(str(attributes["pynixd.python_gc.rss_bytes"])) > 2**20


class _RecordingTracing(Tracing):
    def __init__(self) -> None:
        self.spans: list[Mapping[str, AttributeValue]] = []

    def span(self, name: str, started_ns: int, ended_ns: int, attributes: Mapping[str, AttributeValue]) -> None:
        self.spans.append(attributes)


def test_the_hook_of_a_collection_sends_and_writes_nothing(monkeypatch: pytest.MonkeyPatch) -> None:
    """It runs in code that may hold the lock of the exporter or of the log; only the watchdog's thread reports."""
    monkeypatch.setattr(health, "TRACED_COLLECTION_NS", 3600 * 10**9)
    out, tracing = io.StringIO(), _RecordingTracing()
    dog = StallWatchdog(threshold=1e-9, stream=out)
    dog._tracing = tracing
    for generation in (0, 2):
        dog._on_gc("start", {"generation": generation, "collected": 0, "uncollectable": 0})
        dog._on_gc("stop", {"generation": generation, "collected": 7, "uncollectable": 0})
    assert (tracing.spans, out.getvalue()) == ([], "")

    dog._report_collections()
    # The short collection of the youngest generation is only in the metric.
    assert [s["pynixd.python_gc.generation"] for s in tracing.spans] == [2]
    assert "garbage collection of generation 2 took" in out.getvalue()
    assert "7 collected" in out.getvalue()


def test_a_machine_with_no_proc_reports_a_collection_without_its_memory(monkeypatch: pytest.MonkeyPatch) -> None:
    """macOS has no `/proc`."""
    monkeypatch.setattr(health, "STATM", Path("/nonexistent/statm"))
    tracing = _RecordingTracing()
    dog = StallWatchdog(threshold=60.0, stream=io.StringIO())
    dog._tracing = tracing
    dog._on_gc("start", {"generation": 2, "collected": 0, "uncollectable": 0})
    dog._on_gc("stop", {"generation": 2, "collected": 7, "uncollectable": 0})
    dog._report_collections()
    assert [s["pynixd.python_gc.collected"] for s in tracing.spans] == [7]
    assert "pynixd.python_gc.rss_bytes" not in tracing.spans[0]


class _FailingTracing(Tracing):
    def __init__(self) -> None:
        self.tried = threading.Event()

    def span(self, name: str, started_ns: int, ended_ns: int, attributes: Mapping[str, AttributeValue]) -> None:
        self.tried.set()
        raise RuntimeError("no span today")


def test_a_failed_report_does_not_end_the_watchdog() -> None:
    """Without the thread, no later stall leaves a trace."""
    tracing = _FailingTracing()
    dog = StallWatchdog(threshold=60.0, interval=0.01, stream=io.StringIO())
    thread = dog.start(tracing=tracing)
    try:
        for _ in range(2):
            tracing.tried.clear()
            gc.collect()
            assert tracing.tried.wait(10), "the watchdog reports no collection"
    finally:
        dog.stop()
        thread.join(timeout=5)


def test_a_collection_that_began_before_the_watchdog_counts_for_nothing() -> None:
    """The hook then hears of the end alone; measured from zero, the collection took as long as the machine is up."""
    dog = StallWatchdog(threshold=60.0, stream=io.StringIO())
    ended = {"generation": 2, "collected": 0, "uncollectable": 0}
    before = _full_collections("sum")
    dog._on_gc("stop", ended)
    assert not dog._collections

    dog._on_gc("start", ended)
    dog._on_gc("stop", ended)
    dog._on_gc("stop", ended)
    assert len(dog._collections) == 1
    assert _full_collections("sum") - before < 60


def test_collections_that_nobody_reports_do_not_fill_the_memory() -> None:
    dog = StallWatchdog(threshold=60.0, stream=io.StringIO())
    for _ in range(1005):
        dog._on_gc("start", {"generation": 2, "collected": 0, "uncollectable": 0})
        dog._on_gc("stop", {"generation": 2, "collected": 0, "uncollectable": 0})
    assert len(dog._collections) == 1000
    assert dog._collections_lost == 5
