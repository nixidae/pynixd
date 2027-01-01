""":class:`Tracing` over the OpenTelemetry SDK, sent as OTLP/HTTP. nixidae/nixidae#1570.

The loop only starts and ends spans. An ended span goes into the batch
processor's queue, and the processor's own thread encodes and sends it, so no
export work runs on the loop. The queue is bounded: past :attr:`queue_size` the
processor drops spans, and :class:`_Drops` counts them.

Each span gets its parent as an explicit context, never through
:mod:`contextvars`: a build crosses tasks, and a context attached in one task cannot
be detached in another.
"""

from __future__ import annotations

import contextlib
import logging
import math
import threading
import time
from dataclasses import dataclass
from typing import TYPE_CHECKING

import structlog
from opentelemetry import trace
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.sdk._shared_internal import BatchProcessor
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor, SpanExporter, SpanExportResult
from opentelemetry.trace import Status, StatusCode
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator

from . import metrics
from .operation_parts import Parts, opened
from .placement_trace import span_attributes
from .tracing import BuildTrace, Ending, OpTrace, Phase, Tracing

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator, Mapping, Sequence

    from opentelemetry.context import Context
    from opentelemetry.sdk.trace import ReadableSpan
    from opentelemetry.trace import Span, Tracer

    from pynixd_store.build_stats import BuildObservation

    from .build_queue import QueuedBuild
    from .config import TracingSettings
    from .placement_trace import PlacementDecision
    from .tracing import AttributeValue, SessionIdentity

log = structlog.get_logger(__name__)

_BATCH = 512
"""Spans in one request, the SDK's default. It refuses a queue that is shorter than a batch."""

_PROPAGATOR = TraceContextTextMapPropagator()
"""W3C trace context: what ``open-telemetry`` carries on the daemon protocol, as Determinate's Nix sends it."""

# The processor logs a warning for each span it drops, on the thread that ends
# the span: the event loop. A full queue would write one line per span there.
logging.getLogger("opentelemetry.sdk._shared_internal").setLevel(logging.ERROR)


def _figures(observation: BuildObservation) -> dict[str, AttributeValue]:
    """What an attempt cost, without what nobody measured."""

    def ms(us: int | None) -> int | None:
        return None if us is None else round(us / 1000)

    figures = {
        "inputs_ms": observation.inputs_ms,
        "inputs_bytes": observation.inputs_bytes,
        "build_ms": observation.build_ms,
        "pull_ms": observation.pull_ms,
        "pull_bytes": observation.pull_bytes,
        "send_ms": observation.send_ms,
        "receive_ms": observation.receive_ms,
        "fetch_ms": observation.fetch_ms,
        "import_ms": observation.import_ms,
        "wait_ms": observation.wait_ms,
        "cores": observation.cores,
        "peak_memory_bytes": observation.peak_memory_bytes,
        "oom_kills": observation.oom_kills,
        "cpu_user_ms": ms(observation.cpu_user_us),
        "cpu_system_ms": ms(observation.cpu_system_us),
        "io_read_bytes": observation.io_read_bytes,
        "io_write_bytes": observation.io_write_bytes,
        "cpu_stall_ms": ms(observation.cpu_stall_us),
        "memory_stall_ms": ms(observation.memory_stall_us),
        "io_stall_ms": ms(observation.io_stall_us),
    }
    return {f"pynixd.{name}": value for name, value in figures.items() if value is not None}


def _context(traceparent: str) -> Context | None:
    return _PROPAGATOR.extract({"traceparent": traceparent}) if traceparent else None


def _show(tracer: Tracer, span: Span, context: Context, parts: Parts) -> None:
    """*span* ends: the sums of its *parts* as attributes, the longest as children."""
    longest = parts.end()
    span.set_attributes(parts.sums())
    for name, started_ns, ended_ns, attributes, error in longest:
        child = tracer.start_span(name, context, attributes=attributes, start_time=started_ns)
        if error is not None:
            child.set_status(Status(StatusCode.ERROR, error))
        child.end(end_time=ended_ns)


def _traceparent(context: Context) -> str:
    carrier: dict[str, str] = {}
    _PROPAGATOR.inject(carrier, context=context)
    return carrier.get("traceparent", "")


class OtelOpTrace(OpTrace):
    """An operation traced from its start."""

    def __init__(self, tracer: Tracer, name: str, identity: SessionIdentity, parent: str) -> None:
        self._tracer = tracer
        self._span = tracer.start_span(name, _context(parent), attributes=identity.attributes())
        self._context = trace.set_span_in_context(self._span)
        self._traceparent = _traceparent(self._context)
        self._parts = Parts(traceparent=self._traceparent)

    def traceparent(self) -> str:
        return self._traceparent

    def parts(self) -> contextlib.AbstractContextManager[object]:
        return opened(self._parts)

    def annotate(self, key: str, value: int | float | str) -> None:
        self._span.set_attribute(key, value)

    @contextlib.contextmanager
    def stage(self, name: str) -> Iterator[None]:
        span = self._tracer.start_span(name, self._context)
        try:
            yield
        except BaseException as e:
            span.set_status(Status(StatusCode.ERROR, type(e).__name__))
            raise
        finally:
            span.end()

    def child(self, name: str, started_ns: int, ended_ns: int, attributes: Mapping[str, AttributeValue]) -> None:
        span = self._tracer.start_span(name, self._context, attributes=dict(attributes), start_time=started_ns)
        span.end(end_time=ended_ns)

    def ended(self, error: str | None = None) -> None:
        _show(self._tracer, self._span, self._context, self._parts)
        if error is not None:
            self._span.set_status(Status(StatusCode.ERROR, error))
        self._span.end()


@dataclass(frozen=True, slots=True)
class _Stage:
    name: str
    started_ns: int
    ended_ns: int
    error: str | None
    attributes: Mapping[str, AttributeValue] | None = None


class SlowOpTrace(OpTrace):
    """An operation that becomes a span only when it ends slow or failed, with the time it started.

    Its stages are kept as times and become child spans with it: a fast operation costs no span at all.
    """

    __slots__ = (
        "_annotations",
        "_identity",
        "_monotonic",
        "_name",
        "_parent",
        "_parts",
        "_stages",
        "_started_ns",
        "_tracing",
    )

    def __init__(self, tracing: OtelTracing, name: str, identity: SessionIdentity, parent: str) -> None:
        self._tracing = tracing
        self._name = name
        self._identity = identity
        self._parent = parent
        self._started_ns = time.time_ns()
        self._monotonic = time.monotonic()
        self._annotations: dict[str, int | float | str] = {}
        self._stages: list[_Stage] = []
        self._parts = Parts()

    def parts(self) -> contextlib.AbstractContextManager[object]:
        return opened(self._parts)

    def annotate(self, key: str, value: int | float | str) -> None:
        self._annotations[key] = value

    @contextlib.contextmanager
    def stage(self, name: str) -> Iterator[None]:
        started = time.time_ns()
        error: str | None = None
        try:
            yield
        except BaseException as e:
            error = type(e).__name__
            raise
        finally:
            self._stages.append(_Stage(name, started, time.time_ns(), error))

    def child(self, name: str, started_ns: int, ended_ns: int, attributes: Mapping[str, AttributeValue]) -> None:
        self._stages.append(_Stage(name, started_ns, ended_ns, None, attributes))

    def ended(self, error: str | None = None) -> None:
        if error is None and time.monotonic() - self._monotonic < self._tracing.slow_op_seconds:
            self._parts.end()
            return
        tracer = self._tracing.tracer
        span = tracer.start_span(
            self._name,
            _context(self._parent),
            attributes={**self._identity.attributes(), **self._annotations},
            start_time=self._started_ns,
        )
        context = trace.set_span_in_context(span)
        for stage in self._stages:
            child = tracer.start_span(
                stage.name,
                context,
                attributes=dict(stage.attributes) if stage.attributes else None,
                start_time=stage.started_ns,
            )
            if stage.error is not None:
                child.set_status(Status(StatusCode.ERROR, stage.error))
            child.end(end_time=stage.ended_ns)
        _show(tracer, span, context, self._parts)
        if error is not None:
            span.set_status(Status(StatusCode.ERROR, error))
        span.end()


class OtelBuildTrace(BuildTrace):
    def __init__(self, tracing: OtelTracing, build: QueuedBuild, parent: str = "") -> None:
        self._tracing = tracing
        self._tracer = tracing.tracer
        # On each attempt too: one trace holds every build of a client's request.
        self._build: dict[str, AttributeValue] = {
            "pynixd.build.id": int(build.build_id),
            "pynixd.drv_path": str(build.request.drv_path),
        }
        self._root: Span = self._tracer.start_span(
            f"build {build.request.drv_path.base_name().removesuffix('.drv')}",
            attributes={
                **self._build,
                "pynixd.system": build.request.derivation.platform,
            },
            context=_context(parent),
        )
        self._root_context = trace.set_span_in_context(self._root)
        self._phase_context: Context | None = None
        self._wait: Span | None = None
        self._wait_reason: str | None = None
        self._attempt: Span | None = None
        self._attempt_context = self._root_context

    def waiting(self, reason: str) -> None:
        if reason == self._wait_reason:
            return
        self._end_wait()
        self._wait_reason = reason
        self._wait = self._tracer.start_span("wait", self._root_context, attributes={"pynixd.reason": reason})

    def placed(self, decision: PlacementDecision) -> None:
        # Not `is_recording`: a build that failed in this decision has ended, and its trace takes a late child.
        if not self._root.get_span_context().trace_flags.sampled:
            return
        at = decision.decided_at_ms * 1_000_000
        self._tracer.start_span(
            "placement", self._root_context, attributes={**self._build, **span_attributes(decision)}, start_time=at
        ).end(end_time=at)

    def assigned(
        self,
        store_id: str,
        *,
        attempt: int,
        cores: int | None,
        expected_peak_bytes: int | None,
        reason: str | None,
    ) -> None:
        self._end_wait()
        self.attempt_ended(Ending.RETRIED, "placed again before the last attempt ended")
        attributes: dict[str, AttributeValue] = {
            **self._build,
            "pynixd.store": store_id,
            "pynixd.attempt": attempt,
        }
        if cores is not None:
            attributes["pynixd.cores"] = cores
        if expected_peak_bytes is not None:
            attributes["pynixd.expected_peak_bytes"] = expected_peak_bytes
        if reason is not None:
            attributes["pynixd.reason"] = reason
        self._attempt = self._tracer.start_span("attempt", self._root_context, attributes=attributes)
        self._attempt_context = trace.set_span_in_context(self._attempt)

    @contextlib.contextmanager
    def phase(self, phase: Phase) -> Iterator[None]:
        span = self._tracer.start_span(str(phase), self._attempt_context)
        context = self._phase_context = trace.set_span_in_context(span)
        parts = Parts(traceparent=_traceparent(context))
        try:
            with opened(parts):
                yield
        except BaseException as e:
            span.set_status(Status(StatusCode.ERROR, type(e).__name__))
            raise
        finally:
            self._phase_context = None
            _show(self._tracer, span, context, parts)
            span.end()

    def event(self, name: str, attributes: Mapping[str, AttributeValue]) -> None:
        (self._attempt or self._root).add_event(name, dict(attributes))

    def annotate(self, attributes: Mapping[str, AttributeValue]) -> None:
        (self._attempt or self._root).set_attributes(dict(attributes))

    def traceparent(self) -> str:
        return _traceparent(self._phase_context or self._attempt_context)

    def joined(self, parent: str) -> None:
        context = _context(parent)
        if context is None or not self._root.is_recording():
            return
        self._root.add_link(trace.get_current_span(context).get_span_context(), {"pynixd.joined": True})

    def observed(self, observation: BuildObservation, observation_id: int | None) -> None:
        # Never the build's span: the figures are one attempt's.
        if self._attempt is None:
            return
        self._attempt.set_attributes(_figures(observation))
        if observation_id is not None:
            self._attempt.set_attribute("pynixd.observation", observation_id)

    def attempt_ended(self, ending: Ending, reason: str | None = None) -> None:
        if self._attempt is None:
            return
        self._attempt.set_attribute("pynixd.ending", str(ending))
        if ending is not Ending.BUILT:
            self._attempt.set_status(Status(StatusCode.ERROR, reason))
        self._attempt.end()
        self._attempt = None
        self._attempt_context = self._root_context

    def ended(
        self,
        ending: Ending,
        *,
        status: int | None = None,
        error: str | None = None,
        observation: BuildObservation | None = None,
    ) -> None:
        if not self._root.is_recording():
            return
        self._end_wait()
        if observation is not None:
            # A build that failed writes no row, and has no figures yet.
            self.observed(observation, None)
        self.attempt_ended(ending, error)
        self._root.set_attribute("pynixd.ending", str(ending))
        if status is not None:
            self._root.set_attribute("pynixd.status", status)
        if ending is not Ending.BUILT:
            self._root.set_status(Status(StatusCode.ERROR, error))
        self._root.end()
        self._tracing.open.discard(self)

    def _end_wait(self) -> None:
        if self._wait is not None:
            self._wait.end()
        self._wait = None
        self._wait_reason = None


_DROPS_LOGGED_EVERY = 60.0
"""Seconds between two lines about dropped spans."""


class _Drops:
    """What the batch processor tells of its queue (its ``ProcessorMetricsT``). The queue drops on the thread that
    ends the span, so this only counts there."""

    def __init__(self, queue_size: int) -> None:
        self._queue_size = queue_size
        self._untold = 0
        self._told_at = -math.inf

    def register_queue_size(self, get_queue_size: Callable[[], int]) -> None:
        """Nothing here reads the length."""

    def finish_items(self, count: int, error: Exception | None) -> None:
        """A batch left the queue: the end of a burst is told here."""
        self._tell()

    def drop_items(self, count: int) -> None:
        metrics.TRACING_SPANS_DROPPED.inc(count)
        self._untold += count
        self._tell()

    def _tell(self) -> None:
        now = time.monotonic()
        if self._untold and now - self._told_at >= _DROPS_LOGGED_EVERY:
            untold, self._untold, self._told_at = self._untold, 0, now
            log.warning("tracing_spans_dropped", dropped=untold, queue_size=self._queue_size)


class _Counting(SpanExporter):
    """*inner*, with each span that it does not deliver counted: it left the queue and nobody sends it again."""

    def __init__(self, inner: SpanExporter) -> None:
        self._inner = inner

    def export(self, spans: Sequence[ReadableSpan]) -> SpanExportResult:
        result = SpanExportResult.FAILURE
        try:
            result = self._inner.export(spans)
        finally:
            if result is not SpanExportResult.SUCCESS:
                metrics.TRACING_SPANS_DROPPED.inc(len(spans))
        return result

    def shutdown(self) -> None:
        self._inner.shutdown()

    def force_flush(self, timeout_millis: int = 30000) -> bool:
        return self._inner.force_flush(timeout_millis)


class _Batches(BatchProcessor["ReadableSpan"]):
    """The SDK's queue and thread, for a process that forks.

    The SDK starts its thread again in each child of ``os.fork``. The children of pynixd set up a build's namespaces and
    end no span, and Linux refuses ``unshare(CLONE_NEWUSER)`` with EINVAL to a process with two threads.
    """

    def _at_fork_reinit(self) -> None:
        """Nothing: a child sends no span."""


class _Processor(BatchSpanProcessor):
    def __init__(self, exporter: SpanExporter, settings: TracingSettings) -> None:
        """Without the constructor of the SDK's class: it makes the queue itself, and takes its counters only from a meter
        provider and an environment variable."""
        self._batch_processor = _Batches(
            _Counting(exporter),
            schedule_delay_millis=settings.schedule_delay * 1000,
            max_export_batch_size=min(_BATCH, settings.queue_size),
            export_timeout_millis=settings.export_timeout * 1000,
            max_queue_size=settings.queue_size,
            exporting="Span",
            metrics=_Drops(settings.queue_size),
        )


def headers(settings: TracingSettings) -> dict[str, str]:
    """What the collector wants to see of this pynixd. Reads a file."""
    if settings.bearer_token_file is None:
        return {}
    return {"Authorization": f"Bearer {settings.bearer_token_file.read_text().strip()}"}


class OtelTracing(Tracing):
    def __init__(self, provider: TracerProvider, shutdown_timeout: float, slow_op_seconds: float) -> None:
        self.provider = provider
        self.tracer: Tracer = provider.get_tracer("pynixd")
        self.shutdown_timeout = shutdown_timeout
        self.slow_op_seconds = slow_op_seconds
        self.open: set[OtelBuildTrace] = set()

    @classmethod
    def start(cls, settings: TracingSettings, exporter: SpanExporter | None = None) -> OtelTracing:
        """A provider that sends to ``settings.endpoint``, or to *exporter*. Reads files: run it in a thread."""
        if exporter is None:
            exporter = OTLPSpanExporter(
                endpoint=settings.endpoint, headers=headers(settings), timeout=settings.export_timeout
            )
        provider = TracerProvider(
            resource=Resource.create({"service.name": settings.service_name}),
            shutdown_on_exit=False,
        )
        provider.add_span_processor(_Processor(exporter, settings))
        tracing = cls(provider, settings.shutdown_timeout, settings.slow_op_seconds)
        # The SDK's first span imports and compiles what the loop must not. A provider with no processor sends
        # nothing.
        warmup = TracerProvider(shutdown_on_exit=False).get_tracer("pynixd").start_span("warmup")
        _PROPAGATOR.inject({}, context=_PROPAGATOR.extract({"traceparent": ""}))
        warmup.end()
        log.info("tracing_started", endpoint=settings.endpoint, service=settings.service_name)
        return tracing

    def build(self, build: QueuedBuild, parent: str = "") -> BuildTrace:
        trace_ = OtelBuildTrace(self, build, parent)
        self.open.add(trace_)
        return trace_

    def op(self, name: str, identity: SessionIdentity, parent: str = "", *, always: bool = False) -> OpTrace:
        if always:
            return OtelOpTrace(self.tracer, name, identity, parent)
        return SlowOpTrace(self, name, identity, parent)

    def span(self, name: str, started_ns: int, ended_ns: int, attributes: Mapping[str, AttributeValue]) -> None:
        self.tracer.start_span(name, attributes=dict(attributes), start_time=started_ns).end(end_time=ended_ns)

    def close(self) -> None:
        for open_trace in list(self.open):
            open_trace.ended(Ending.STOPPED, error="pynixd stopped")
        # The processor's shutdown takes no timeout and waits up to 30 s on an endpoint that does not answer. A
        # daemon thread runs it, so an exit waits `shutdown_timeout` at most and leaves it behind.
        shutdown = threading.Thread(target=self.provider.shutdown, name="pynixd-tracing-shutdown", daemon=True)
        shutdown.start()
        shutdown.join(self.shutdown_timeout)
        if shutdown.is_alive():
            log.warning("tracing_shutdown_timed_out", seconds=self.shutdown_timeout)
