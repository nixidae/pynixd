"""The life of each build as lines of the log (``developer.trace``), beside the spans of :mod:`tracing_otel`."""

from __future__ import annotations

import contextlib
import time
from typing import TYPE_CHECKING

from pynixd_store.developer import Subsystem, tell

from .tracing import BuildTrace, Tracing

if TYPE_CHECKING:
    from collections.abc import Iterator, Mapping

    from pynixd_store.build_stats import BuildObservation

    from .build_queue import QueuedBuild
    from .placement_trace import PlacementDecision
    from .tracing import AttributeValue, Ending, OpTrace, Phase, SessionIdentity


class LoggedBuildTrace(BuildTrace):
    """Writes what happens to one build to the log (``developer.trace``), and hands it on to *inner*."""

    def __init__(self, build: QueuedBuild, inner: BuildTrace) -> None:
        self._id, self._drv, self._inner = str(build.build_id), str(build.request.drv_path), inner
        self._reason: str | None = None
        self._started = time.monotonic()
        self._tell("build_queued")

    def _tell(self, event: str, **values: object) -> None:
        tell(Subsystem.BUILDS, event, build_id=self._id, drv=self._drv, **values)

    def waiting(self, reason: str) -> None:
        if reason != self._reason:
            self._reason = reason
            self._tell("build_waits", reason=reason)
        self._inner.waiting(reason)

    def placed(self, decision: PlacementDecision) -> None:
        # `PlacementTrace.record` tells it to the log.
        self._inner.placed(decision)

    def assigned(
        self,
        store_id: str,
        *,
        attempt: int,
        cores: int | None,
        expected_peak_bytes: int | None,
        reason: str | None,
    ) -> None:
        self._reason = None
        self._tell(
            "build_assigned",
            store=store_id,
            attempt=attempt,
            cores=cores,
            expected_peak_bytes=expected_peak_bytes,
            reason=reason,
        )
        self._inner.assigned(
            store_id, attempt=attempt, cores=cores, expected_peak_bytes=expected_peak_bytes, reason=reason
        )

    @contextlib.contextmanager
    def phase(self, phase: Phase) -> Iterator[None]:
        started = time.monotonic()
        self._tell("build_phase_started", phase=str(phase))
        try:
            with self._inner.phase(phase):
                yield
        finally:
            self._tell("build_phase_ended", phase=str(phase), seconds=round(time.monotonic() - started, 3))

    def event(self, name: str, attributes: Mapping[str, AttributeValue]) -> None:
        self._tell("build_event", name=name, attributes=dict(attributes))
        self._inner.event(name, attributes)

    def annotate(self, attributes: Mapping[str, AttributeValue]) -> None:
        self._tell("build_measured", attributes=dict(attributes))
        self._inner.annotate(attributes)

    def traceparent(self) -> str:
        return self._inner.traceparent()

    def joined(self, parent: str) -> None:
        self._tell("build_joined")
        self._inner.joined(parent)

    def observed(self, observation: BuildObservation, observation_id: int | None) -> None:
        self._inner.observed(observation, observation_id)

    def attempt_ended(self, ending: Ending, reason: str | None = None) -> None:
        self._tell("build_attempt_ended", ending=str(ending), reason=reason)
        self._inner.attempt_ended(ending, reason)

    def ended(
        self,
        ending: Ending,
        *,
        status: int | None = None,
        error: str | None = None,
        observation: BuildObservation | None = None,
    ) -> None:
        self._tell(
            "build_ended",
            ending=str(ending),
            status=status,
            error=error,
            seconds=round(time.monotonic() - self._started, 3),
        )
        self._inner.ended(ending, status=status, error=error, observation=observation)


class LoggedTracing(Tracing):
    """Logs each build, and leaves operations and spans to *inner*."""

    def __init__(self, inner: Tracing) -> None:
        self._inner = inner

    def build(self, build: QueuedBuild, parent: str = "") -> BuildTrace:
        return LoggedBuildTrace(build, self._inner.build(build, parent))

    def op(self, name: str, identity: SessionIdentity, parent: str = "", *, always: bool = False) -> OpTrace:
        return self._inner.op(name, identity, parent, always=always)

    def span(self, name: str, started_ns: int, ended_ns: int, attributes: Mapping[str, AttributeValue]) -> None:
        self._inner.span(name, started_ns, ended_ns, attributes)

    def close(self) -> None:
        self._inner.close()
