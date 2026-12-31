"""The spans of a rented machine, until its controller fetches them. ``docs/design/builder-traces.md``."""

from __future__ import annotations

import threading
from collections import deque
from typing import TYPE_CHECKING, Final

import anyio.to_thread
from opentelemetry.exporter.otlp.proto.common.trace_encoder import encode_spans
from opentelemetry.sdk.trace.export import SpanExporter, SpanExportResult

from .tracing_otel import OtelTracing

if TYPE_CHECKING:
    from collections.abc import Sequence

    from opentelemetry.sdk.trace import ReadableSpan

    from .config import TracingSettings

KEPT_BYTES: Final = 4 * 1024 * 1024
"""About 14,000 spans. A controller that never asks leaves this much here."""


class KeptSpans(SpanExporter):
    """Keeps the newest ended spans as OTLP, up to *limit* bytes. The batch processor's thread adds them."""

    def __init__(self, limit: int = KEPT_BYTES) -> None:
        self._limit = limit
        self._batches: deque[tuple[bytes, int]] = deque()
        """Each with the number of its spans."""
        self._size = 0
        self._dropped = 0
        self._lock = threading.Lock()

    def export(self, spans: Sequence[ReadableSpan]) -> SpanExportResult:
        batch = encode_spans(spans).SerializeToString()
        with self._lock:
            self._batches.append((batch, len(spans)))
            self._size += len(batch)
            while self._size > self._limit:
                self._drop()
        return SpanExportResult.SUCCESS

    def shutdown(self) -> None:
        """Nothing to close."""

    def take(self, most: int) -> tuple[bytes, int]:
        """The oldest batches, *most* bytes together, as one ``ExportTraceServiceRequest``, and how many spans were dropped
        since the last call. They are gone from here.

        A batch that is longer than *most* goes too: nobody could ever take it.
        """
        taken: list[bytes] = []
        room = most
        with self._lock:
            while self._batches:
                size = len(self._batches[0][0])
                if size > most:
                    self._drop()
                elif size <= room:
                    room -= size
                    taken.append(self._pop()[0])
                else:
                    break
            dropped, self._dropped = self._dropped, 0
        # Messages of one type in a row are one message that has the lists of all.
        return b"".join(taken), dropped

    def _pop(self) -> tuple[bytes, int]:
        batch, spans = self._batches.popleft()
        self._size -= len(batch)
        return batch, spans

    def _drop(self) -> None:
        self._dropped += self._pop()[1]


class SpanStore:
    """The tracing of a machine that sends its spans to nobody, and what its controller takes."""

    def __init__(self, settings: TracingSettings, kept: KeptSpans | None = None) -> None:
        self._kept = kept or KeptSpans()
        self.tracing = OtelTracing.start(settings, self._kept)

    async def take(self, most: int) -> tuple[bytes, int]:
        """:meth:`KeptSpans.take`, also of the spans that ended just now."""

        def take() -> tuple[bytes, int]:
            # Without a limit of time, which the SDK ignores: it only encodes into memory.
            self.tracing.provider.force_flush()
            return self._kept.take(most)

        return await anyio.to_thread.run_sync(take)
