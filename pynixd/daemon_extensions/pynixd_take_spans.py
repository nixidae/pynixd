"""PynixdTakeSpans operation — WireRequest/WireResponse types."""

from __future__ import annotations

from typing import ClassVar

from nix_daemon_protocol.wire_ops import WireRequest, WireResponse


class PynixdTakeSpansResponse(WireResponse):
    """Ended spans as one OTLP ``ExportTraceServiceRequest`` in protobuf; empty when there are none."""

    spans: bytes = b""
    dropped: int = 0
    """How many spans the machine dropped since the last request."""


class PynixdTakeSpansRequest(WireRequest):
    """The oldest spans that a rented machine keeps, *max_bytes* at most. The machine forgets them.

    ``docs/design/builder-traces.md``. A pynixd that keeps none answers none.
    """

    op: ClassVar[int] = 121
    is_extension: ClassVar[bool] = True
    response_type = PynixdTakeSpansResponse

    max_bytes: int
