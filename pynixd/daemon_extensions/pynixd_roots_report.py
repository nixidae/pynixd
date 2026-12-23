"""PynixdRootsReport operation — WireRequest/WireResponse types."""

from __future__ import annotations

from typing import ClassVar

from nix_daemon_protocol.wire_message import WireField, WireModel
from nix_daemon_protocol.wire_ops import WireRequest, WireResponse


class RootsReportRow(WireModel):
    """One root's storage: full and exclusive path counts and bytes."""

    label: str = ""
    group: str = ""
    since: int = 0
    """When the root appeared, in seconds since the epoch; ``0`` is unknown."""
    detail: str = WireField(default="", text_errors="surrogateescape")
    """The oldest process of a session, or the client behind a temporary root."""
    matched: bool = False
    """The request's ``without`` and ``older_than`` take it away."""
    full_paths: int = 0
    full_bytes: int = 0
    exclusive_paths: int = 0
    exclusive_bytes: int = 0


class RootsReportGroup(WireModel):
    """The storage of a group of roots together: exclusive is what no root outside the group keeps."""

    name: str = ""
    roots: int = 0
    since: int = 0
    """When its oldest root appeared; ``0`` is unknown."""
    full_paths: int = 0
    full_bytes: int = 0
    exclusive_paths: int = 0
    exclusive_bytes: int = 0


class PynixdRootsReportResponse(WireResponse):
    """PynixdRootsReport response — one row per root that attributes storage, and one per group."""

    rows: list[RootsReportRow] = WireField(default_factory=list)
    groups: list[RootsReportGroup] = WireField(default_factory=list)
    freed_paths: int = 0
    """The paths that go dead without the matched roots."""
    freed_bytes: int = 0


class PynixdRootsReportRequest(WireRequest):
    """PynixdRootsReport request — full and exclusive storage per root, and a what-if.

    The daemon walks its own roots and closes each one over the store graph.
    Slicing to a top-N happens on the client; the computation attributes
    every root exactly either way.

    New fields are a flag day for this operation: the body is read
    strictly, so a sender and a daemon from different revisions desync
    past the first unknown field. That is acceptable because the only
    sender is ``pynixd roots``, which ships in the same package as the daemon.
    """

    op: ClassVar[int] = 110
    is_extension: ClassVar[bool] = True
    response_type = PynixdRootsReportResponse

    without: list[str] = WireField(default_factory=list)
    """Globs over the labels: what goes dead if the roots they name go."""
    has_older_than: bool = False
    older_than: int = 0
    """Seconds: of those roots, only the ones older than this. Without globs, of all roots."""
