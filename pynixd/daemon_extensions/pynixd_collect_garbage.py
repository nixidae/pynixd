"""PynixdCollectGarbage operation — WireRequest/WireResponse types."""

from __future__ import annotations

from typing import ClassVar

from nix_daemon_protocol.store_path import StorePath  # noqa: TC001
from nix_daemon_protocol.wire_message import WireField
from nix_daemon_protocol.wire_ops import WireRequest, WireResponse

from .protocol import PynixdGCAction  # noqa: TC001


class PynixdCollectGarbageResponse(WireResponse):
    """PynixdCollectGarbage response — the paths and their bytes, and for a dry-run what an execute takes of them.

    An execute stops at the store's ``gc_target_usage``, and a dry-run
    answers every droppable path. The fields after :attr:`bytes` say how the
    two differ (nixidae/nixidae#2017). An execute leaves them unset.
    """

    store_paths: set[StorePath] = WireField(default_factory=set)
    """The paths deleted, or every path a dry-run may delete."""
    bytes: int = 0
    """The bytes freed. A dry-run sums NAR sizes: an upper bound."""
    used: int = 0
    """Bytes used of :attr:`capacity`: the store's file system, or its bucket."""
    capacity: int = 0
    """``0`` when the usage is unknown."""
    has_target: bool = False
    target_used: int = 0
    """The use an execute stops at, when :attr:`has_target`."""
    may_execute: bool = False
    """The store permits an execute (``gc_allow_execute``)."""
    would_take: int = 0
    """The paths an execute takes now."""
    would_free: int = 0
    """About the bytes it frees: disk blocks or objects up to the target, NAR sizes with no target."""
    dead_bytes: int = 0
    """NAR bytes of every dead path, those too young for ``gc_max_age`` included. ``0`` when the plan has no count."""
    held_back: int = 0
    """Paths the plan leaves because the cold tier does not hold them."""


class PynixdCollectGarbageRequest(WireRequest):
    """PynixdCollectGarbage request — GC action (DRY_RUN or EXECUTE).

    *limit* narrows a pass and never widens it, riding a presence flag
    because the codec answers ``None`` only for string-ish scalars: an
    absent numeric has no wire shape. There is deliberately no
    target-usage override on the wire -- the daemon protocol has no
    floating-point type, and the store's ``gc_target_usage`` already sets
    policy. Both default off.

    New fields are a flag day for this operation: the body is read
    strictly, so a sender and a daemon from different revisions desync
    past the first unknown field. That is acceptable because the only
    sender is ``pynixd gc``, which ships in the same package as the daemon.
    """

    op: ClassVar[int] = 101
    is_extension: ClassVar[bool] = True
    response_type = PynixdCollectGarbageResponse
    action: PynixdGCAction
    has_limit: bool = False
    """Whether *limit* bounds this pass. Off deletes the whole plan."""
    limit: int = 0
    """Delete at most this many paths, weight order first. ``0`` is unset;
    negative is refused. A dry-run reports the same head it would delete."""
