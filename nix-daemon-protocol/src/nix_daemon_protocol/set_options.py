"""SetOptions operation — WireRequest/WireResponse types."""

from __future__ import annotations

from typing import Annotated, ClassVar

from .protocol import Verbosity
from .wire_integer import UNSIGNED
from .wire_message import EmplacedMap, WireField
from .wire_ops import WireRequest, WireResponse
from .wire_time import TimeSpan


class SetOptionsResponse(WireResponse):
    """SetOptions response — no body fields, just stderr/WireLogs."""


class SetOptionsRequest(WireRequest):
    """SetOptions request: twelve numbers, each ``readInt``, then the overrides (``daemon.cc:836``).

    :attr:`build_verbosity` is no level: the daemon builds verbosely when it is 0 (``daemon.cc:847``).
    """

    op: ClassVar[int] = 19
    response_type = SetOptionsResponse
    keep_failed: Annotated[int, UNSIGNED]
    keep_going: Annotated[int, UNSIGNED]
    try_fallback: Annotated[int, UNSIGNED]
    verbosity: Verbosity
    max_build_jobs: Annotated[int, UNSIGNED]
    max_silent_time: TimeSpan
    obsolete_use_build_hook: Annotated[int, UNSIGNED]
    build_verbosity: Annotated[int, UNSIGNED]
    obsolete_log_type: Annotated[int, UNSIGNED]
    obsolete_print_build_trace: Annotated[int, UNSIGNED]
    build_cores: Annotated[int, UNSIGNED]
    use_substitutes: Annotated[int, UNSIGNED]
    overrides: Annotated[dict[str, str], EmplacedMap(UNSIGNED)] = WireField(default_factory=dict)
