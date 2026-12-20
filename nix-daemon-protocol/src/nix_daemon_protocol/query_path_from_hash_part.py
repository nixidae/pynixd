"""QueryPathFromHashPart operation — WireRequest/WireResponse types."""

from __future__ import annotations

from typing import ClassVar

from .store_path import StorePath
from .wire_ops import WireRequest, WireResponse


class QueryPathFromHashPartResponse(WireResponse):
    """QueryPathFromHashPart response: the path, or ``None`` when no valid path has the hash part.

    Nix writes ``std::optional<StorePath>`` (``daemon.cc:446``): the empty string for none.
    """

    value: StorePath | None = None


class QueryPathFromHashPartRequest(WireRequest):
    """QueryPathFromHashPart request — hash prefix string (NOT a :class:`StorePath`)."""

    op: ClassVar[int] = 29
    response_type = QueryPathFromHashPartResponse
    path: str
