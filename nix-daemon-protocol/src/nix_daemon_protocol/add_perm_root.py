"""AddPermRoot operation — WireRequest/WireResponse types."""

from __future__ import annotations

from typing import ClassVar

from .constants import proto
from .store_path import StorePath
from .wire_ops import WireRequest, WireResponse


class AddPermRootResponse(WireResponse):
    """AddPermRoot response — gc_root string."""

    gc_root: str


class AddPermRootRequest(WireRequest):
    """AddPermRoot request: a store path, then the root, a path that ``absPath`` makes absolute (``daemon.cc:743``)."""

    op: ClassVar[int] = 47
    min_protocol: ClassVar[int] = proto(1, 36)
    response_type = AddPermRootResponse
    store_path: StorePath
    gc_root: str
