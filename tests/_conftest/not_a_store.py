"""What a fake store that is no `Store` subclass says to the goals' AutoGC."""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pynixd.auto_gc import AutoGcService


class NotAStore:
    """`Store`'s default: no AutoGC."""

    auto_gc: AutoGcService | None = None
