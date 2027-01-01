"""What a fake store that is no `Store` subclass says to the goals' AutoGC and the collector."""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pynixd.auto_gc import AutoGcService
    from pynixd.store.sandbox_builder import SandboxBuilder


class NotAStore:
    """`Store`'s defaults: no AutoGC, and no sandbox builder, so no derivation plugins."""

    auto_gc: AutoGcService | None = None
    sandbox_builder: SandboxBuilder | None = None
    gc_waits_for: str | None = None
