"""What a fake store that is no `Store` subclass says to `engine_store_of`, `route_of` and the goals' AutoGC."""

from __future__ import annotations

from types import MappingProxyType
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Mapping

    from pynixd.auto_gc import AutoGcService
    from pynixd.op_routes import OpRoute
    from pynixd.store.engine_store import EngineStore


class NotRouted:
    """`Store`'s defaults: no engine store, no AutoGC, and no routes, so the daemon answers every operation."""

    engine_store: EngineStore | None = None
    auto_gc: AutoGcService | None = None
    routes: Mapping[int, OpRoute] = MappingProxyType({})
