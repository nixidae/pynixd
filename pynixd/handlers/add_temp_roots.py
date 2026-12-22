"""Handler for AddTempRoots (op 49)."""

from __future__ import annotations

from typing import TYPE_CHECKING, ClassVar

from ..serde import AddTempRootsRequest, AddTempRootsResponse
from ._base import Handler, read_request

if TYPE_CHECKING:
    from ..serde.context import RequestContext


class AddTempRootsHandler(Handler):
    """Server handler for AddTempRoots — pynixd holds each root itself.

    The batch form of AddTempRoot (op 11): ``copyPaths`` of Nix pins the
    destination set with it before every copy, so without this handler a
    new client silently holds no roots on pynixd at all — the feature gate
    has no fallback for old daemons. Like op 11 the roots belong to the
    client session, so the set goes through :meth:`DaemonProxy.add_temp_roots`,
    one write for all of it, and no backend is involved. Issue #66.
    """

    op: ClassVar[int] = 49

    async def handle(self, ctx: RequestContext) -> object | None:
        """Decode the path set, hold each for this session, and report success."""
        req = await read_request(AddTempRootsRequest, ctx.proxy.read_context)
        await ctx.proxy.add_temp_roots(list(req.paths))
        return AddTempRootsResponse.fast(value=1)  # type: ignore[return-value]  # the base returns object | None
