"""Handler for AddIndirectRoot (op 12)."""

from __future__ import annotations

from typing import TYPE_CHECKING, ClassVar

from ..serde import AddIndirectRootRequest
from ..store.abilities import GcStore, require
from ..store.engine_store import write_router
from ._base import Handler, read_request

if TYPE_CHECKING:
    from ..serde.context import RequestContext


class AddIndirectRootHandler(Handler):
    """Server handler for AddIndirectRoot. Nix allows it to every client, ``daemon.cc:694``."""

    op: ClassVar[int] = 12

    async def handle(self, ctx: RequestContext) -> object | None:
        """Decode the request; the store's write router adds the root."""
        req = await read_request(AddIndirectRootRequest, ctx.proxy.read_context)
        require(ctx.proxy.local_store, GcStore)
        return await write_router(ctx.proxy.local_store).add_indirect_root(req.path)
