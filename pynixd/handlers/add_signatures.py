"""Handler for AddSignatures (op 37)."""

from __future__ import annotations

from typing import TYPE_CHECKING, ClassVar

from ..serde import AddSignaturesRequest
from ..store.abilities import SignatureStore, require
from ..store.engine_store import write_router
from ..store.marks import referenced_paths
from ._base import Handler, read_request

if TYPE_CHECKING:
    from ..serde.context import RequestContext


class AddSignaturesHandler(Handler):
    """Server handler for AddSignatures. Nix allows it to every client, ``daemon.cc:904``."""

    op: ClassVar[int] = 37

    async def handle(self, ctx: RequestContext) -> object | None:
        """Decode the request; the store's write router merges the signatures."""
        req = await read_request(AddSignaturesRequest, ctx.proxy.read_context)
        await ctx.proxy.hold(referenced_paths(req))
        require(ctx.proxy.local_store, SignatureStore)
        return await write_router(ctx.proxy.local_store).add_signatures(str(req.path), req.sigs)
