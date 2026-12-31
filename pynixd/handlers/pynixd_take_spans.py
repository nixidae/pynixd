"""Handler for PynixdTakeSpans (op 121)."""

from __future__ import annotations

from typing import TYPE_CHECKING, ClassVar

from ..daemon_extensions.pynixd_take_spans import PynixdTakeSpansRequest, PynixdTakeSpansResponse
from ..serde.auth import Role
from ._base import Handler, read_request

if TYPE_CHECKING:
    from ..serde.context import RequestContext


class PynixdTakeSpansHandler(Handler):
    """Admin-only: spans name the paths and the errors of each client, and what one takes no other gets."""

    op: ClassVar[int] = 121

    async def handle(self, ctx: RequestContext) -> object | None:
        request = await read_request(PynixdTakeSpansRequest, ctx.proxy.read_context)
        if ctx.role < Role.ADMIN:
            await ctx.proxy.send_error("Operation 'PynixdTakeSpans' requires administrative privileges.")
            return None
        kept = ctx.proxy.ctx.kept_spans
        if kept is None:
            return PynixdTakeSpansResponse()
        spans, dropped = await kept.take(request.max_bytes)
        return PynixdTakeSpansResponse(spans=spans, dropped=dropped)
