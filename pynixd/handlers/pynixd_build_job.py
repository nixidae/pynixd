"""Handler for PynixdBuildJob (op 115): a build pod's own job, from its grant."""

from __future__ import annotations

from typing import TYPE_CHECKING, ClassVar

from ..daemon_extensions.pynixd_build_job import PynixdBuildJobRequest, PynixdBuildJobResponse
from ._base import Handler, read_request

if TYPE_CHECKING:
    from ..serde.context import RequestContext


class PynixdBuildJobHandler(Handler):
    """Answers the request the session's grant holds; a session with no grant gets none."""

    op: ClassVar[int] = 115

    async def handle(self, ctx: RequestContext) -> object | None:
        await read_request(PynixdBuildJobRequest, ctx.proxy.read_context)
        grant = ctx.proxy.grant
        if grant is None:
            await ctx.proxy.send_error("Operation 'PynixdBuildJob' is for a build pod's session only.")
            return None
        return PynixdBuildJobResponse(request=grant.request)
