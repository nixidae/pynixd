"""Handler for PynixdSignBuildTrace (op 122)."""

from __future__ import annotations

import time
from typing import TYPE_CHECKING, ClassVar, Final

from nix_daemon_protocol.logs import LogNext
from pynixd_store.errors import PynixdError

from ..daemon_extensions.pynixd_sign_build_trace import PynixdSignBuildTraceRequest, PynixdSignBuildTraceResponse
from ..serde.auth import Role
from ..session import current
from ._base import Handler, read_request

if TYPE_CHECKING:
    from ..serde.context import RequestContext

PROGRESS_SECONDS: Final = 5.0


class PynixdSignBuildTraceHandler(Handler):
    """Admin-only: a signature of this store is the operator's word."""

    op: ClassVar[int] = 122

    async def handle(self, ctx: RequestContext) -> object | None:
        request = await read_request(PynixdSignBuildTraceRequest, ctx.proxy.read_context)
        if ctx.role < Role.ADMIN:
            await ctx.proxy.send_error("Operation 'PynixdSignBuildTrace' requires administrative privileges.")
            return None
        signer = ctx.proxy.ctx.signer
        try:
            if signer is None:
                raise PynixdError("pynixd does not manage this store, so it has no build trace to sign")
            counts = await signer.sign_recorded(
                unproven_after=request.unproven_after if request.unproven else None,
                dry_run=request.dry_run,
                progress=_Progress().step,
            )
        except PynixdError as exc:
            await ctx.proxy.send_error(str(exc))
            return None
        return PynixdSignBuildTraceResponse.model_validate({verdict.value: count for verdict, count in counts.items()})


class _Progress:
    """Says how many entries are done, every :data:`PROGRESS_SECONDS`."""

    def __init__(self) -> None:
        self._said = time.monotonic()

    async def step(self, done: int) -> None:
        now = time.monotonic()
        client = current().client
        if client is not None and now - self._said >= PROGRESS_SECONDS:
            self._said = now
            await client.send(LogNext(text=f"looked at {done} entries"))
