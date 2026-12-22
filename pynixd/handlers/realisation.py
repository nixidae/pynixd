"""Handlers for RegisterDrvOutput (op 42) and QueryRealisation (op 43): the build-trace key as Nix 2.34 reads it.

Without ``realisation-with-path-not-hash``, the key is one string, ``<hash>!<output>``, and RegisterDrvOutput carries the
whole realisation as one JSON string (``common-protocol.cc:56`` of 2.34). Nix reads both after ``startWork``
(``daemon.cc:958``, ``:972``), with ``DrvOutput::parse`` and the ``Realisation`` JSON reader. pynixd reads them with ports of
those (:mod:`pynixd_store.build_trace`), so it refuses what Nix refuses, in Nix's words, and keys the build trace as Nix's
database keys it: the hash in base16 with its algorithm. With the feature, the request reads as fields.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, ClassVar

from nix_daemon_protocol.constants import FEATURE_REALISATION_WITH_PATH
from nix_daemon_protocol.drv_output import DrvOutput
from nix_daemon_protocol.query_realisation import QueryRealisationRequest
from nix_daemon_protocol.realisation import Realisation
from nix_daemon_protocol.register_drv_output import RegisterDrvOutputRequest
from nix_daemon_protocol.signature import Signature
from nix_daemon_protocol.store_path import StorePath
from pynixd_store.build_trace import JSONError, parse_build_trace_entry, parse_drv_output

from ..exceptions import ClosingError, PynixdError
from ._base import Handler, read_request

if TYPE_CHECKING:
    from nix_daemon_protocol.wire_ops import WireRequest

    from ..serde.context import RequestContext


async def _execute(ctx: RequestContext, request: WireRequest) -> object | None:
    response: object | None = await ctx.proxy.execute(request)
    return response


async def _read_text(ctx: RequestContext) -> str:
    # Nix reads bytes; a byte that is no UTF-8 stays a surrogate, which the JSON reader refuses as nlohmann does.
    return (await ctx.proxy.read_context.reader.read_bytes()).decode(errors="surrogateescape")


class RegisterDrvOutputHandler(Handler):
    """Server handler for RegisterDrvOutput. Nix allows it to every client, ``daemon.cc:958`` of 2.34."""

    op: ClassVar[int] = 42

    async def handle(self, ctx: RequestContext) -> object | None:
        """Read the realisation as Nix 2.34 reads it; the store records it."""
        read_context = ctx.proxy.read_context
        if FEATURE_REALISATION_WITH_PATH in read_context.features:
            return await _execute(ctx, await read_request(RegisterDrvOutputRequest, read_context))
        try:
            entry = parse_build_trace_entry(await _read_text(ctx))
        except JSONError as error:
            # What nlohmann throws is no `nix::Error`: `processConnection` sends it and closes (`daemon.cc:1119`).
            raise ClosingError(str(error)) from error
        except ValueError as error:
            raise PynixdError(str(error)) from error
        realisation = Realisation(
            id=DrvOutput(entry.key.to_string()),
            out_path=StorePath(entry.value.out_path.base()),
            signatures=[Signature(s) for s in sorted(entry.value.signatures)],
        )
        return await _execute(ctx, RegisterDrvOutputRequest(realisation=realisation))


class QueryRealisationHandler(Handler):
    """Server handler for QueryRealisation. Nix allows it to every client, ``daemon.cc:972`` of 2.34."""

    op: ClassVar[int] = 43

    async def handle(self, ctx: RequestContext) -> object | None:
        """Read the key as Nix 2.34 reads it; the store answers."""
        read_context = ctx.proxy.read_context
        if FEATURE_REALISATION_WITH_PATH in read_context.features:
            return await _execute(ctx, await read_request(QueryRealisationRequest, read_context))
        try:
            key = parse_drv_output(await _read_text(ctx))
        except ValueError as error:
            raise PynixdError(str(error)) from error
        return await _execute(ctx, QueryRealisationRequest(drv_output=DrvOutput(key.to_string())))
