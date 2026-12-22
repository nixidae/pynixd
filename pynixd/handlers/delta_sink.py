"""Handlers for QueryDeltaMissing (op 116) and AddDeltaFiles (op 117): a peer pushes a path as its manifest, then the
files this store lacks (:mod:`pynixd.daemon_extensions.delta`, ``docs/design/delta-transfer.md``)."""

from __future__ import annotations

from typing import TYPE_CHECKING, ClassVar

import structlog

from ..delta import read_manifest, send_positions
from ..delta_codec import framed_reader
from ..exceptions import ClosingError, ResponseBroken, error_text
from ..serde import AddDeltaFilesRequest, AddDeltaFilesResponse, QueryDeltaMissingRequest, QueryDeltaMissingResponse
from ..serde.auth import Role
from ..store.engine_store import delta_sink
from ..write_router import Write
from ._base import Handler, read_request
from ._import import pull_backend_references, sign_admins_paths, write_client

if TYPE_CHECKING:
    from ..serde.context import RequestContext
    from ..write_router import EngineWrites

logger = structlog.get_logger(__name__)


def _sink(ctx: RequestContext, op: str) -> EngineWrites:
    """The writes of the store that takes the delta, or the refusal that closes the session: the body stays unread."""
    if ctx.role < Role.ADMIN:
        raise ClosingError(f"Operation '{op}' requires administrative privileges.")
    sink = delta_sink(ctx.proxy.local_store)
    if sink is None:
        raise ClosingError(f"store '{ctx.proxy.local_store.store_id}' takes no delta")
    # A repair checks every file it would share, and a hit shares its entry unchecked.
    if ctx.proxy.repairs_adds:
        raise ClosingError("a session that repairs its adds takes no delta")
    return sink


class QueryDeltaMissingHandler(Handler):
    """Server handler for QueryDeltaMissing: administrators only, and only a store that takes deltas."""

    op: ClassVar[int] = 116

    async def handle(self, ctx: RequestContext) -> QueryDeltaMissingResponse | None:
        """Read the manifest, link this store's hits into a stage the session holds, and answer what it lacks."""
        structlog.contextvars.bind_contextvars(operation=type(self).__name__)
        req = await read_request(QueryDeltaMissingRequest, ctx.proxy.read_context)
        sink = _sink(ctx, req.name)
        frames = framed_reader(req.codec, ctx.proxy.r)
        try:
            found = await read_manifest(frames)
        except Exception as exc:
            if not frames.at_eof:
                # The rest of the manifest is unread, and may be endless: the session ends rather than drain it.
                raise ClosingError(f"pynixd: the manifest of '{req.info.path}' failed: {error_text(exc)}") from exc
            raise
        # After the body: an error before it would leave the manifest's frames to be read as the next op.
        await ctx.proxy.add_temp_root(req.info.path)
        # One open delta for each session: a second query replaces the first.
        if ctx.proxy.open_delta is not None:
            await ctx.proxy.open_delta.close()
            ctx.proxy.open_delta = None
        opened = await sink.open_delta(Write(op=req.name, info=req.info), found)
        if opened is None:
            return QueryDeltaMissingResponse(valid=True)
        ctx.proxy.open_delta = opened
        pending = opened.pending
        logger.debug("delta_opened", path=str(req.info.path), missing=len(pending.positions), size=pending.size)
        await ctx.proxy.client.flush()
        await QueryDeltaMissingResponse(valid=False).to_writer(ctx.proxy.write_context)
        try:
            await send_positions(ctx.proxy.w, pending.positions)
        except Exception as exc:
            raise ResponseBroken(
                f"pynixd: the missing files of '{req.info.path}' broke off: {error_text(exc)}"
            ) from exc
        await ctx.proxy.w.drain()
        return None


class AddDeltaFilesHandler(Handler):
    """Server handler for AddDeltaFiles: the files of the delta the session opened, then the add."""

    op: ClassVar[int] = 117

    async def handle(self, ctx: RequestContext) -> AddDeltaFilesResponse:
        """Write the files the sender sends into the session's stage, and add the path."""
        structlog.contextvars.bind_contextvars(operation=type(self).__name__)
        req = await read_request(AddDeltaFilesRequest, ctx.proxy.read_context)
        sink = _sink(ctx, req.name)
        opened = ctx.proxy.open_delta
        if opened is None or str(opened.info.path) != str(req.path):
            raise ClosingError(f"no delta of '{req.path}' is open in this session")
        ctx.proxy.open_delta = None
        info = opened.info
        frames = framed_reader(req.codec, ctx.proxy.r)
        try:
            try:
                await pull_backend_references(ctx, info.info.references, {str(info.path)})
                await sink.add_delta(
                    Write(op=req.name, info=info),
                    opened,
                    frames,
                    dont_check_sigs=req.dont_check_sigs,
                    client=write_client(ctx),
                )
            except Exception as exc:
                if not frames.at_eof:
                    # The sender reads the answer beside its send, so it stops at this error: no draining gigabytes.
                    raise ClosingError(f"pynixd: the delta of '{info.path}' failed: {error_text(exc)}") from exc
                raise
            # The path became valid while the stage waited, and the add read no file.
            await frames.ensure_eof()
        finally:
            await opened.close()
        await sign_admins_paths(ctx, {str(info.path): info.info})
        return AddDeltaFilesResponse()
