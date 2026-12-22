"""Handlers for QueryDeltaManifest (op 118) and ReadDeltaFiles (op 119): a peer pulls a path as its manifest, then the
files it lacks (:mod:`pynixd.daemon_extensions.delta`, ``docs/design/delta-transfer.md``)."""

from __future__ import annotations

from typing import TYPE_CHECKING, ClassVar

import anyio.to_thread
import structlog

from nix_daemon_protocol.hintfmt import magenta
from pynixd_store.manifest import encode, files_at, read_files
from pynixd_store.source import Pieces

from ..delta import DeltaError, on_a_thread, read_positions
from ..delta_codec import pieces_for
from ..exceptions import ClosingError, ResponseBroken, error_text
from ..serde import QueryDeltaManifestRequest, QueryDeltaManifestResponse, ReadDeltaFilesRequest, ReadDeltaFilesResponse
from ..serde.auth import Role
from ..store.engine_store import delta_source
from ..wire import FramedReader, send_framed
from ._base import Handler, read_request

if TYPE_CHECKING:
    from collections.abc import Generator

    from nix_daemon_protocol.wire_ops import WireResponse

    from ..serde import DeltaCodec
    from ..serde.context import RequestContext
    from ..store.engine_store import EngineStore

logger = structlog.get_logger(__name__)


def _source(ctx: RequestContext, op: str) -> EngineStore:
    """The store to read from, or the refusal that closes the session, as Nix's trust refusals do."""
    if ctx.role < Role.ADMIN:
        raise ClosingError(f"Operation '{op}' requires administrative privileges.")
    source = delta_source(ctx.proxy.local_store)
    if source is None:
        raise ClosingError(f"store '{ctx.proxy.local_store.store_id}' gives no delta")
    return source


async def _held(ctx: RequestContext, source: EngineStore, path: str) -> None:
    """Hold *path* for the session, then require it valid: a collector between the two would leave nothing to read."""
    await ctx.proxy.add_temp_root(path)
    if not await source.engine.is_valid_path(path):
        raise DeltaError(f"path '{magenta(path)}' is not valid")


async def _stream(
    ctx: RequestContext, answer: WireResponse, pieces: Generator[bytes], codec: DeltaCodec, what: str
) -> None:
    """*answer* (``STDERR_LAST``), then *pieces* in *codec* as one framed stream. A failure after ``STDERR_LAST`` ends
    the session with the stream short of its last frame, so the peer never reads a cut stream as a whole one."""
    await ctx.proxy.client.flush()
    await answer.to_writer(ctx.proxy.write_context)
    try:
        async with Pieces(on_a_thread(pieces_for(codec, pieces))) as source:
            await send_framed(source.read, ctx.proxy.w)
    except Exception as exc:
        raise ResponseBroken(f"pynixd: {what} broke off: {error_text(exc)}") from exc
    await ctx.proxy.w.drain()


class QueryDeltaManifestHandler(Handler):
    """Server handler for QueryDeltaManifest: administrators only, and only a store that gives deltas."""

    op: ClassVar[int] = 118

    async def handle(self, ctx: RequestContext) -> None:
        """Hold the path for the session, then answer its manifest."""
        structlog.contextvars.bind_contextvars(operation=type(self).__name__)
        req = await read_request(QueryDeltaManifestRequest, ctx.proxy.read_context)
        source = _source(ctx, req.name)
        path = str(req.path)
        await _held(ctx, source, path)
        outgoing = await source.engine.outgoing(path)
        await _stream(
            ctx, QueryDeltaManifestResponse(), encode(outgoing.manifest), req.codec, f"the manifest of '{path}'"
        )


class ReadDeltaFilesHandler(Handler):
    """Server handler for ReadDeltaFiles: administrators only, and only a store that gives deltas."""

    op: ClassVar[int] = 119

    async def handle(self, ctx: RequestContext) -> None:
        """Map the positions with a scan, which reads no file, then answer the contents of those files."""
        structlog.contextvars.bind_contextvars(operation=type(self).__name__)
        req = await read_request(ReadDeltaFilesRequest, ctx.proxy.read_context)
        source = _source(ctx, req.name)
        frames = FramedReader(ctx.proxy.r)
        try:
            positions = await read_positions(frames)
        except Exception as exc:
            if not frames.at_eof:
                # The rest of the positions is unread, and may be endless: the session ends rather than drain it.
                raise ClosingError(f"pynixd: the positions of '{req.path}' failed: {error_text(exc)}") from exc
            raise
        path = str(req.path)
        await _held(ctx, source, path)
        scanned = await source.engine.scanned(path)
        files = await anyio.to_thread.run_sync(files_at, scanned, positions)
        logger.debug("read_delta_files", path=path, files=len(files))
        await _stream(ctx, ReadDeltaFilesResponse(), read_files(files), req.codec, f"the files of '{path}'")
