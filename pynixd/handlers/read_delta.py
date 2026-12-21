"""Handlers for QueryManifest (op 117) and ReadFiles (op 118): a peer reads a path as its manifest, then the files
it lacks (``docs/design/delta-transfer.md``)."""

from __future__ import annotations

from typing import TYPE_CHECKING, ClassVar

import structlog

from nix_daemon_protocol.hintfmt import magenta
from pynixd_store.manifest import encode, files_at, read_files
from pynixd_store.source import Pieces

from ..delta import DeltaError, on_a_thread
from ..exceptions import ClosingError, error_text
from ..serde import QueryManifestRequest, QueryManifestResponse, ReadFilesRequest, ReadFilesResponse
from ..serde.auth import Role
from ..store.engine_store import delta_source
from ..wire import send_framed
from ._base import Handler, read_request

if TYPE_CHECKING:
    from collections.abc import Generator

    from nix_daemon_protocol.wire_ops import WireResponse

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


async def _require_valid(source: EngineStore, path: str) -> None:
    if not await source.engine.is_valid_path(path):
        raise DeltaError(f"path '{magenta(path)}' is not valid")


async def _stream(ctx: RequestContext, answer: WireResponse, pieces: Generator[bytes], what: str) -> None:
    """*answer* (``STDERR_LAST``), then *pieces* as one framed stream.

    A failure after ``STDERR_LAST`` ends the session, and the stream lacks its last frame: the peer never reads a cut
    stream as a whole one.
    """
    await ctx.proxy.client.flush()
    await answer.to_writer(ctx.proxy.write_context)
    try:
        async with Pieces(on_a_thread(pieces)) as source:
            await send_framed(source.read, ctx.proxy.w)
    except Exception as exc:
        raise ClosingError(f"pynixd: {what} broke off: {error_text(exc)}") from exc
    await ctx.proxy.w.drain()


class QueryManifestHandler(Handler):
    """Server handler for QueryManifest: administrators only, and only a store that gives deltas."""

    op: ClassVar[int] = 117

    async def handle(self, ctx: RequestContext) -> None:
        """Hold the path for the session, then answer its manifest."""
        structlog.contextvars.bind_contextvars(operation=type(self).__name__)
        req = await read_request(QueryManifestRequest, ctx.proxy.read_context)
        source = _source(ctx, QueryManifestRequest.name)
        path = str(req.path)
        # Before the check: a collector that runs between the two would leave the peer a path that is gone.
        await ctx.proxy.add_temp_root(req.path)
        await _require_valid(source, path)
        outgoing = await source.engine.outgoing(path)
        await _stream(ctx, QueryManifestResponse(), encode(outgoing.manifest), f"the manifest of '{path}'")


class ReadFilesHandler(Handler):
    """Server handler for ReadFiles: administrators only, and only a store that gives deltas."""

    op: ClassVar[int] = 118

    async def handle(self, ctx: RequestContext) -> None:
        """Map the positions with a scan, which reads no file, then answer the contents of those files."""
        structlog.contextvars.bind_contextvars(operation=type(self).__name__)
        req = await read_request(ReadFilesRequest, ctx.proxy.read_context)
        source = _source(ctx, ReadFilesRequest.name)
        path = str(req.path)
        await ctx.proxy.add_temp_root(req.path)
        await _require_valid(source, path)
        files = files_at(await source.engine.scanned(path), req.positions)
        logger.debug("read_files", path=path, files=len(files), size=sum(size for _, size in files))
        await _stream(ctx, ReadFilesResponse(), read_files(files), f"the files of '{path}'")
