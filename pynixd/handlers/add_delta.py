"""Handler for AddDelta (op 116): a path from a manifest and the files this store lacks (``docs/design/delta-transfer.md``)."""

from __future__ import annotations

import io
from typing import TYPE_CHECKING, ClassVar, Final

import anyio
import anyio.from_thread
import anyio.to_thread
import structlog

from pynixd_store.errors import PynixdError
from pynixd_store.manifest import ManifestError, decode
from pynixd_store.source import BlockingReader, Bounded

from ..exceptions import ClosingError
from ..serde import AddDeltaRequest, AddDeltaResponse, AddDeltaWanted
from ..serde.auth import Role
from ..store.engine_store import delta_sink
from ..wire import FramedReader
from ..write_router import Write
from ._base import Handler, read_request
from ._import import pull_backend_references, sign_admins_paths, write_client

if TYPE_CHECKING:
    from collections.abc import Callable

    from pynixd_store.manifest import Manifest

    from ..proxy import DaemonProxy
    from ..serde.context import RequestContext

logger = structlog.get_logger(__name__)

MAX_MANIFEST_BYTES: Final = 1 << 30
"""The longest manifest the receiver reads: 16 million files at the 66 bytes a file measured (nixidae/nixidae#1976)."""

MAX_ITEMS: Final = 1 << 24
"""The most items the receiver decodes: the same 16 million files."""


class DeltaError(PynixdError):
    """The sender broke the exchange: a manifest that does not decode, or contents beyond what was asked."""


async def _read_manifest(frames: FramedReader) -> Manifest:
    """The manifest the sender framed, decoded on a worker thread; refuses one over :data:`MAX_MANIFEST_BYTES`."""
    data = bytearray()
    while chunk := await frames.next_chunk():
        data += chunk
        if len(data) > MAX_MANIFEST_BYTES:
            raise DeltaError(f"a manifest over {MAX_MANIFEST_BYTES} bytes")

    def decoded() -> Manifest:
        stream = io.BytesIO(data)
        found = decode(stream.read, max_items=MAX_ITEMS)
        if stream.tell() != len(data):
            raise ManifestError(f"{len(data) - stream.tell()} bytes after the manifest")
        return found

    return await anyio.to_thread.run_sync(decoded)


class _Exchange:
    """The receiver's half after the manifest: the answer of what it lacks, then the contents of those files."""

    def __init__(self, proxy: DaemonProxy, found: Manifest) -> None:
        self._proxy = proxy
        self._sizes = found.digests()
        self._index = {digest: i for i, digest in enumerate(self._sizes)}
        self._contents: FramedReader | None = None

    async def ask(self, digests: list[bytes]) -> Bounded:
        """Answer :class:`AddDeltaWanted` for *digests*; the contents follow as one framed stream."""
        if self._contents is not None:
            raise RuntimeError("AddDelta answers once")
        proxy = self._proxy
        await proxy.client.flush()
        await AddDeltaWanted(indexes=[self._index[digest] for digest in digests]).to_writer(proxy.write_context)
        await proxy.w.drain()
        self._contents = FramedReader(proxy.r)
        return Bounded(self._contents, sum(self._sizes[digest] for digest in digests))

    def fetch(self, digests: list[bytes]) -> Callable[[int], bytes]:
        """:data:`~pynixd_store.manifest.Fetch` for the stage, on its worker thread."""
        return BlockingReader(anyio.from_thread.run(self.ask, digests))

    async def finish(self) -> None:
        """Answer that nothing is wanted when the stage never asked, and refuse contents past what was asked."""
        contents = self._contents
        if contents is None:
            await self.ask([])
            contents = self._contents
        if contents is not None and await contents.read(1):
            raise DeltaError("the sender sent more than the files it was asked for")

    async def end(self) -> None:
        """Read the contents to the end of their stream, once asked: the next operation starts after it."""
        if self._contents is not None:
            await self._contents.ensure_eof()


class AddDeltaHandler(Handler):
    """Server handler for AddDelta: administrators only, and only a store that takes deltas."""

    op: ClassVar[int] = 116

    async def handle(self, ctx: RequestContext) -> AddDeltaResponse:
        """Read the manifest, stage the path from ``.links`` and the files the sender then sends, and register it."""
        structlog.contextvars.bind_contextvars(operation=type(self).__name__)
        req = await read_request(AddDeltaRequest, ctx.proxy.read_context)
        # Before the manifest, which is not read: the session ends.
        if ctx.role < Role.ADMIN:
            raise ClosingError("Operation 'AddDelta' requires administrative privileges.")
        sink = delta_sink(ctx.proxy.local_store)
        if sink is None:
            raise ClosingError(f"store '{ctx.proxy.local_store.store_id}' takes no delta")

        await ctx.proxy.add_temp_root(req.info.path)
        frames = FramedReader(ctx.proxy.r)
        try:
            found = await _read_manifest(frames)
        finally:
            await frames.ensure_eof()
        exchange = _Exchange(ctx.proxy, found)
        try:
            await pull_backend_references(ctx, req.info.info.references, {str(req.info.path)})
            await sink.add_delta(
                Write(op=AddDeltaRequest.name, info=req.info),
                found,
                exchange.fetch,
                dont_check_sigs=req.dont_check_sigs,
                client=write_client(ctx),
            )
            await exchange.finish()
        finally:
            await exchange.end()
        await sign_admins_paths(ctx, {str(req.info.path): req.info.info})
        return AddDeltaResponse()
