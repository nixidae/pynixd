"""The pull of a delta: a path from a pynixd that gives deltas, staged from this store's ``.links`` and the files it
lacks (``docs/design/delta-transfer.md``).

One connection carries the whole pull. QueryManifest holds the path for that connection's session, so the source
keeps it until ReadFiles has read its files, and the pool closes the connection after: the root is this pull's alone.
"""

from __future__ import annotations

import contextlib
from typing import TYPE_CHECKING

import anyio.from_thread

from pynixd_store.manifest import first_positions
from pynixd_store.source import BlockingReader, Bounded

from ..delta import DeltaError, read_manifest
from ..exceptions import BackendError
from ..serde import (
    DeltaCodec,
    QueryManifestRequest,
    QueryManifestResponse,
    ReadFilesRequest,
    ReadFilesResponse,
    StorePath,
)
from ..serde.context import ReadContext
from ..session import current
from ..wire import FramedReader
from ..write_router import Write, WriteClient

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Callable

    from nix_daemon_protocol.valid_path_info import ValidPathInfo
    from pynixd_store.manifest import Manifest

    from ..connection import ClientConn, Connection
    from ..write_router import EngineWrites
    from .daemon import DaemonStore


class RemoteDelta:
    """The manifest of a path on a source, and the :data:`~pynixd_store.manifest.Fetch` of its files."""

    def __init__(self, manifest: Manifest, path: StorePath, conn: Connection, logs: ClientConn | None) -> None:
        self.manifest = manifest
        self._path = path
        self._conn = conn
        self._logs = logs
        self._contents: FramedReader | None = None
        self.fetched = 0
        """The bytes of the files the stage asked for."""

    async def _ask(self, digests: list[bytes]) -> Bounded:
        if self._contents is not None:
            raise RuntimeError("a stage fetches once")
        conn = self._conn
        await conn.send_request(
            ReadFilesRequest(path=self._path, codec=DeltaCodec.NONE, positions=first_positions(self.manifest, digests))
        )
        await conn.w.drain()
        await conn.read_reply(ReadFilesResponse, ReadContext.from_conn(conn, sink=self._logs))
        sizes = self.manifest.digests()
        self.fetched = sum(sizes[digest] for digest in digests)
        self._contents = FramedReader(conn.r)
        return Bounded(self._contents, self.fetched)

    def fetch(self, digests: list[bytes]) -> Callable[[int], bytes]:
        """:data:`~pynixd_store.manifest.Fetch` for the stage, on its worker thread: one ReadFiles."""
        return BlockingReader(anyio.from_thread.run(self._ask, digests))

    async def finish(self) -> None:
        """Refuse contents past the files asked for, and read the stream to its end: the next operation starts after
        it."""
        if self._contents is None:
            return
        if await self._contents.read(1):
            raise DeltaError(f"the source sent more than the files of '{self._path}' it was asked for")
        await self._contents.ensure_eof()


@contextlib.asynccontextmanager
async def delta_of(store: DaemonStore, path: str) -> AsyncIterator[RemoteDelta]:
    """The manifest of *path* on *store*, which the source holds until the block ends.

    A failure in the block leaves the connection in the middle of an operation, so the pool closes it, as after a NAR
    read that broke off: draining the rest could mean gigabytes.
    """
    if not store.gives_deltas:
        raise BackendError(f"{store.store_id} gives no delta")
    logs = current().client
    wanted = StorePath(path=path)
    async with store.transfer_conn() as conn:
        conn.holds_roots = True
        await conn.send_request(QueryManifestRequest(path=wanted, codec=DeltaCodec.NONE))
        await conn.w.drain()
        await conn.read_reply(QueryManifestResponse, ReadContext.from_conn(conn, sink=logs))
        frames = FramedReader(conn.r)
        manifest = await read_manifest(frames)
        await frames.ensure_eof()
        delta = RemoteDelta(manifest, wanted, conn, logs)
        yield delta
        await delta.finish()


async def pull_delta(store: DaemonStore, info: ValidPathInfo, sink: EngineWrites, *, dont_check_sigs: bool) -> int:
    """Add *info*'s path from *store* to *sink*'s store as a delta. Answers the bytes of the files that crossed.

    The caller holds the path's references in the sink's store, as for any add.
    """
    async with delta_of(store, str(info.path)) as delta:
        await sink.add_delta(
            Write(op=QueryManifestRequest.name, info=info),
            delta.manifest,
            delta.fetch,
            dont_check_sigs=dont_check_sigs,
            client=WriteClient(),
        )
    return delta.fetched
