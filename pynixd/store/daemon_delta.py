"""The pull of a delta: a path from a pynixd that gives deltas, staged from this store's ``.links`` and the files it
lacks (:mod:`pynixd.daemon_extensions.delta`, ``docs/design/delta-transfer.md``).

One connection carries the pull. QueryDeltaManifest holds the path for that connection's session, so the source keeps
it until ReadDeltaFiles has read its files, and the pool closes the connection after: the root is this pull's alone.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from pynixd_store.source import Empty

from ..delta import DeltaError, failing_as_delta, read_manifest, send_positions
from ..serde import (
    AddDeltaFilesRequest,
    DeltaCodec,
    QueryDeltaManifestRequest,
    QueryDeltaManifestResponse,
    ReadDeltaFilesRequest,
    ReadDeltaFilesResponse,
    StorePath,
)
from ..serde.context import ReadContext
from ..session import current
from ..wire import FramedReader
from ..write_router import Write

if TYPE_CHECKING:
    from nix_daemon_protocol.valid_path_info import ValidPathInfo

    from ..write_router import EngineWrites, WriteClient
    from .daemon import DaemonStore


async def pull_delta(
    store: DaemonStore, info: ValidPathInfo, sink: EngineWrites, *, dont_check_sigs: bool, client: WriteClient
) -> int:
    """Add *info*'s path from *store* to *sink*'s store as a delta. Answers the bytes of the files that crossed.

    *client* roots the path in the sink's store, as for any add, and the caller holds its references there. A failure
    while files are unread leaves the connection in the middle of an operation, so the pool closes it: draining the
    rest could mean gigabytes. Every failure of the exchange is a :class:`~pynixd.delta.DeltaError`.
    """
    with failing_as_delta(f"the delta of '{info.path}' from {store.store_id}"):
        return await _pull_delta(store, info, sink, dont_check_sigs=dont_check_sigs, client=client)


async def _pull_delta(
    store: DaemonStore, info: ValidPathInfo, sink: EngineWrites, *, dont_check_sigs: bool, client: WriteClient
) -> int:
    if not store.gives_deltas:
        raise DeltaError(f"{store.store_id} gives no delta")
    logs = current().client
    path = StorePath(path=str(info.path))
    async with store.transfer_conn() as conn:
        conn.holds_roots = True
        await conn.send_request(QueryDeltaManifestRequest(path=path, codec=DeltaCodec.NONE))
        await conn.w.drain()
        await conn.read_reply(QueryDeltaManifestResponse, ReadContext.from_conn(conn, sink=logs))
        frames = FramedReader(conn.r)
        found = await read_manifest(frames)
        await frames.ensure_eof()
        # Both directions add the path on the route of AddDeltaFiles.
        write = Write(op=AddDeltaFilesRequest.name, info=info)
        opened = await sink.open_delta(write, found)
        if opened is None:
            return 0
        try:
            files: FramedReader | None = None
            if opened.pending.positions:
                await conn.send_request(ReadDeltaFilesRequest(path=path, codec=DeltaCodec.NONE))
                await send_positions(conn.w, opened.pending.positions)
                await conn.w.drain()
                await conn.read_reply(ReadDeltaFilesResponse, ReadContext.from_conn(conn, sink=logs))
                files = FramedReader(conn.r)
            await sink.add_delta(
                write, opened, files if files is not None else Empty(), dont_check_sigs=dont_check_sigs, client=client
            )
            if files is not None:
                # The path became valid while the stage waited, and the add read no file.
                await files.ensure_eof()
        finally:
            await opened.close()
        return opened.pending.size
