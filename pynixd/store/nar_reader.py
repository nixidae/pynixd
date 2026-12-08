"""The NARs of one store, read on the route of NarFromPath (op 38).

`pynixd` dumps the store's files (`EngineStore.nar_pieces`). `daemon` reads
the daemon's NAR over one transfer connection. The store picks the
route (`EngineStore.read_nar`, `RoutedStore.read_nar`); every other store reads on the daemon route.
"""

from __future__ import annotations

import contextlib
from typing import TYPE_CHECKING, Self

from nix_daemon_protocol.nar_from_path import NarFromPathRequest

from ..exceptions import BackendError
from ..op_routes import OpRoute
from ..wire import _CHUNK_SIZE
from .engine_store import EngineStore, engine_store_of
from .routed_store import RoutedStore

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator
    from contextlib import AbstractAsyncContextManager
    from types import TracebackType

    from nix_daemon_protocol.store_path import StorePath

    from ..connection import Connection
    from .scheduled import ScheduledStore

NAR_FROM_PATH_OP = NarFromPathRequest.op


class NarReader:
    """`async with NarReader(store, route) as nars:`, then `nars.read(path, nar_size)` for each path.

    The daemon route holds one transfer connection for every read of one
    reader. A read left unfinished marks that connection dirty, and the
    pool closes it.
    The pynixd route opens no connection.

    *nar_size* is the size the consumer already promised its reader (a
    `Content-Length`, a frame of path info). A dump of another size raises.
    """

    def __init__(self, store: ScheduledStore | RoutedStore | EngineStore, route: OpRoute = OpRoute.daemon) -> None:
        self._engine_store = engine_store_of(store)
        if route is not OpRoute.daemon and self._engine_store is None:
            raise TypeError(f"store {store.store_id} has no files to read on the {route} route")
        self.store = store
        self.route = route
        self._conn_cm: AbstractAsyncContextManager[Connection] | None = None
        self._conn: Connection | None = None

    async def __aenter__(self) -> Self:
        if self.route is OpRoute.pynixd:
            return self
        self._conn_cm = self.store.transfer_conn()
        self._conn = await self._conn_cm.__aenter__()
        return self

    async def __aexit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, tb: TracebackType | None
    ) -> None:
        if self._conn_cm is None:
            return
        # A consumer that has every byte closes the generator around this block, which raises GeneratorExit
        # here. The connection's own exit counts any exception as dirty, and sg1 then paid a new SSH
        # connection for each substituted path. Whether a read ended early is `_daemon`'s answer.
        if isinstance(exc, GeneratorExit):
            await self._conn_cm.__aexit__(None, None, None)
        else:
            await self._conn_cm.__aexit__(exc_type, exc, tb)

    async def read(self, path: StorePath, nar_size: int) -> AsyncGenerator[bytes]:
        if nar_size <= 0:
            raise BackendError(f"pynixd: no NAR size for '{path}', so its NAR has no known end")
        # Closed with this generator: `_daemon` marks an abandoned connection before the pool has it back.
        pieces = self._dump(path, nar_size) if self.route is OpRoute.pynixd else self._daemon(path, nar_size)
        async with contextlib.aclosing(pieces):
            async for piece in pieces:
                yield piece

    async def _dump(self, path: StorePath, nar_size: int) -> AsyncGenerator[bytes]:
        if self._engine_store is None:
            raise TypeError(f"store {self.store.store_id} has no files to dump")
        size = 0
        async with contextlib.aclosing(self._engine_store.nar_pieces(path)) as pieces:
            async for piece in pieces:
                size += len(piece)
                if size > nar_size:
                    break
                yield piece
        if size != nar_size:
            raise BackendError(
                f"pynixd: the NAR of '{path}' broke off: the store's files dump to {size} bytes, "
                f"and its path info says {nar_size}"
            )

    async def _daemon(self, path: StorePath, nar_size: int) -> AsyncGenerator[bytes]:
        conn = self._conn
        if conn is None:
            raise RuntimeError("NarReader.read outside `async with`")
        finished = False
        try:
            await conn.send_request(NarFromPathRequest(path=path))
            await conn.w.drain()
            await conn.r.drain_stderr()
            remaining = nar_size
            while remaining > 0:
                chunk = await conn.r.readexactly(min(remaining, _CHUNK_SIZE))
                remaining -= len(chunk)
                # Before the yield: a consumer that has its bytes closes this generator there.
                finished = remaining == 0
                yield chunk
        finally:
            if not finished:
                conn.dirty = True
