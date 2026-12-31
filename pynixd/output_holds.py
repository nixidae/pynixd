"""Outputs a remote build left on its builder, rooted there until the requests that built them end.

``docs/design/deferred-outputs.md``, nixidae/nixidae#2043. The locks and limits: ``docs/design/liveness.md``, part E.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Final, Protocol

import anyio
import structlog

from nix_daemon_protocol.logging import is_reply_error
from pynixd.exceptions import InfrastructureError, error_text
from pynixd.execution import add_temp_roots
from pynixd.serde import QueryValidPathsRequest

if TYPE_CHECKING:
    from collections.abc import Collection, Iterable, Sequence

    from nix_daemon_protocol.ids import RequestId, StoreId
    from nix_daemon_protocol.store_path import StorePath
    from pynixd.execution import HoldConn

log = structlog.get_logger(__name__)

CLOSE_LIMIT: Final = 1.0
"""How long the closes of one release may take together. A hold's connection has nothing to say at its end, and its
transport closes in either case."""


class Holds(Protocol):
    """A store that opens a connection of its own for a hold, outside its pools, and keeps its transport for it."""

    @property
    def store_id(self) -> StoreId: ...

    async def open_hold(self) -> HoldConn: ...


@dataclass(slots=True)
class _StoreHold:
    """What one store holds. Every field but *conn* and *in_step* changes with no wait in between."""

    turn: anyio.Lock = field(default_factory=anyio.Lock)
    """Whose turn it is to speak on *conn*. Only a hold takes it: the end of a request waits for no builder."""
    conn: HoldConn | None = None
    in_step: bool = False
    """Whether *conn* takes another request. One that a limit cut still roots its paths, and its next answer
    belongs to the request that was cut."""
    holding: int = 0
    """The holds that run now. The last one closes *conn* when no request needs it."""
    requests: set[RequestId] = field(default_factory=set)
    paths: set[StorePath] = field(default_factory=set)


class OutputHolds:
    """One connection per store roots every held output there; it closes when the last request holding one ends.

    Temporary roots end only with their connection, so a released path stays rooted until every hold on its store
    ends. A request lives minutes, and the paths are the ones its builds made, so that costs disk on a builder that
    stays up anyway.

    Not the build's pooled transfer connection: a pool slot held for a whole request starves the pulls and pushes
    that share the pool, and a pooled connection's context ends in the task that opened it.
    """

    def __init__(self) -> None:
        self._stores: dict[StoreId, _StoreHold] = {}
        self._changed = anyio.Event()

    @property
    def changed(self) -> anyio.Event:
        """Set at the next change of what a store holds, or for whom. Take it before you read, and then wait for it."""
        return self._changed

    def _tell(self) -> None:
        self._changed.set()
        self._changed = anyio.Event()

    def holding(self, store_id: StoreId) -> bool:
        """Whether *store_id* holds an output for a request that has not ended."""
        held = self._stores.get(store_id)
        return held is not None and bool(held.requests)

    def outputs(self, store_id: StoreId) -> frozenset[StorePath]:
        """The outputs held on *store_id*: what its builds made, not the rest of their closure."""
        held = self._stores.get(store_id)
        return frozenset() if held is None else frozenset(held.paths)

    async def hold(self, store: Holds, paths: Collection[StorePath], requests: Collection[RequestId]) -> bool:
        """Root *paths* on *store* until each of *requests* ended (:meth:`release`). ``False`` when each one ended
        meanwhile: nothing is held then.

        *requests* is read once *store* has answered, so give the live collection: a request that ends before that
        must be gone from it when :meth:`release` runs, or its hold stays for ever.

        Call it while another connection still roots *paths*: the build connection, whose worker holds them. It waits
        for *store* with no limit of its own, and a caller may cut it at any time.
        """
        held = self._stores.setdefault(store.store_id, _StoreHold())
        held.holding += 1
        try:
            async with held.turn:
                await self._root(held, store, set(paths))
            now = set(requests)
            held.requests |= now
            self._tell()
            log.info("outputs_held", store_id=store.store_id, paths=len(paths), requests=len(held.requests))
            return bool(now)
        finally:
            held.holding -= 1
            await self._close_unneeded([(store.store_id, held)])

    async def _root(self, held: _StoreHold, store: Holds, paths: set[StorePath]) -> None:
        """Root *paths* on the connection of *held*, or on a new one that roots the paths of the old one too."""
        if held.conn is not None and held.in_step:
            held.in_step = False
            try:
                await add_temp_roots(held.conn, paths - held.paths)
            except Exception as e:
                if is_reply_error(e):
                    held.in_step = True
                    raise
                log.info("hold_connection_lost", store_id=store.store_id, error=error_text(e))
            else:
                held.in_step = True
                held.paths |= paths
                return
        conn = await store.open_hold()
        try:
            await add_temp_roots(conn, paths | held.paths)
            await self._still_there(held, store, conn, paths)
        except BaseException:
            await _close([conn])
            raise
        old, held.conn, held.in_step = held.conn, conn, True
        held.paths |= paths
        if old is not None:
            await _close([old])

    async def _still_there(self, held: _StoreHold, store: Holds, conn: HoldConn, paths: set[StorePath]) -> None:
        """Forget what *store* deleted while no connection rooted it; raise when *paths* are part of that.

        A root on a path that is gone succeeds.
        """
        asked = paths | held.paths
        answer = await conn.call(QueryValidPathsRequest(paths=asked, substitute=0), raise_on_error=True)
        if not (gone := asked - set(answer.paths)):
            return
        log.warning("held_outputs_lost", store_id=store.store_id, paths=sorted(map(str, gone)))
        held.paths -= gone
        if lost := paths & gone:
            raise InfrastructureError(f"{store.store_id} no longer holds {', '.join(sorted(map(str, lost)))}")

    def store_left(self) -> None:
        """A store is gone. What it held stays named until the requests end."""
        self._tell()

    def join(self, store_id: StoreId, request_id: RequestId) -> None:
        """*request_id* takes part in what *store_id* holds: it joined a build whose outputs are held there already."""
        if (held := self._stores.get(store_id)) is not None:
            held.requests.add(request_id)

    async def release(self, request_id: RequestId) -> None:
        """*request_id* ended: close each hold that no request needs any more."""
        for held in self._stores.values():
            held.requests.discard(request_id)
        await self._close_unneeded(list(self._stores.items()))

    async def _close_unneeded(self, stores: Iterable[tuple[StoreId, _StoreHold]]) -> None:
        """Forget each of *stores* that no request needs and no hold works on, then close their connections."""
        conns = []
        for store_id, held in stores:
            if held.requests or held.holding or self._stores.get(store_id) is not held:
                continue
            del self._stores[store_id]
            self._tell()
            if held.conn is not None:
                conns.append(held.conn)
                log.info("outputs_released", store_id=store_id, paths=len(held.paths))
        await _close(conns)


async def _close(conns: Sequence[HoldConn]) -> None:
    deadline = anyio.current_time() + CLOSE_LIMIT
    for conn in conns:
        with anyio.CancelScope(deadline=deadline, shield=True):
            await conn.close()
