"""Outputs a remote build left on its builder, rooted there until the requests that built them end.

``docs/design/deferred-outputs.md``, nixidae/nixidae#2043.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Final, Protocol

import anyio
import structlog

from pynixd.execution import add_temp_roots

if TYPE_CHECKING:
    from collections.abc import Collection

    from nix_daemon_protocol.ids import RequestId, StoreId
    from nix_daemon_protocol.store_path import StorePath
    from pynixd.execution import HoldConn

log = structlog.get_logger(__name__)

CLOSE_TIMEOUT: Final = 10.0
"""How long the close of a hold connection may take: the builder may be gone, and the close must not wait for it."""


class Holds(Protocol):
    """A store that opens a connection of its own for a hold, outside its pools, and keeps its transport for it."""

    @property
    def store_id(self) -> StoreId: ...

    async def open_hold(self) -> HoldConn: ...


@dataclass(slots=True)
class _StoreHold:
    conn: HoldConn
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
        self._lock = anyio.Lock()

    def holding(self, store_id: StoreId) -> bool:
        """Whether *store_id* holds an output for a request that has not ended."""
        return store_id in self._stores

    def outputs(self, store_id: StoreId) -> frozenset[StorePath]:
        """The outputs held on *store_id*: what its builds made, not the rest of their closure."""
        held = self._stores.get(store_id)
        return frozenset() if held is None else frozenset(held.paths)

    async def hold(self, store: Holds, paths: Collection[StorePath], requests: Collection[RequestId]) -> None:
        """Root *paths* on *store* until each of *requests* ended (:meth:`release`).

        Call it while another connection still roots *paths*: the build connection, whose worker holds them.
        """
        async with self._lock:
            held = self._stores.get(store.store_id)
            if held is None:
                held = _StoreHold(await store.open_hold())
                self._stores[store.store_id] = held
            new = set(paths) - held.paths
            try:
                if new:
                    await add_temp_roots(held.conn, new)
            except BaseException:
                # A root that failed means a broken connection, whose roots are gone for every request: the next
                # hold opens a new one.
                del self._stores[store.store_id]
                await _close(held)
                raise
            held.paths |= new
            held.requests |= set(requests)
            log.info("outputs_held", store_id=store.store_id, paths=len(new), requests=len(held.requests))

    async def release(self, request_id: RequestId) -> None:
        """*request_id* ended: close each hold that no request needs any more."""
        async with self._lock:
            ended = []
            for store_id, held in list(self._stores.items()):
                held.requests.discard(request_id)
                if not held.requests:
                    ended.append((store_id, self._stores.pop(store_id)))
        for store_id, held in ended:
            await _close(held)
            log.info("outputs_released", store_id=store_id, paths=len(held.paths))


async def _close(held: _StoreHold) -> None:
    with anyio.move_on_after(CLOSE_TIMEOUT, shield=True):
        await held.conn.close()
