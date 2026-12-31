"""The successor of a hand-over, as a builder of the draining process (docs/design/handover-queue.md)."""

from __future__ import annotations

from typing import TYPE_CHECKING

from ..connection import Connection
from .daemon import DaemonStore
from .probe import advertised_matrix

if TYPE_CHECKING:
    from ..config import SuccessorStoreSpec


class SuccessorStore(DaemonStore):
    """A client of the daemon socket, which the successor serves once the draining process closed its listener.

    Both processes serve one store, so a build here needs no input sent and no output pulled.
    """

    records_its_builds = True
    queues_builds = True
    places_builds = True
    watches_silence = False
    """It is on this host, and serves the store of this process: as :attr:`LocalStore.watches_silence`."""
    MAX_CONNECTIONS = 256
    """Each build connection holds one build that waits or runs in the successor, under the successor's limits."""

    @property
    def is_healthy(self) -> bool:
        """Always: a cooldown would fail the builds that only the successor can do, as no other store may come for them.

        A build that cannot reach it goes back to placement, which then passes the successor by for that build.
        """
        return True

    def __init__(self, spec: SuccessorStoreSpec) -> None:
        super().__init__(spec)
        self.socket_path = spec.socket_path
        # Empty, not None: no matrix means "builds anything" (`supports_derivation`), and a successor that has
        # named nothing yet takes nothing.
        self._feature_matrix = {}

    def _on_connection_created(self, conn: Connection) -> None:
        """Take the matrix each handshake names, proven or not: the successor probes its stores after the switch,
        and a later connection learns what they build."""
        super()._on_connection_created(conn)
        self._feature_matrix = advertised_matrix(conn.features)

    async def create_conn(self) -> Connection:
        # A build the successor already runs for a client of its own is joined, not refused as a loop.
        return await self.unix_conn(self.socket_path, delegates=False)
