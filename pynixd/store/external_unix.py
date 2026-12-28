"""Daemon-backed store for an existing local Unix socket."""

from __future__ import annotations

from typing import TYPE_CHECKING

from .daemon import DaemonStore

if TYPE_CHECKING:
    from ..config import ExternalUnixStoreSpec
    from ..connection import Connection


class ExternalUnixStore(DaemonStore):
    """Connect to an already-running Nix daemon over a Unix socket.

    This is used for ``unix://...`` substituters. It never starts, stops, or
    schedules builds on the daemon; it only exposes store queries and NAR reads
    through the normal daemon store interface.
    """

    def __init__(self, spec: ExternalUnixStoreSpec) -> None:
        """Configure external Unix socket connection."""
        super().__init__(spec)
        self.socket_path = spec.socket_path
        self.monitor_enabled = spec.monitor
        self.monitor = None

    async def create_conn(self) -> Connection:
        """Create a connection by connecting to the external Unix socket."""
        return await self.unix_conn(self.socket_path, store_path=self.store_path)
