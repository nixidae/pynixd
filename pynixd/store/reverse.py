"""
Reverse store — builder-initiated reverse-SSH connection to the controller.

Each ReverseStore wraps a reverse SSH connection (SSHClientConnection from the
controller's perspective).  ``create_conn()`` opens new ``nix-daemon --stdio``
processes on the builder over this connection, providing full connection pooling
that follows the same pattern as ``SSHSubprocessStore``.
"""

from __future__ import annotations

import functools
from typing import TYPE_CHECKING

import anyio
import structlog

from pynixd_store.builder.capabilities import FeatureKind, kind_of

from .. import wire
from ..connection import Connection
from ..monitor import PeerHealthMonitor
from ..system_features import SystemFeature
from ..terms import TERM_FEATURES
from ..wire import SSHNixReader, SSHNixWriter
from .probe import NO_CHROOT_ENV, PROBE_SYSTEM_SCRIPT
from .scheduled import ProbeState
from .ssh import RemoteStderr, SSHStore, close_process

if TYPE_CHECKING:
    import asyncssh

    from ..config import ReverseStoreSpec
    from ..provisioning.kubernetes import NodeCache

log = structlog.get_logger(__name__)


class ReverseStore(SSHStore):
    """A store where the builder connected TO us via reverse SSH.

    The controller holds an ``SSHClientConnection`` (obtained via
    :func:`asyncssh.listen_reverse`) and uses it to spawn
    ``nix-daemon --stdio`` processes on the builder.
    """

    reconnects_on_close = True
    adopts_proof = True

    def __init__(
        self, spec: ReverseStoreSpec, ssh_conn: asyncssh.SSHClientConnection, nodes: NodeCache | None = None
    ) -> None:
        """Wrap an existing reverse SSH connection for daemon operations on the builder.

        *nodes* is the controller's watch of its cluster, for a builder that names its node.
        """
        super().__init__(spec)
        self._node = spec.node
        self.downloads_results = spec.downloads_results
        self._nodes = nodes
        #: The registration's labels: a pool's ticket names them, and the builder's nix.conf may not.
        self.declared_labels = (
            frozenset(f for f in spec.system_features if kind_of(f) is FeatureKind.LABEL) - TERM_FEATURES
        )
        self._ssh_conn: asyncssh.SSHClientConnection = ssh_conn
        self.nix_bin = spec.nix_bin
        self.build_cores = spec.build_cores
        # Persistent, so `_on_pool_empty` never closes the builder's own
        # connection: this store did not open it and cannot reopen it.
        self.init_ssh_state(monitor_enabled=False, persistent_connection=True)

    @property
    def node_wait(self) -> str | None:
        return None if self._node is None or self._nodes is None else self._nodes.refusal(self._node)

    @property
    def reserved_for(self) -> str | None:
        if self._node is None or self._nodes is None or not self._nodes.reserved(self._node.name):
            return None
        return self._node.feature

    @property
    def node_name(self) -> str | None:
        return None if self._node is None else self._node.name

    @property
    def most_builds(self) -> int | None:
        return None if self._node is None or self._nodes is None else self._nodes.most_builds(self._node.name)

    @property
    def link_lost(self) -> bool:
        return self._ssh_conn.is_closed()

    async def node_gone_for(self, seconds: float) -> None:
        """Return once the builder's node took no pods for *seconds* without a break; for a builder that names no node,
        never."""
        nodes = self._nodes
        if self._node is None or nodes is None:
            await anyio.sleep_forever()
            return
        while True:
            while self.node_wait is None:
                await nodes.changed.wait()
            with anyio.move_on_after(seconds) as waited:
                while self.node_wait is not None:
                    await nodes.changed.wait()
            if waited.cancelled_caught:
                return

    async def start(self, sync_paths: bool = True) -> None:
        """Start the store over the connection the builder already opened.

        Not :meth:`SSHStore.start`: that dials ``self.host``, and a reverse store
        has none. tests/functional/test_reverse_store.py registers one.
        """
        await super(SSHStore, self).start(sync_paths=sync_paths)
        # The builder's own pynixd answers its host's health, disk included;
        # SFTP and `pynixd-agent` cannot reach it. nixidae/nixidae#1013.
        if self.monitor is None:
            self.monitor = PeerHealthMonitor(self.pressure_settings, self.on_pressure_sample, self)
            self.monitor.start(self._background)

    async def close(self) -> None:
        """Close the store, then the builder's connection.

        A store closed by a failed loop is gone from the scheduler, and an open
        connection keeps its builder registered to nothing. Closed, the builder
        reconnects and registers again.
        """
        await super().close()
        self._ssh_conn.close()

    def adopted(self, proof: dict[str, set[str]]) -> dict[str, set[str]]:
        """The builder's proof for its systems, built and software features, with the registration's labels."""
        return {system: features | self.declared_labels for system, features in proof.items()}

    async def create_conn(self) -> Connection:
        """Spawn nix-daemon --stdio on the builder over the reverse SSH connection."""
        conn_id = f"{self.store_id}-{self.conn_counter}"
        cmd = "nix-daemon --stdio" if self.nix_bin == "nix" else f"{self.nix_bin} daemon --stdio"
        log.debug(
            "reverse_spawning_remote_daemon",
            cmd=cmd,
            conn_id=conn_id,
            store_id=self.store_id,
        )
        with self.handshake_deadline():
            proc = await self.opened_whole(
                functools.partial(self._ssh_conn.create_process, cmd, encoding=None), close_process
            )
            proc.channel.set_write_buffer_limits(
                high=wire._SSH_WINDOW_SIZE,
                low=wire._SSH_WINDOW_SIZE // 4,
            )
            conn = Connection(
                SSHNixReader(proc.stdout, identifier=conn_id),
                SSHNixWriter(proc.stdin, identifier=conn_id),
                conn_id,
                store_id=self.store_id,
            )
            stderr = RemoteStderr()
            if self._background.open:
                self._background.spawn(stderr.follow, proc.stderr, conn_id)
            await self.greet(conn, proc, stderr)
        return conn

    async def prove_serves(self, system: str, timeout: float) -> str | None:
        """One echo build through this store; the refusal reason, or None.

        Registration calls this before the scheduler may dispatch here. Any
        failure reads as unproven: refusal, transport error, or timeout. The
        timeout matters most: a wedged serve path answers the probe never,
        and an unbounded probe wedges the registration instead. Issue #80.
        """
        try:
            with anyio.fail_after(timeout):
                _, ok, reason = await self._send_probe(
                    f"probe-system-{system}",
                    system,
                    "",
                    ["-c", PROBE_SYSTEM_SCRIPT.format(system=system)],
                    NO_CHROOT_ENV if SystemFeature.UNSANDBOXED in self.mandatory_features else None,
                )
        except TimeoutError:
            return f"registration probe timed out after {timeout} seconds"
        except Exception as exc:
            log.warning(
                "reverse_probe_error",
                store_id=self.store_id,
                system=system,
                error=str(exc),
                exc_info=True,
            )
            return f"registration probe failed: {exc}"
        return None if ok else reason

    async def probe(self) -> None:
        """Mark as probed immediately — metadata comes from the registration handshake."""
        if self.probe_state == ProbeState.PROBED:
            return
        self.probe_state = ProbeState.PROBED
        self._probe_event.set()
