"""
Reverse initiator — builder side that connects to a controller's reverse acceptor.

The initiator connects via :func:`asyncssh.connect_reverse`, acts as an SSH
server, and serves incoming ``nix-daemon --stdio`` sessions via
:class:`DaemonProxy`.  On disconnect it retries with exponential backoff.
"""

from __future__ import annotations

import contextlib
import json
import os
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING

import anyio
import anyio.to_thread
import asyncssh
import structlog
from pydantic import ValidationError

from nix_daemon_protocol.ids import LOCAL_STORE_ID

from . import wire
from .config import ReverseInitiatorSettings, ScheduleMode
from .end_notice import EC2
from .hangup import ssh_hangup
from .housekeeping import LIMIT_SECONDS
from .provisioning.ticket import LEASE_COMMAND, JoinTicket, Lease
from .proxy import DaemonProxy
from .serde.auth import Role
from .ssh_auth import load_pinned_keys
from .ssh_known_hosts import host_pattern, named_keys, read_known_hosts, record_file, record_first_use
from .store.local_host import BuildCapacity
from .wire import SSHNixReader, SSHNixWriter

if TYPE_CHECKING:
    from collections.abc import Sequence

    from .context import PynixdContext

log = structlog.get_logger(__name__)

_REGISTRATION_COMMAND = "pynixd-register"


def declared_capacity(capacity: BuildCapacity) -> tuple[int, int | None]:
    """The :attr:`~BuildCapacity.max_jobs` and :attr:`~BuildCapacity.cores` a proxying builder registers: its own Nix's.

    Every build goes to the local daemon, and its owner sized the machine for those two:
    sg1's ``nix-daemon.service`` caps memory at 20 GiB for ``cores = 8``, ``max-jobs = 2``.
    The CPU count declared 48 slots there, and 11 builds thrashed in the cap
    (nixidae/nixidae#1568). ``max-jobs = 0`` builds nothing here, so it declares the CPU count.
    """
    return capacity.max_jobs or os.process_cpu_count() or 1, capacity.cores


async def write_lease(path: anyio.Path, lease: Lease) -> None:
    """Replace *path* with *lease* at once: the idle guard reads it from another process at any time."""
    await path.parent.mkdir(parents=True, exist_ok=True)
    partial = path.with_name(f".{path.name}.partial")
    await partial.write_text(lease.model_dump_json())
    await partial.replace(path)


@dataclass(slots=True)
class FirstUse:
    """The acceptor a builder dials, and the controller keys the first-use record names for it."""

    path: Path
    host: str
    port: int
    named: list[asyncssh.SSHKey] | None
    """``None`` when no entry names the acceptor: the key that logs in is recorded."""


class _ReverseSSHServer(asyncssh.SSHServer):
    """SSH server that admits the controller keys it is given, else the key recorded for the acceptor.

    On the reverse path the builder dials and then serves SSH, so whoever
    answers the dial logs in as the controller and gets a trusted
    ``nix-daemon`` session. With no pin, a spoofed name or a hostile path
    can add unsigned paths to this store, and the real controller later
    builds on them. nixidae/security#59. With no pin, the first key that
    logs in is recorded and no other is admitted later, as OpenSSH's
    ``accept-new``. nixidae/nixidae#1811.
    """

    def __init__(self, controllers: Sequence[asyncssh.SSHKey] | None = None, first_use: FirstUse | None = None) -> None:
        self._controllers = controllers
        self._first_use = first_use
        self._unrecorded: asyncssh.SSHKey | None = None
        self._conn: asyncssh.SSHServerConnection | None = None
        self._settled = anyio.Event()
        self._admitted = False

    def connection_made(self, conn: asyncssh.SSHServerConnection) -> None:
        self._conn = conn

    def begin_auth(self, username: str) -> bool:
        return True

    def public_key_auth_supported(self) -> bool:
        return True

    def validate_public_key(self, username: str, key: asyncssh.SSHKey) -> bool:
        if self._controllers is not None:
            return key in self._controllers
        if self._first_use is None:
            return False
        if self._first_use.named is not None:
            if key not in self._first_use.named:
                log.warning(
                    "reverse_controller_key_changed",
                    acceptor=host_pattern(self._first_use.host, self._first_use.port),
                    fingerprint=key.get_fingerprint(),
                    known_hosts=str(self._first_use.path),
                )
            return key in self._first_use.named
        # asyncssh asks again for the key the client signs with, so the last key asked about logged in.
        self._unrecorded = key
        return True

    async def auth_completed(self) -> None:
        try:
            if self._first_use is not None and self._unrecorded is not None:
                use = self._first_use
                await record_first_use(use.path, use.host, use.port, self._unrecorded)
            self._admitted = True
        except (OSError, asyncssh.Error):
            log.exception("reverse_controller_key_unrecorded")
            if self._conn is not None:
                self._conn.close()
        finally:
            self._settled.set()

    async def admitted(self) -> bool:
        """Whether the login's key is recorded. A key that is not gets no session."""
        await self._settled.wait()
        return self._admitted


def controller_pins(settings: ReverseInitiatorSettings, ticket_key: str | None) -> list[asyncssh.SSHKey] | None:
    """The controller keys a dial admits: the ticket's, else :attr:`~ReverseInitiatorSettings.controller_keys`, else ``None`` for any key."""
    if ticket_key is not None:
        return [asyncssh.import_public_key(ticket_key)]
    if settings.controller_keys is None:
        return None
    return load_pinned_keys(settings.controller_keys)


def first_use(path: Path, host: str, port: int) -> FirstUse:
    """What the record at *path* names for the acceptor at *host*:*port*. Blocking: run it in a thread."""
    return FirstUse(path, host, port, named_keys(read_known_hosts([path]), host, port))


def _reconnect_delay(last: float, connected: float, settings: ReverseInitiatorSettings) -> float:
    """The wait after a connection that lasted *connected* seconds, when the wait before it was *last*."""
    if connected > settings.reconnect_max_delay:
        return settings.reconnect_min_delay
    return min(max(last * 2, settings.reconnect_min_delay), settings.reconnect_max_delay)


class ReverseInitiator:
    """Builder-side component that connects to a controller's reverse acceptor.

    Accepts a :class:`PynixdContext` and settings, connects to the controller,
    registers the local store, and serves daemon protocol sessions via
    :class:`DaemonProxy`.
    """

    def __init__(
        self,
        ctx: PynixdContext,
        settings: ReverseInitiatorSettings,
        ticket: JoinTicket | None = None,
    ) -> None:
        self._ctx = ctx
        self._settings = settings
        self._ticket = ticket
        """Replaces :attr:`~ReverseInitiatorSettings.join_ticket`'s file: a build pod's, from its Secret."""

        store_id = settings.store_id or f"builder-{id(self):x}"
        systems = settings.systems or sorted(self._ctx.local_store.daemon_client.systems or [])
        # A plugin grants its feature as nix.conf grants one (`SandboxBuilder._with_own_features`), so the controller
        # places those builds here whether or not the settings repeat it.
        local = self._ctx.stores.get(LOCAL_STORE_ID)
        sandbox = local.sandbox_builder if local is not None else None
        plugin_features = sandbox.plugin_features if sandbox is not None else frozenset[str]()
        term_features = sandbox.term_features if sandbox is not None else frozenset[str]()
        system_features = sorted({*settings.offered_features, *plugin_features, *term_features})

        self._registration_info: dict[str, object] = {
            "store_id": store_id,
            "systems": systems,
            "system_features": system_features,
            "nix_version": "pynixd-0.1.0",
            "nix_bin": settings.nix_bin,
            "max_jobs": settings.max_jobs or os.process_cpu_count() or 1,
            "cores": None,
            "enforce_sandbox": local is not None and local.enforce_sandbox,
            "only_no_chroot": sandbox is not None and sandbox.only_no_chroot,
        }
        if settings.node_tolerations is not None:
            if node := settings.node:
                self._registration_info["node"] = node.model_dump()
            else:
                log.warning("reverse_initiator_names_no_node", reason="KUBE_NODE_NAME is not set")
        self.ended = anyio.Event()
        """Set when :meth:`run` returned: no controller has a connection to this builder, and none gets one."""
        self._registration = json.dumps(self._registration_info).encode()
        """What ``pynixd-register`` answers: the info, with the ticket's token once a dial read one."""

    async def _declare_capacity(self) -> None:
        if self._settings.max_jobs is not None or self._settings.schedule_mode is not ScheduleMode.proxy:
            return
        config = await self._ctx.local_store.read_nix_config()
        max_jobs, cores = declared_capacity(BuildCapacity.from_nix_config(config))
        self._registration_info.update(max_jobs=max_jobs, cores=cores)
        log.info("reverse_initiator_capacity", max_jobs=max_jobs, cores=cores)

    async def run(self) -> None:
        """Connect to the controller and serve daemon sessions forever.

        Returns once :attr:`PynixdContext.leaving` is set and the controller closed the connection.
        Retries on disconnect with exponential backoff, which starts again after a connection that lasted: a
        controller that refuses this builder closes each connection in order, at once.  Only exits on
        cancellation or when :attr:`~ReverseInitiatorSettings.shutdown_on_connect_failure_seconds` is exceeded.
        """
        try:
            await self._serve()
        finally:
            self.ended.set()

    async def _serve(self) -> None:
        await self._declare_capacity()
        shutdown_s = self._settings.shutdown_on_connect_failure_seconds
        delay = 0.0
        while True:
            began, failed = anyio.current_time(), False
            try:
                await self._connect_and_serve()
            except anyio.get_cancelled_exc_class():
                return
            except Exception:
                log.exception("reverse_initiator_connection_failed")
                failed = True
            delay = _reconnect_delay(delay, anyio.current_time() - began, self._settings)
            if failed and shutdown_s is not None and delay >= shutdown_s:
                log.critical("reverse_initiator_connect_failure_threshold_reached", delay=delay, threshold=shutdown_s)
                return
            with anyio.move_on_after(delay):
                await self._ctx.leaving.wait()
            if self._ctx.leaving.is_set():
                return

    async def serve_once(self) -> None:
        """Connect, register and serve until the controller closes the connection: a build pod's one build.

        No retry: the controller's join token admits one registration, and a failed dial fails the pod.
        """
        await self._declare_capacity()
        await self._connect_and_serve()

    async def _connect_and_serve(self) -> None:
        # A key file read, or a 2048-bit RSA key made: both stall the loop.
        host_keys = await anyio.to_thread.run_sync(self._load_host_keys)
        host, port = self._settings.acceptor_host, self._settings.acceptor_port
        ticket_key: str | None = None
        registration = self._registration_info
        ticket = self._ticket
        if ticket is None and self._settings.join_ticket is not None:
            ticket = JoinTicket.model_validate_json(await anyio.Path(self._settings.join_ticket).read_text())
        if ticket is not None:
            host = ticket.acceptor_host or host
            port = ticket.acceptor_port or port
            ticket_key = ticket.controller_key
            registration = {**registration, "join_token": ticket.token}
        if self._ctx.housekeeping is not None:
            registration = {**registration, "housekeeping": True}
        self._registration = json.dumps(registration).encode()
        controllers = await anyio.to_thread.run_sync(controller_pins, self._settings, ticket_key)
        unpinned = None
        if controllers is None:
            unpinned = await anyio.to_thread.run_sync(first_use, record_file(self._ctx.settings), host, port)

        log.info("reverse_initiator_connecting", host=host, port=port, ticket=ticket is not None)

        conn = await asyncssh.connect_reverse(
            host,
            port,
            server_host_keys=host_keys,
            server_factory=lambda: _ReverseSSHServer(controllers, unpinned),
            authorized_client_keys=None,
            process_factory=self._handle_request,
            encoding=None,
            # asyncssh's own limit is 10, and the controller holds up to `max_connections` of them at once.
            max_sessions=None,
            # Through authentication. Without it a controller that accepts and never speaks, a frozen one, holds the
            # dial for asyncssh's login timeout, 120 s.
            connect_timeout=self._settings.silence,
            keepalive_interval=self._settings.keepalive_interval,
            keepalive_count_max=self._settings.keepalive_count_max,
        )

        log.info("reverse_initiator_connected")
        try:
            await conn.wait_closed()
        except asyncssh.Error:
            log.debug("reverse_initiator_connection_lost")
        finally:
            conn.close()
            with contextlib.suppress(asyncssh.Error):
                await conn.wait_closed()

    def _load_host_keys(self) -> list[asyncssh.SSHKey]:
        if self._settings.server_host_key_paths:
            return [asyncssh.read_private_key(str(p)) for p in self._settings.server_host_key_paths]
        key = asyncssh.generate_private_key("ssh-rsa", key_size=2048)
        log.info("reverse_initiator_ephemeral_key_generated")
        return [key]

    async def _take_lease(self, process: asyncssh.SSHServerProcess[bytes]) -> int:
        try:
            lease = Lease.model_validate_json(await process.stdin.read())
        except ValidationError as error:
            process.stderr.write(f"pynixd: not a lease: {error}\n".encode())
            return 1
        log.info(
            "reverse_initiator_lease",
            idle_seconds=lease.idle_seconds,
            boot_seconds=lease.boot_seconds,
            housekeeping_seconds=lease.housekeeping_seconds,
            end_notice=lease.end_notice,
        )
        if self._ctx.housekeeping is not None:
            self._ctx.housekeeping.allowed = bool(lease.housekeeping_seconds)
            self._ctx.housekeeping.limit_seconds = lease.housekeeping_seconds or LIMIT_SECONDS
        if self._ctx.end_notice is not None and lease.end_notice == EC2:
            self._ctx.end_notice.look()
        if self._settings.idle_lease is not None:
            try:
                await write_lease(anyio.Path(self._settings.idle_lease), lease)
            except OSError as error:
                log.warning(
                    "reverse_initiator_lease_write_failed", path=str(self._settings.idle_lease), error=str(error)
                )
                process.stderr.write(f"pynixd: lease not written: {error}\n".encode())
                return 1
        return 0

    async def _handle_request(self, process: asyncssh.SSHServerProcess[bytes]) -> None:
        server = process.channel.get_connection().get_owner()
        if not isinstance(server, _ReverseSSHServer) or not await server.admitted():
            process.stderr.write(b"pynixd: controller key not recorded\n")
            process.exit(1)
            await process.wait_closed()
            return

        cmd = process.command or ""

        if cmd == _REGISTRATION_COMMAND:
            process.stdout.write(self._registration)
            process.exit(0)
            await process.wait_closed()
            return

        if cmd == LEASE_COMMAND:
            process.exit(await self._take_lease(process))
            await process.wait_closed()
            return

        if "nix-daemon" not in cmd and "nix daemon" not in cmd:
            process.stderr.write(b"pynixd: unsupported command\n")
            process.exit(1)
            await process.wait_closed()
            return

        process.channel.set_write_buffer_limits(
            high=wire._SSH_WINDOW_SIZE,
            low=wire._SSH_WINDOW_SIZE // 4,
        )

        exit_code = 0
        try:
            proxy = DaemonProxy(
                SSHNixReader(process.stdin, identifier="reverse-initiator"),
                SSHNixWriter(process.stdout, identifier="reverse-initiator"),
                ctx=self._ctx,
                # The session on this channel is the party that answered the
                # dial, admitted by `controller_pins` (a ticket's key or
                # `controller_keys`, else the key first recorded). A USER here refuses every
                # input-addressed build the controller delegates, so
                # delegation through a reverse builder never works (the
                # controller blacklists the builder after the first refusal).
                role=Role.ADMIN,
                username="reverse-initiator",
                schedule_mode=self._settings.schedule_mode,
                transport="reverse",
                hangup=ssh_hangup(process),
            )
            await proxy.run()
        except Exception:
            log.exception("reverse_initiator_proxy_session_failed")
            exit_code = 1
        finally:
            process.exit(exit_code)
