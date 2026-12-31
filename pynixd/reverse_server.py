"""
Reverse store server — accepts reverse-SSH builder registrations on the controller.

Builders connect via :func:`asyncssh.connect_reverse`, acting as SSH servers.
The controller uses :func:`asyncssh.listen_reverse` and receives an
``SSHClientConnection`` for each builder, which it wraps in a
:class:`ReverseStore` and registers with the scheduler for pooled build
dispatching.
"""

from __future__ import annotations

import ipaddress
import json
import math
import socket
from dataclasses import dataclass
from typing import TYPE_CHECKING, Final, Protocol, cast

import anyio
import asyncssh
import structlog
from pydantic import ValidationError

from nix_daemon_protocol.ids import StoreId

from . import builder_platforms
from .config import BuilderNode, ReverseAcceptorSettings, ReverseStoreSpec
from .constants import SSH_ENCRYPTION_ALGS, SSH_KEEPALIVE_COUNT_MAX, SSH_KEEPALIVE_INTERVAL
from .provisioning.ticket import LEASE_COMMAND
from .ssh_auth import load_pinned_keys, write_private_key
from .ssh_startups import Startups, StartupSlot, peer_address
from .store.reverse import ReverseStore
from .system_features import SystemFeature

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

    from .instance import Server
    from .provisioning.ticket import Lease
    from .psi import SystemHealth
    from .scheduler import Scheduler
    from .store import Store
    from .store.pod_tokens import PodClaim

log = structlog.get_logger(__name__)

_REGISTRATION_COMMAND = "pynixd-register"
_REGISTRATION_BYTES: Final = 256 * 1024
"""The longest registration answer. Its systems, features and token take a few hundred bytes."""
LEASE_TIMEOUT = 10.0
NODE_LIST_SECONDS: Final = 10.0
"""How long a builder that names its node waits for the first list of the cluster's nodes. Without that list it joins,
as with an API server that is away."""

UNDECLARED_MAX_JOBS = 8
"""The build slots of a builder that declares no ``max_jobs``. The pool size
was the ceiling, 48, and dynhetz sent 48 fetches to macbook in one minute,
none of which finished in 55 min. nixidae/nixidae#1073."""
REVERSE_TRANSFER_CONNECTIONS = 16
"""The transfer pool of a reverse builder: a quarter of :attr:`~DaemonStore.MAX_CONNECTIONS`."""


def build_slots(declared: object, store_id: str) -> int:
    """The build slots of a registering builder: the ``max_jobs`` it declares, else :data:`UNDECLARED_MAX_JOBS`."""
    if isinstance(declared, int) and not isinstance(declared, bool) and declared >= 1:
        return declared
    if declared is not None:
        log.warning("reverse_builder_max_jobs_invalid", store_id=store_id, max_jobs=declared)
    return UNDECLARED_MAX_JOBS


def builder_node(declared: object, store_id: str) -> BuilderNode | None:
    """The node a registration names, or ``None`` for none and for what is no node: such a builder gets builds always."""
    if declared is None:
        return None
    try:
        return BuilderNode.model_validate(declared)
    except ValidationError as error:
        log.warning("reverse_builder_node_invalid", store_id=store_id, error=str(error))
        return None


@dataclass(frozen=True, slots=True)
class Admitted:
    """A builder the acceptor lets register, and what it may build."""

    store_id: StoreId
    mandatory_features: frozenset[str] = frozenset()
    """Features a build must need to go here (``Machine::mandatoryMet``); a pool sets them on its builders."""
    lease: Lease | None = None
    """What the acceptor tells the builder at registration; a builder no pool launched gets none."""
    pool: str | None = None
    """The pool that launched the builder."""
    fetch_fixed_inputs_from: int | None = None
    """`StoreSpecBase.fetch_fixed_inputs_from` of the builder's store; its pool sets it."""
    downloads_results: bool = False
    """`ReverseStoreSpec.downloads_results`: its pool keeps large results in a bucket."""
    claim: PodClaim | None = None
    """A build pod's attempt, which takes the builder's store; the scheduler never sees it."""


async def send_lease(conn: asyncssh.SSHClientConnection, store_id: str, lease: Lease) -> bool:
    """Tell the builder its lease. An older builder refuses the command; it then keeps its own guard's limit."""
    try:
        with anyio.fail_after(LEASE_TIMEOUT):
            result = await conn.run(LEASE_COMMAND, input=lease.model_dump_json().encode())
    except (TimeoutError, OSError, asyncssh.Error) as exc:
        log.warning("reverse_lease_failed", store_id=store_id, error=str(exc) or type(exc).__name__)
        return False
    if result.exit_status != 0:
        stderr = result.stderr.decode(errors="replace") if isinstance(result.stderr, bytes) else result.stderr
        log.warning("reverse_lease_refused", store_id=store_id, exit_status=result.exit_status, stderr=stderr)
        return False
    log.info("reverse_lease_sent", store_id=store_id, idle_seconds=lease.idle_seconds)
    return True


async def read_registration(conn: asyncssh.SSHClientConnection) -> bytes:
    """What the builder answers to :data:`_REGISTRATION_COMMAND`; :exc:`ValueError` past :data:`_REGISTRATION_BYTES`.

    Not ``conn.run``, which keeps all that the peer sends: this peer is not admitted yet, and with a *joiner* it
    logged in with a key that nobody knows. Its stderr goes nowhere.
    """
    async with conn.create_process(_REGISTRATION_COMMAND, stderr=asyncssh.DEVNULL, encoding=None) as process:
        answer = b""
        while part := await process.stdout.read(_REGISTRATION_BYTES + 1 - len(answer)):
            answer += part
            if len(answer) > _REGISTRATION_BYTES:
                raise ValueError(f"the registration is longer than {_REGISTRATION_BYTES} bytes")
    return answer


class Joiner(Protocol):
    """What admits a builder by the join token a provisioner gave it. nixidae/nixidae#1198."""

    async def join(self, token: str) -> Admitted | None:
        """The instance *token* belongs to, once; None for an unknown, used or ended token."""
        ...

    async def left(self, store_id: StoreId) -> None:
        """The builder *store_id* names disconnected."""
        ...


async def admit(
    reg: dict[str, object],
    presented: asyncssh.SSHKey | None,
    pins: list[asyncssh.SSHKey] | None,
    joiner: Joiner | None,
    fallback_id: str,
    *,
    local: bool,
) -> Admitted | None:
    """What a registering builder is admitted as, or None to refuse it.

    A builder that sends a join token is admitted by the token alone, under
    the id of its instance: a token holder cannot take another store's id.
    A wrong token is refused even from a pinned key. Without a token, the
    key must be among *pins*; ``None`` pins nothing and admits any key, from a
    *local* peer only (loopback or a Unix socket, which is where a tunnel
    that authenticates elsewhere arrives).
    """
    token = reg.get("join_token")
    if token is not None:
        if joiner is None or not isinstance(token, str):
            log.warning("reverse_join_refused", reason="this acceptor provisions no builders")
            return None
        admitted = await joiner.join(token)
        if admitted is None:
            log.warning("reverse_join_refused", reason="unknown, used or ended join token")
        return admitted
    if pins is not None and (presented is None or presented not in pins):
        log.warning("reverse_builder_key_not_pinned", store_id=reg.get("store_id"))
        return None
    if pins is None and not local:
        log.warning("reverse_builder_unpinned_remote", store_id=reg.get("store_id"))
        return None
    return Admitted(StoreId(str(reg.get("store_id") or fallback_id)))


def reverse_spec(
    reg: dict[str, object],
    store_id: str,
    mandatory_features: frozenset[str] = frozenset(),
    pool: str | None = None,
    fetch_fixed_inputs_from: int | None = None,
    *,
    downloads_results: bool = False,
) -> ReverseStoreSpec:
    """The store a builder's registration describes."""
    systems = set(cast("list[str]", reg.get("systems") or []))
    system_features = set(cast("list[str]", reg.get("system_features") or []))
    feature_matrix: dict[str, set[str]] | None = None
    if systems:
        feature_matrix = {s: set(system_features) for s in systems}
    slots = build_slots(reg.get("max_jobs"), store_id)
    cores = reg.get("cores")
    return ReverseStoreSpec(
        build_cores=cores if isinstance(cores, int) and not isinstance(cores, bool) and cores >= 1 else None,
        store_id=StoreId(store_id),
        systems=systems or None,
        system_features=system_features,
        feature_matrix=feature_matrix,
        probe=False,
        reconnect=False,
        nix_bin=str(reg.get("nix_bin", "nix")),
        max_connections=slots + REVERSE_TRANSFER_CONNECTIONS,
        transfer_connections=REVERSE_TRANSFER_CONNECTIONS,
        mandatory_features=set(mandatory_features),
        fetch_fixed_inputs_from=fetch_fixed_inputs_from,
        downloads_results=downloads_results,
        works_after_builds=reg.get("housekeeping") is True,
        pool=pool,
        node=builder_node(reg.get("node"), store_id),
    )


async def let_go(scheduler: Scheduler, store: ReverseStore, node_drain_seconds: float) -> None:
    """Return once no build runs on the builder of *store*, which leaves and gets no new one.

    The builder bounds the wait: its connection ends with its own grace period. When its node goes too, the builds have
    *node_drain_seconds*, and then go back to the queue.
    """

    async def limit() -> None:
        await store.node_gone_for(node_drain_seconds)
        await scheduler.take_back(
            store.store_id,
            f"{store.store_id} leaves with its node, which waited {node_drain_seconds:g} s for the build",
        )

    async with anyio.create_task_group() as leaving:
        leaving.start_soon(limit)
        await scheduler.drain_store(store.store_id, drain_timeout=math.inf)
        leaving.cancel_scope.cancel()


def _local_peer(conn: asyncssh.SSHClientConnection) -> bool:
    """Whether the builder reached the acceptor from this machine: loopback, or a Unix socket."""
    peer = conn.get_extra_info("peername")
    if not isinstance(peer, tuple) or not peer:
        # No TCP peer tuple: local only for a Unix-domain socket, the local
        # tunnel front. A TCP peer whose address is unavailable is refused, not
        # admitted (nixidae/security#72): fail closed, not open.
        sock = conn.get_extra_info("socket")
        return getattr(sock, "family", None) == socket.AF_UNIX
    try:
        address = ipaddress.ip_address(str(peer[0]).split("%", 1)[0])
    except ValueError:
        return False
    if isinstance(address, ipaddress.IPv6Address) and address.ipv4_mapped is not None:
        address = address.ipv4_mapped
    return address.is_loopback


def _known_hosts_matcher(
    pins: list[asyncssh.SSHKey],
) -> Callable[[str, str, int | None], tuple[list[asyncssh.SSHKey], list[object], list[object]]]:
    """A ``known_hosts`` matcher that trusts exactly *pins*, no filenames.

    asyncssh matches the builder's presented host key against the
    returned trusted keys during the handshake, before :func:`handle_builder`
    ever runs. An empty pin set must never reach here: asyncssh reads
    an empty list as "use ~/.ssh/known_hosts", not "trust nothing".
    """

    def _match(host: str, addr: str, port: int | None) -> tuple[list[asyncssh.SSHKey], list[object], list[object]]:
        return (pins, [], [])

    return _match


class _Dialler(asyncssh.SSHClient):
    """A builder's connection, counted from its first byte until :func:`admit` takes it or it closes."""

    def __init__(self, startups: Startups) -> None:
        self._startups = startups
        self.slot = StartupSlot(startups)

    def connection_made(self, conn: asyncssh.SSHClientConnection) -> None:
        address = peer_address(conn.get_extra_info("peername"))
        if not self.slot.take(address, conn.abort):
            log.warning("reverse_startups_full", limit=self._startups.limit, peer=address)
            conn.close()

    def connection_lost(self, exc: Exception | None) -> None:
        self.slot.release()


def _release_slot(conn: asyncssh.SSHClientConnection) -> None:
    owner = conn.get_owner()
    if isinstance(owner, _Dialler):
        owner.slot.release()


def client_key(settings: ReverseAcceptorSettings) -> asyncssh.SSHKey:
    """The key the acceptor presents to each builder: read, generated and written, or ephemeral."""
    if settings.host_key_path and settings.host_key_path.exists():
        log.info("reverse_client_key_loaded", host_key_path=settings.host_key_path)
        return asyncssh.read_private_key(str(settings.host_key_path))
    key = asyncssh.generate_private_key("ssh-rsa", key_size=4096)
    if settings.host_key_path:
        write_private_key(settings.host_key_path, key)
        log.info("reverse_client_key_generated", host_key_path=settings.host_key_path)
    else:
        log.info("reverse_client_key_ephemeral_generated")
    return key


async def start_reverse_acceptor(
    server: Server,
    settings: ReverseAcceptorSettings,
    spawn: Callable[[Callable[[], Awaitable[None]]], object],
    joiner: Joiner | None = None,
    host_key: asyncssh.SSHKey | None = None,
    sock: socket.socket | None = None,
) -> asyncssh.SSHAcceptor | None:
    """Start the reverse store SSH listener on the controller.

    Builders connect to this listener and register themselves as build stores.
    The controller gets an ``SSHClientConnection`` per builder and can spawn
    ``nix-daemon --stdio`` processes on it via standard SSH exec channels.
    Each builder's lifecycle runs in *spawn*, the server's background.

    Returns the SSH acceptor, or ``None`` if the reverse server is not enabled.

    With a *joiner*, a builder the provisioner launched has a host key
    nobody pinned, so the handshake accepts every key and :func:`admit` checks
    the pins or the join token before the builder gets a build.
    """
    if not settings.enabled:
        return None

    if host_key is None:
        host_key = client_key(settings)

    # Pinned builder host keys; `None` for an explicit no-pins setup.
    # A missing file raises here, failing the acceptor at startup rather
    # than opening it: an unreadable pin must never read as no pins.
    keys = settings.authorized_builder_keys
    pins = None if keys is None else load_pinned_keys(keys)
    if pins:
        log.info("reverse_builder_keys_pinned", keys=len(pins))
    elif pins is not None:
        log.info("reverse_builder_join_tokens_only")
    else:
        log.warning(
            "reverse_acceptor_unpinned",
            detail="any builder key registers; loopback and authenticated tunnels only",
        )

    async def handle_builder(conn: asyncssh.SSHClientConnection) -> None:
        """Manage a registered builder's lifecycle.

        Called once per builder connection. Runs the registration command,
        creates a ReverseStore, registers it with the scheduler, and waits
        for the builder to disconnect.
        """
        store_id_val: str = "unknown"

        async def _lifecycle() -> None:
            nonlocal store_id_val

            try:
                # A dialler that logs in and never answers holds its place in `startups` until this bound.
                with anyio.fail_after(settings.login_timeout):
                    answer = await read_registration(conn)
                if not answer:
                    log.warning("reverse_registration_empty_response")
                    conn.abort()
                    return
                reg = json.loads(answer)
            except (ValueError, OSError, asyncssh.Error, TimeoutError) as exc:
                log.warning("reverse_registration_read_failed", error=str(exc) or type(exc).__name__)
                conn.abort()
                return

            admitted = await admit(
                reg, conn.get_server_host_key(), pins, joiner, f"builder-{id(conn):x}", local=_local_peer(conn)
            )
            if admitted is None:
                conn.abort()
                return
            _release_slot(conn)
            store_id_val = admitted.store_id
            if admitted.claim is not None:
                await _hand_over(admitted, reg)
                return
            try:
                if admitted.lease is not None:
                    await send_lease(conn, admitted.store_id, admitted.lease)
                await _serve(admitted, reg)
            finally:
                if joiner is not None and "join_token" in reg:
                    with anyio.CancelScope(shield=True):
                        await joiner.left(admitted.store_id)

        async def _hand_over(admitted: Admitted, reg: dict[str, object]) -> None:
            """A build pod's store goes to the attempt that waits for it, until that attempt closes it: the
            scheduler already placed the build, so no :meth:`~Server.add_store`, no probe and no lease."""
            if admitted.claim is None:
                return
            store = ReverseStore(reverse_spec(reg, admitted.store_id, frozenset(), None), conn)
            log.info("reverse_build_pod_registered", store_id=admitted.store_id)
            admitted.claim.deliver(store)
            try:
                await conn.wait_closed()
            except asyncssh.Error:
                log.debug("reverse_builder_connection_lost", store_id=admitted.store_id)

        async def _serve(admitted: Admitted, reg: dict[str, object]) -> None:
            store_id = admitted.store_id
            if not reg.get("systems"):
                # A store with no system would take every build: a builder's pynixd names none when its sandbox
                # proved none (nixidae/nixidae#1541).
                log.warning("reverse_builder_refused", store_id=store_id, reason="the builder names no system")
                conn.abort()
                return
            enforced = server.ctx.local_store.enforce_sandbox
            if admitted.pool is not None and enforced and reg.get("enforce_sandbox") is not True:
                # Closing the connection ends the machine: `Provisioner.left`, which also backs off its pool.
                log.warning(
                    "reverse_builder_refused",
                    store_id=store_id,
                    pool=admitted.pool,
                    reason="this pynixd's store has enforce_sandbox, and the builder does not say that its own has",
                )
                conn.abort()
                return
            unsandboxed = SystemFeature.UNSANDBOXED in admitted.mandatory_features
            if unsandboxed != (reg.get("only_no_chroot") is True):
                log.warning(
                    "reverse_builder_refused",
                    store_id=store_id,
                    pool=admitted.pool,
                    reason="its pool has allow_no_chroot, and the builder does not say that it builds nothing else"
                    if unsandboxed
                    else "the builder builds outside the sandbox (only_no_chroot), and no pool with allow_no_chroot"
                    " launched it",
                )
                conn.abort()
                return
            spec = reverse_spec(
                reg,
                store_id,
                admitted.mandatory_features,
                admitted.pool,
                admitted.fetch_fixed_inputs_from,
                downloads_results=admitted.downloads_results,
            )
            systems = spec.systems or set()
            if spec.node is not None and server.node_cache is not None:
                # Before the first list, a cordoned or a reserved node looks like any other.
                with anyio.move_on_after(NODE_LIST_SECONDS):
                    await server.node_cache.synced.wait()
            store = ReverseStore(spec, conn, server.node_cache)

            log.info(
                "reverse_builder_registration",
                store_id=store_id,
                node=spec.node.name if spec.node is not None else None,
                systems=sorted(systems),
                nix_version=reg.get("nix_version", ""),
                build_slots=store.build_pool.max_connections,
            )

            async def _proves(_: Store) -> bool:
                reason = await store.prove_serves(sorted(systems)[0], settings.registration_probe_timeout)
                if reason is not None:
                    log.warning("reverse_builder_probe_failed", store_id=store_id, reason=reason)
                    return False
                return True

            # A pool's builder is not dynamic: `demand.launchable` speaks for its pool, and the union of its
            # features would hold a build that needs only a feature the pool's mandatory ones guard.
            if not await server.add_store(store, dynamic=admitted.pool is None, admit=_proves):
                conn.abort()
                return

            log.info("reverse_store_added", store_id=store_id)
            kept = admitted.pool is None and settings.remember_platforms > 0
            if kept:
                await builder_platforms.remember(
                    server.ctx.instance_state, store_id, store.feature_matrix, store.node_name
                )

            async with anyio.create_task_group() as serving:
                serving.start_soon(_leave, store)
                if admitted.pool is not None and (spans := server.ctx.builder_spans) is not None:
                    serving.start_soon(spans.follow, store, admitted.pool)
                if kept:
                    serving.start_soon(builder_platforms.keep_seen, server.ctx.instance_state, store_id)
                try:
                    await conn.wait_closed()
                except asyncssh.Error:
                    log.debug("reverse_builder_connection_lost", store_id=store_id)
                serving.cancel_scope.cancel()

            log.info("reverse_builder_disconnected", store_id=store_id)

            try:
                # The provisioner removing the store is what closes this connection on an idle end.
                await server.remove_store(store_id, missing_ok=True)
            except Exception:
                log.warning(
                    "reverse_remove_store_failed",
                    store_id=store_id,
                    exc_info=True,
                )

        async def _leave(store: ReverseStore) -> None:
            """Once the builder says that it leaves, give it no new build, and let it go when the last one is done."""
            leaving = anyio.Event()

            def listen(health: SystemHealth) -> None:
                if health.leaving:
                    leaving.set()

            store.sample_listeners.add(listen)
            await leaving.wait()
            log.info("reverse_builder_leaves", store_id=store.store_id)
            if server.scheduler is not None:
                await let_go(server.scheduler, store, settings.node_drain_seconds)
            conn.close()

        async def _guarded() -> None:
            # One builder's bug must not stop the daemon that serves the rest.
            try:
                await _lifecycle()
            except Exception:
                log.exception("reverse_builder_lifecycle_failed", store_id=store_id_val)
                conn.abort()

        spawn(_guarded)

    # One count per listening socket: an IPv4 and an IPv6 socket admit up to twice the limit.
    startups = Startups(settings.max_startups)
    acceptor = await asyncssh.listen_reverse(
        host="" if sock else settings.host,
        port=() if sock else settings.port,
        sock=sock,
        acceptor=handle_builder,  # type: ignore[arg-type]  # a reverse listener's connections are clients
        client_factory=lambda: _Dialler(startups),
        login_timeout=settings.login_timeout,
        # Not the service user's `~/.ssh/config`: a `Host` pattern there matched against no host name, and the
        # acceptor failed to start (`fnmatch` on None).
        config=None,
        client_keys=[host_key],
        known_hosts=_known_hosts_matcher(pins) if pins and joiner is None else None,
        encoding=None,
        encryption_algs=SSH_ENCRYPTION_ALGS,
        keepalive_interval=SSH_KEEPALIVE_INTERVAL,
        keepalive_count_max=SSH_KEEPALIVE_COUNT_MAX,
    )
    bound_port = acceptor.get_port()
    log.info("reverse_server_listening", host=settings.host, port=bound_port)
    return acceptor
