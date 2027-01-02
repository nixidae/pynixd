"""
asyncssh SSH server that speaks the nix-daemon protocol.

Accepts SSH connections, authenticates, and spawns a DaemonProxy
for each ``nix-daemon --stdio`` exec request. Also provides an SFTP
subsystem restricted to PSI/cgroup monitoring files.
"""

from __future__ import annotations

import socket
from dataclasses import dataclass, replace
from typing import TYPE_CHECKING, Final

import anyio
import anyio.to_thread
import asyncssh
import structlog

from . import wire
from .build_grant import BuildGrant, Grants
from .command_options import parse_command
from .config import ScheduleMode
from .constants import SSH_ENCRYPTION_ALGS, SSH_KEEPALIVE_COUNT_MAX, SSH_KEEPALIVE_INTERVAL
from .hangup import ssh_hangup
from .proxy import DaemonProxy
from .serde.auth import Role
from .sftp_server import PSIMonitorSFTPServer
from .ssh_auth import listed_key, names_key, write_private_key
from .ssh_key_sources import NAMED_IN_LOG, KeySources
from .ssh_startups import Startups, StartupSlot, peer_address
from .trust import warning_text
from .wire import SSHNixReader, SSHNixWriter

if TYPE_CHECKING:
    from pathlib import Path

    from .context import PynixdContext

log = structlog.get_logger(__name__)


_ROLE_INFO = "pynixd_role"
"""The connection's extra-info key that carries the role its key earned."""
_GRANT_INFO = "pynixd_grant"
"""The connection's extra-info key that carries a build pod's :class:`BuildGrant`, or ``None``."""
_KEY_INFO = "pynixd_key"
"""The connection's extra-info key that carries the fingerprint of the key that logged in."""
_COMMAND_INFO = "pynixd_command"
"""The connection's extra-info key that carries the forced command of its key, or ``None``."""

MAX_KEYS_REFUSED: Final = 20
"""How many keys one connection may offer in vain: OpenSSH's ``MaxAuthTries``, whose default of 6 refuses a client with
a full agent. Each try reads the key files. nixidae/security#98."""


@dataclass(frozen=True, slots=True)
class Login:
    """What a key that logs in gets."""

    role: Role
    command: str | None = None
    """The forced command of the key's line. The client's own does not run, as with ``sshd``."""
    labels: tuple[str, ...] | None = None
    """What the sources call the key that they admitted; ``None`` for a key of a file, or of a build pod."""


class SSHKeyring:
    """The keys the SSH listener admits, and the role each one earns.

    A key in an *admin_keys* file is :attr:`Role.ADMIN`, the way a user in Nix's
    ``trusted-users`` is; a key in a *user_keys* file is :attr:`Role.USER`; any
    other key is refused. The username decides nothing, because a client
    names any user it likes (#94) -- except through the deprecated
    *admin_users*, which can only raise a key that is already listed.

    The options of a key's line apply as ``sshd`` applies them (:func:`listed_key`), and a line with one
    that pynixd cannot apply admits nobody. The SFTP subsystem reads monitoring files only, so a forced
    command leaves it. nixidae/security#94.

    A key that no file names may come from a plugin's *sources*, as :attr:`Role.USER` whatever the username. A file goes
    first, also where its line refuses the key: the configuration's limit stays (``docs/design/ssh-key-sources.md``).

    The files are read at each authentication, so an edit applies to the
    next connection with no watcher and no restart. They are a few lines
    each, and a client authenticates once per connection.
    """

    def __init__(
        self,
        user_keys: list[Path],
        admin_keys: list[Path],
        admin_users: set[str] | None = None,
        grants: Grants | None = None,
        sources: KeySources | None = None,
    ) -> None:
        self._files = [(Role.ADMIN, path) for path in admin_keys] + [(Role.USER, path) for path in user_keys]
        self._admin_users = admin_users or set()
        self._grants = grants or Grants()
        self.sources = KeySources() if sources is None else sources

    def grant_of(self, key: asyncssh.SSHKey) -> BuildGrant | None:
        return self._grants.of(key.export_public_key().decode())

    async def login_of(self, key: asyncssh.SSHKey, peer: str, username: str) -> Login | None:
        """Nothing waits after the look into the sources, so that the caller can note the connection in the same step."""
        if self.grant_of(key) is not None:
            return Login(Role.USER)
        login, named = await anyio.to_thread.run_sync(self._listed, key, peer)
        if not named:
            labels = self.sources.labels_of(key.public_data)
            return None if labels is None else Login(Role.USER, labels=labels)
        if login is not None and login.role == Role.USER and username in self._admin_users:
            log.warning("ssh_admin_users_deprecated", username=username, fix="list the key in ssh_admin_keys")
            return replace(login, role=Role.ADMIN)
        return login

    def _listed(self, key: asyncssh.SSHKey, peer: str) -> tuple[Login | None, bool]:
        """What the files give *key*, and whether one names it, also in a line that refuses it.

        Blocking: it reads the files, and asyncssh compiles type hints as it matches a key.
        """
        named = False
        for role, path in self._files:
            try:
                text = path.read_text()
            except FileNotFoundError:
                continue
            if (listed := listed_key(text, key, peer, path)) is not None:
                return Login(role, listed.command), True
            named = named or names_key(text, key)
        return None, named


class _NixSSHServer(asyncssh.SSHServer):
    """Admit the keys of the keyring, and nobody else.

    asyncssh's own :obj:`authorized_client_keys` stays unset: a key it lists
    gets in without asking this class, and so without a role.
    """

    def __init__(self, keyring: SSHKeyring, startups: Startups) -> None:
        self._keyring = keyring
        self._conn: asyncssh.SSHServerConnection | None = None
        self._startups = startups
        self._slot = StartupSlot(startups)
        self._refused = 0

    def connection_made(self, conn: asyncssh.SSHServerConnection) -> None:
        self._conn = conn
        address = peer_address(conn.get_extra_info("peername"))
        # `abort` and not `close`: a peer that reads nothing would hold a closing socket.
        if not self._slot.take(address, conn.abort):
            log.warning("ssh_startups_full", limit=self._startups.limit, peer=address)
            conn.close()

    def auth_completed(self) -> None:
        self._slot.release()

    def connection_lost(self, exc: Exception | None) -> None:
        self._slot.release()
        if self._conn is not None:
            self._keyring.sources.forget(self._conn)
            self._conn = None

    def password_auth_supported(self) -> bool:
        return False

    def public_key_auth_supported(self) -> bool:
        return True

    async def validate_public_key(self, username: str, key: asyncssh.SSHKey) -> bool:
        conn = self._conn
        if conn is None:
            return False
        peer = peer_address(conn.get_extra_info("peername"))
        login = await self._keyring.login_of(key, peer, username)
        # No wait from here to the end: a source that removes the key before it is asked first, or ends this connection.
        # A client may ask for one key and log in with another, so each answer writes the note again.
        sources = self._keyring.sources
        if login is None or login.labels is None or self._conn is None:
            sources.forget(conn)
        else:
            sources.note(conn, key.public_data)
        labels = None if login is None else login.labels
        log.info(
            "ssh_key_auth",
            username=username,
            key_fingerprint=key.get_fingerprint(),
            role=None if login is None else login.role.name,
            **({} if labels is None else {"labels": labels[:NAMED_IN_LOG], "label_count": len(labels)}),
        )
        if login is None:
            self._refused += 1
            if self._refused >= MAX_KEYS_REFUSED:
                log.warning("ssh_too_many_keys", username=username, peer=peer, refused=self._refused)
                conn.disconnect(asyncssh.DISC_NO_MORE_AUTH_METHODS_AVAILABLE, "Too many authentication failures")
            return False
        conn.set_extra_info(
            **{
                _ROLE_INFO: login.role,
                _COMMAND_INFO: login.command,
                _GRANT_INFO: self._keyring.grant_of(key),
                _KEY_INFO: key.get_fingerprint(),
            }
        )
        return True


def load_host_key(host_key_path: Path | None) -> asyncssh.SSHKey:
    """The key at *host_key_path*, or a new one written there, or an ephemeral one without a path."""
    if host_key_path and host_key_path.exists():
        log.info("host_key_loaded_from_file", host_key_path=host_key_path)
        return asyncssh.read_private_key(str(host_key_path))
    host_key = asyncssh.generate_private_key("ssh-rsa", key_size=4096)
    if host_key_path:
        write_private_key(host_key_path, host_key)
        log.info("host_key_generated", host_key_path=host_key_path)
    else:
        log.info("host_key_ephemeral_generated")
    return host_key


async def start_ssh_server(
    ctx: PynixdContext,
    host: str = "127.0.0.1",
    port: int = 0,
    host_key_path: Path | None = None,
    schedule_mode: ScheduleMode | None = None,
    user_keys: list[Path] | None = None,
    admin_keys: list[Path] | None = None,
    admin_users: set[str] | None = None,
    *,
    sock: socket.socket | None = None,
    host_key: asyncssh.SSHKey | None = None,
    max_startups: int = 100,
    login_timeout: float = 120.0,
) -> asyncssh.SSHAcceptor:
    """Start the SSH server.

    Args:
        ctx: Shared application context
        host: Listen address
        port: Listen port (0 for random available port)
        host_key_path: Path to SSH host key
        schedule_mode: Scheduling mode for this listener
        user_keys: ``authorized_keys`` files whose keys get :attr:`Role.USER`
        admin_keys: ``authorized_keys`` files whose keys get :attr:`Role.ADMIN`
        admin_users: Deprecated. Usernames that raise a *user_keys* key to
            :attr:`Role.ADMIN`.
        max_startups: Connections that may wait unauthenticated at once. One more is closed, or takes the place
            of one from an address that holds more (:mod:`pynixd.ssh_startups`).
        login_timeout: Seconds a connection has to authenticate.

        sock: A listening socket to serve instead of binding *host* and *port*
        host_key: The host key, instead of reading or making one from *host_key_path*

    Returns:
        The asyncssh acceptor instance.
    """
    keyring = SSHKeyring(user_keys or [], admin_keys or [], admin_users, ctx.grants, ctx.key_sources)
    # One count per listening socket: an IPv4 and an IPv6 socket admit up to twice the limit.
    startups = Startups(max_startups)
    if admin_users:
        log.warning("ssh_admin_users_deprecated", admin_users=sorted(admin_users), fix="use ssh_admin_keys")
    if not user_keys and not admin_keys and not ctx.key_sources:
        log.warning("ssh_no_client_keys", reason="the SSH listener admits nobody")

    if host_key is None:
        host_key = load_host_key(host_key_path)

    async def handle_client(process: asyncssh.SSHServerProcess[bytes]) -> None:
        forced: str | None = process.get_extra_info(_COMMAND_INFO)
        cmd: str | None = process.command if forced is None else forced
        log.info("client_exec", cmd=cmd, forced=forced is not None)
        if not cmd or ("nix-daemon" not in cmd and "nix daemon" not in cmd):
            process.stderr.write(b"pynixd: unsupported command\n")
            process.exit(1)
            return

        process.channel.set_write_buffer_limits(
            high=wire._SSH_WINDOW_SIZE,
            low=wire._SSH_WINDOW_SIZE // 4,
        )
        exit_code = 0
        username = str(process.get_extra_info("username", "unknown"))
        role: Role | None = process.get_extra_info(_ROLE_INFO)
        if role is None:
            # Only `validate_public_key` sets a role. A session that got in another way gets nothing.
            log.warning("ssh_session_without_role", username=username)
            process.stderr.write(b"pynixd: no role for this session\n")
            process.exit(1)
            return
        settings = parse_command(cmd, role)
        for warning in settings.warnings:
            # Before the handshake, so not a log message: ssh prints the channel's stderr to the client.
            process.stderr.write(warning_text(warning).encode())
        try:
            proxy = DaemonProxy(
                SSHNixReader(process.stdin, identifier="client"),
                SSHNixWriter(process.stdout, identifier="client"),
                ctx=ctx,
                role=settings.role,
                username=username,
                schedule_mode=schedule_mode or ScheduleMode.auto,
                transport="ssh",
                hangup=ssh_hangup(process),
                grant=process.get_extra_info(_GRANT_INFO),
                ssh_key=process.get_extra_info(_KEY_INFO),
            )
            proxy.client.pynixd_options = settings.options
            await proxy.run()
        except Exception:
            log.exception("proxy_session_failed")
            exit_code = 1
        finally:
            process.exit(exit_code)

    # Start the SSH server
    server = await asyncssh.listen(
        "" if sock else host,
        () if sock else port,
        sock=sock,
        server_host_keys=[host_key],
        server_factory=lambda: _NixSSHServer(keyring, startups),
        login_timeout=login_timeout,
        # `Startups` holds the first limit. asyncssh's own refuses at random from the tenth waiting login on.
        max_startups=None,
        max_auth_tries=MAX_KEYS_REFUSED,
        # asyncssh's own limit is 10, and each session that a client holds is one connection of its pool.
        max_sessions=None,
        # asyncssh turns GSS (Kerberos) login on when `gssapi` imports; such a login skips the keyring.
        gss_host=None,
        process_factory=handle_client,
        sftp_factory=PSIMonitorSFTPServer,
        encoding=None,
        encryption_algs=SSH_ENCRYPTION_ALGS,
        keepalive_interval=SSH_KEEPALIVE_INTERVAL,
        keepalive_count_max=SSH_KEEPALIVE_COUNT_MAX,
    )
    bound_port = server.get_port()
    log.info("ssh_server_listening", host=host, port=bound_port)
    return server
