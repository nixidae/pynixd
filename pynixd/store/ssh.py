"""
SSH Store implementations for pynixd.
"""

from __future__ import annotations

import contextlib
import functools
import getpass
import math
import os
import shlex
import time
from collections import Counter
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any, Final

import anyio
import anyio.to_thread
import asyncssh
import structlog
from asyncssh.config import SSHClientConfig, SSHConfig

from .. import wire
from ..agent import AgentMonitor, AgentUnavailableError, agent_for
from ..config import (
    PynixdSettings,
    SSHSocketStoreSpec,
    SSHStoreSpecBase,
    SSHSubprocessStoreSpec,
)
from ..connection import Connection
from ..constants import (
    ACCEPT_ANY_HOST_KEY,
    OPENSSH_GLOBAL_KNOWN_HOSTS,
    OPENSSH_USER_KNOWN_HOSTS,
    SSH_ENCRYPTION_ALGS,
    SSH_KEEPALIVE_COUNT_MAX,
    SSH_KEEPALIVE_INTERVAL,
)
from ..exceptions import StoreUnreachable
from ..monitor import DummyResourceMonitor, GenericResourcePoller, ResourceMonitor
from ..psi import DiskSpace
from ..ssh_known_hosts import FirstUseClient, KnownHosts, read_known_hosts, record_file, settle
from ..wire import SSHNixReader, SSHNixWriter
from .daemon import SSHD_DEFAULT_MAX_SESSIONS, DaemonStore

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Awaitable, Callable, Sequence

    from asyncssh.known_hosts import KnownHostsArg

    from nix_daemon_protocol.ids import StoreId

    from ..agent import AgentStream

log = structlog.get_logger(__name__)

_UNREADABLE: Final = (asyncssh.KeyImportError, asyncssh.KeyEncryptionError, asyncssh.ConfigParseError)
"""What :mod:`asyncssh` raises for a key or a config file it cannot read, each a :exc:`ValueError`."""
_CONNECTION_CLOSED: Final = "SSH connection closed"
"""The reason :mod:`asyncssh` itself gives a channel whose connection ended while it opened."""
AGENT_DIR = ".cache/pynixd"
"""Where ``pynixd-agent`` goes on a builder, relative to the login's home."""
_USER_CONFIG = "~/.ssh/config"
"""What :mod:`asyncssh` reads for a store without config files of its own."""


@dataclass(frozen=True, slots=True)
class OpenSSHConfig:
    """What OpenSSH's config files set for one host, as files that exist."""

    files: tuple[str, ...]
    """The config files to hand :mod:`asyncssh`, which applies ``HostName``, ``User`` and ``Port``."""
    known_hosts: tuple[str, ...]
    identity_files: tuple[str, ...] | None
    """``None`` when no file sets ``IdentityFile``: :mod:`asyncssh` then tries ``~/.ssh/id_*``, as OpenSSH does."""
    host_key_algorithms: bool = False
    """Whether a file sets ``HostKeyAlgorithms``, which :mod:`asyncssh` applies."""
    strict: bool = False
    """``StrictHostKeyChecking yes``: a host no known-hosts entry names is refused, not trusted on first use."""
    connect_timeout: float | None = None
    """The seconds of ``ConnectTimeout`` when a file sets it, which :mod:`asyncssh` applies."""


class _ClientConfig(SSHClientConfig):
    """asyncssh's reader, which skips an option it does not know, with the host key check beside its own."""

    _handlers = {  # noqa: RUF012 -- asyncssh's own class variable
        **SSHClientConfig._handlers,
        "stricthostkeychecking": ("StrictHostKeyChecking", SSHConfig._set_string),
    }


def _present(paths: Sequence[str]) -> tuple[str, ...]:
    """*paths* that exist, ``~`` expanded: OpenSSH skips a missing file, and :mod:`asyncssh` raises on one."""
    expanded = (Path(path).expanduser() for path in paths)
    return tuple(str(path) for path in expanded if path.is_file())


def read_openssh_config(files: Sequence[str], host: str, port: int | None, username: str | None) -> OpenSSHConfig:
    """The settings *files* give *host*, as ``ssh`` reads them; a missing file is skipped. Blocking: run it in a thread."""
    present = _present(files)
    config = _ClientConfig.load(
        None,
        [Path(path) for path in present],
        False,
        False,
        False,
        getpass.getuser(),
        () if username is None else username,
        host,
        () if port is None else port,
    )

    def named(option: str, default: Sequence[str]) -> list[str]:
        value = config.get(option)
        if value is None:
            return list(default)
        if not isinstance(value, list):
            raise TypeError(f"{option} is {value!r}, not a list of files")
        # `UserKnownHostsFile none` gives `[]`: that setting names no file.
        return [str(item) for item in value]

    identity = config.get("IdentityFile")
    return OpenSSHConfig(
        files=present,
        known_hosts=_present(
            [
                *named("UserKnownHostsFile", OPENSSH_USER_KNOWN_HOSTS),
                *named("GlobalKnownHostsFile", OPENSSH_GLOBAL_KNOWN_HOSTS),
            ]
        ),
        identity_files=None if identity is None else _present(named("IdentityFile", ())),
        host_key_algorithms=config.get("HostKeyAlgorithms") is not None,
        # Any other value keeps first use, which never takes a changed key: stricter than `no`.
        strict=str(config.get("StrictHostKeyChecking")).lower() in ("yes", "true"),
        connect_timeout=float(timeout) if isinstance(timeout := config.get("ConnectTimeout"), int | float) else None,
    )


@contextlib.asynccontextmanager
async def _options_file(lines: Sequence[str]) -> AsyncIterator[tuple[str, ...]]:
    """*lines* as a config file for one connect: :mod:`asyncssh` reads its settings from files alone."""
    if not lines:
        yield ()
        return
    # Made with mode 0600. For one connect and not for the store's life: something else may clean the directory.
    async with anyio.NamedTemporaryFile("w", prefix="pynixd-ssh-") as file:
        await file.write("".join(f"{line}\n" for line in lines))
        await file.flush()
        yield (str(file.name),)


class RemoteStderr:
    """The last words a remote command wrote to its stderr, which ``ssh`` would print for Nix.

    :mod:`asyncssh` counts stderr against the window of the whole channel, so stderr that nobody reads stops
    stdout too, after 2 MiB. nixidae/nixidae#2299.
    """

    KEPT: Final = 4096

    def __init__(self) -> None:
        self._tail = b""
        self._following = False
        self._ended = anyio.Event()

    @property
    def text(self) -> str:
        return self._tail.decode(errors="replace").strip()

    async def follow(self, reader: asyncssh.SSHReader[bytes], conn_id: str) -> None:
        """Read *reader* to its end, and log what it said."""
        self._following = True
        try:
            while part := await reader.read(65536):
                self._tail = (self._tail + part)[-self.KEPT :]
        except (asyncssh.Error, OSError):
            log.debug("ssh_remote_stderr_lost", conn_id=conn_id)
        finally:
            self._ended.set()
            if self.text:
                log.info("ssh_remote_stderr", conn_id=conn_id, text=self.text)

    async def settled(self) -> None:
        """Return at the end of the stream, or after a second: it can come later than the end of stdout."""
        with anyio.move_on_after(1):
            await self._ended.wait()


class SSHStore(DaemonStore):
    """Shared SSH connection management with exponential backoff reconnection.

    Subclasses set host, port, username on __init__.
    """

    host: str
    port: int | None
    username: str | None
    client_keys: list[str | Path | asyncssh.SSHKey] | None
    conn: asyncssh.SSHClientConnection | None
    backoff: float
    max_backoff: float
    last_failure: float
    store_id: StoreId

    INITIAL_BACKOFF: float = 1.0
    MAX_BACKOFF: float = 60.0

    def init_ssh_state(
        self,
        *,
        monitor_enabled: bool = True,
        client_keys: list[str | Path | asyncssh.SSHKey] | None = None,
        settings: PynixdSettings | None = None,
        persistent_connection: bool = True,
        known_hosts: str | list[str] = ACCEPT_ANY_HOST_KEY,
        host_public_key: str | None = None,
        compress: bool = False,
        connect_timeout: float | None = None,
        default_connect_timeout: float | None = None,
        ssh_options: list[str] | None = None,
        ssh_config: list[str] | None = None,
    ) -> None:
        """Initialise SSH connection state, backoff, and resource monitor settings."""
        self.persistent_connection = persistent_connection
        self.ssh_config = ssh_config or []
        self.known_hosts = known_hosts
        self.known_hosts_file = record_file(settings)
        self.host_public_key = host_public_key
        self.compress = compress
        self.connect_timeout = connect_timeout
        self.default_connect_timeout = default_connect_timeout
        self.ssh_options = ssh_options or []
        if not persistent_connection and monitor_enabled:
            # The monitor polls over this store's own SSH connection, so it
            # would hold the builder awake by itself and undo the whole point
            # of turning the persistent connection off.
            log.warning(
                "ssh_monitor_holds_connection",
                store_id=self.store_id,
                detail="persistent_connection is off but monitor is on; set monitor = false",
            )
        self.conn = None
        self._opening: Counter[asyncssh.SSHClientConnection] = Counter()
        """The channels that open now on each connection."""
        self._open_ended = anyio.Event()
        """Set, and made anew, each time one of them is open or failed."""
        self.ssh_lock = anyio.Lock()
        self.backoff = self.INITIAL_BACKOFF
        self.max_backoff = self.MAX_BACKOFF
        self.last_failure = 0.0
        self._connect_now = False
        """The next connect skips the backoff once: :meth:`reach_soon` asked for it."""
        self.monitor_enabled = monitor_enabled
        self.client_keys = client_keys
        self.settings = settings or PynixdSettings()
        self.monitor: ResourceMonitor | None = None

    def reach(self, spec: SSHStoreSpecBase) -> None:
        """Take every setting *spec* has for the connection."""
        self.host = spec.host
        self.port = spec.port
        self.username = spec.username
        self.init_ssh_state(
            monitor_enabled=spec.monitor,
            client_keys=list(spec.client_keys) if spec.client_keys else None,
            settings=spec.settings,
            persistent_connection=spec.persistent_connection,
            known_hosts=spec.known_hosts,
            host_public_key=spec.host_public_key,
            compress=spec.compress,
            connect_timeout=spec.connect_timeout,
            default_connect_timeout=spec.default_connect_timeout,
            ssh_options=spec.ssh_options,
            ssh_config=spec.ssh_config,
        )

    async def start(self, sync_paths: bool = True) -> None:
        """Connect, unless this store is configured not to hold a connection.

        Connecting here is the default and is deliberate: the connection's
        state is the health of the store. The reconnect loop, the backoff and
        the circuit breaker all read it, and the resource monitor polls over
        it, so a builder that is up looks up because the socket is there.

        ``persistent_connection = false`` gives that up on purpose, for a
        builder that starts on demand. :meth:`create_conn` already calls
        :meth:`ensure_ssh`, so the connection is then made by the first thing that
        needs it, and :meth:`_on_pool_empty` drops it once the last channel closes.
        Issue nixidae/nixidae#203.
        """
        if self.persistent_connection:
            await self.ensure_ssh()
        else:
            log.info(
                "ssh_connect_deferred",
                store_id=self.store_id,
                host=self.host,
                detail="persistent_connection is off; this store connects on first use",
            )
        await super().start(sync_paths=sync_paths)

    @property
    def probes_at_start(self) -> bool:
        """Not for a builder that starts on demand: the probe's handshake would start it.

        Without its systems in the settings nothing else tells them before its first build, so it is asked then too.
        """
        return self.persistent_connection or self._probe or self._feature_matrix is None

    async def _on_pool_empty(self) -> None:
        """Drop the SSH connection once no channel is left on it.

        Only when this store does not hold one on purpose. The pool reaps the
        daemon channels, and the :mod:`asyncssh` connection underneath them belongs
        to this store, so nothing else can close it -- which is why removing
        the eager connect alone was not enough. The first build would pin an
        on-demand builder awake for the lifetime of pynixd, the same defect
        and half as visible.
        """
        if self.persistent_connection or self.conn is None:
            return
        log.info("ssh_disconnecting_idle", store_id=self.store_id, host=self.host)
        await self.close_ssh()

    def start_psi_polling(self, conn: asyncssh.SSHClientConnection) -> None:
        """Sample the builder's host: with ``pynixd-agent``, or over SFTP. Issue #98."""
        if not self.monitor_enabled:
            if self.monitor is None:
                self.monitor = DummyResourceMonitor(self.pressure_settings, self.on_pressure_sample)
                self.monitor.start(self._background)
            return
        if self.monitor is not None and not isinstance(self.monitor, DummyResourceMonitor):
            return
        self.stop_psi_polling()

        def blind() -> None:
            # The builder refuses exec and SFTP. It still builds, ranked last
            # (`unmonitored_penalty`). nixidae/nixidae#1016.
            log.warning("ssh_store_unmonitored", store_id=self.store_id)
            self.monitor = DummyResourceMonitor(self.pressure_settings, self.on_pressure_sample)
            self.monitor.start(self._background)

        def fall_back() -> None:
            self.monitor = self._sftp_poller(conn, blind)
            self.monitor.disk_fn = self._sftp_disk(conn)
            self.monitor.start(self._background)

        if self.pressure_settings.agent:
            self.monitor = AgentMonitor(
                self.pressure_settings,
                self.on_pressure_sample,
                functools.partial(self._run_agent, conn),
                fall_back,
                disk_path=str(self.layout.store_dir),
            )
            self.monitor.start(self._background)
        else:
            fall_back()

    def _sftp_disk(self, conn: asyncssh.SSHClientConnection) -> Callable[[], Awaitable[DiskSpace | None]]:
        """The builder's store filesystem over SFTP :meth:`statvfs`. nixidae/nixidae#1013."""
        sftp: asyncssh.SFTPClient | None = None

        async def sample() -> DiskSpace | None:
            nonlocal sftp
            if sftp is None:
                sftp = await conn.start_sftp_client()
            try:
                stat = await sftp.statvfs(str(self.layout.store_dir))
            except asyncssh.SFTPError:
                return None
            return DiskSpace(free_bytes=stat.bavail * stat.frsize, total_bytes=stat.blocks * stat.frsize)

        return sample

    def _sftp_poller(self, conn: asyncssh.SSHClientConnection, fallback: Callable[[], None]) -> GenericResourcePoller:
        sftp: asyncssh.SFTPClient | None = None

        async def sftp_read(path: str) -> str | None:
            nonlocal sftp
            if sftp is None:
                sftp = await self.opened_whole(conn.start_sftp_client, asyncssh.SFTPClient.exit)
            # /proc files report size 0, so read to EOF rather than by size.
            try:
                async with sftp.open(path, "r") as f:
                    chunks: list[str] = []
                    while True:
                        chunk: str = await f.read(65536)
                        if not chunk:
                            break
                        chunks.append(chunk)
                    return "".join(chunks)
            except asyncssh.SFTPError:
                return None

        return GenericResourcePoller(self.pressure_settings, self.on_pressure_sample, sftp_read, fallback)

    @contextlib.asynccontextmanager
    async def _run_agent(self, conn: asyncssh.SSHClientConnection, args: list[str]) -> AsyncIterator[AgentStream]:
        """Upload the agent for this builder's system once, and run it.

        Uploaded to the login's home and not copied into the builder's store:
        that needs no trust on the builder, and pynixd's own binaries need not
        live in the store it serves. The store name of the binary is the file
        name, so two versions never share one.
        """
        if self._feature_matrix is None:
            with anyio.move_on_after(60):
                await self.probe_attempt.ended.wait()
        systems = sorted(self.systems or ())
        agent = agent_for(systems, self.pressure_settings.agents)
        if agent is None:
            raise AgentUnavailableError(f"no pynixd-agent for {systems}")
        remote = f"{AGENT_DIR}/{agent.parent.parent.name}"
        partial = f"{remote}.{os.getpid()}.part"
        try:
            async with await self.opened_whole(conn.start_sftp_client, asyncssh.SFTPClient.exit) as sftp:
                if not await sftp.exists(remote):
                    await sftp.makedirs(AGENT_DIR, exist_ok=True)
                    await sftp.put(str(agent), partial)
                    await sftp.chmod(partial, 0o755)
                    await sftp.posix_rename(partial, remote)
        except asyncssh.Error as e:
            # A builder may refuse the SFTP subsystem and still allow exec.
            # nixidae/nixidae#1016.
            log.info("agent_upload_over_exec", store_id=self.store_id, sftp_error=str(e))
            if (await conn.run(f"test -x {shlex.quote(remote)}", check=False)).exit_status != 0:
                script = (
                    f"mkdir -p {shlex.quote(AGENT_DIR)} && cat > {shlex.quote(partial)}"
                    f" && chmod 755 {shlex.quote(partial)} && mv {shlex.quote(partial)} {shlex.quote(remote)}"
                )
                await conn.run(script, input=await anyio.Path(agent).read_bytes(), encoding=None, check=True)
        command = shlex.join([f"./{remote}", *args])
        process = await self.opened_whole(functools.partial(conn.create_process, command, encoding=None), close_process)
        try:
            yield process.stdout
        finally:
            process.close()

    def stop_psi_polling(self) -> None:
        """Cancel the resource polling task."""
        if self.monitor is not None:
            self.monitor.stop()
            self.monitor = None

    @property
    def pressure(self) -> float | None:
        """System pressure score (0-100), or None if unavailable."""
        if self.monitor is None:
            return None

        if isinstance(self.monitor, DummyResourceMonitor):
            return 0.0

        if self.monitor.health.psi is None:
            return None

        if time.monotonic() - self.monitor.health.timestamp > self.monitor.interval * 3:
            return None
        return self.monitor.health.psi.pressure_score()

    async def dial_limit(self) -> float:
        """The login's own limit, as :meth:`_dial` sets it: the spec's, else ``ssh_config``'s, else the default."""
        if self.connect_timeout is not None:
            return self.connect_timeout
        # A file that cannot be read is the dial's error to report: raised here, it would end the start of pynixd.
        with contextlib.suppress(*_UNREADABLE, OSError):
            async with _options_file(self.ssh_options) as options:
                openssh = await self._openssh_config(options)
            if openssh is not None and openssh.connect_timeout is not None:
                return openssh.connect_timeout
        return self.default_connect_timeout or 0.0

    async def ensure_ssh(self) -> asyncssh.SSHClientConnection:
        """Establish or return the existing SSH connection, with backoff."""
        if self.conn is not None:
            return self.conn

        async with self.ssh_lock:
            # Re-check after acquiring lock (another task may have connected)
            if self.conn is not None:
                return self.conn

            # Respect backoff from previous failure
            now = time.monotonic()
            wait = self.last_failure + self.backoff - now
            connect_now, self._connect_now = self._connect_now, False
            if self.last_failure > 0 and wait > 0 and not connect_now:
                log.info("ssh_backoff", store_id=self.store_id, backoff_seconds=wait)
                await anyio.sleep(wait)

            try:
                log.info(
                    "ssh_connecting",
                    username=self.username or "",
                    host=self.host,
                    port=self.port,
                )
                conn = await self._dial()
                self.conn = conn
                # Reset backoff on success
                self.backoff = self.INITIAL_BACKOFF
                self.last_failure = 0.0

                if self.monitor_enabled:
                    self.start_psi_polling(self.conn)
            except (asyncssh.misc.Error, OSError, *_UNREADABLE) as error:
                self.last_failure = time.monotonic()
                self.backoff = min(self.backoff * 2, self.MAX_BACKOFF)
                log.warning(
                    "ssh_connect_failed",
                    store_id=self.store_id,
                    next_retry_seconds=self.backoff,
                )
                if isinstance(error, _UNREADABLE):
                    raise ConnectionError(f"cannot connect to {self.host}: {error}") from error
                raise
            else:
                return self.conn

    async def _dial(self) -> asyncssh.SSHClientConnection:
        """One connection, by this store's own settings and OpenSSH's config files."""
        async with _options_file(self.ssh_options) as options:
            openssh = await self._openssh_config(options)
            known_hosts = await self._known_hosts(openssh)
            connect_kwargs: dict[str, Any] = {
                "host": self.host,
                "known_hosts": known_hosts,
                "encryption_algs": SSH_ENCRYPTION_ALGS,
                "keepalive_interval": SSH_KEEPALIVE_INTERVAL,
                "keepalive_count_max": SSH_KEEPALIVE_COUNT_MAX,
            }
            if openssh is not None:
                connect_kwargs["config"] = list(openssh.files)
            if self.port is not None:
                connect_kwargs["port"] = self.port
            if self.username is not None:
                connect_kwargs["username"] = self.username
            identity_files = None if openssh is None else openssh.identity_files
            if self.client_keys is not None or identity_files is not None:
                # `None` offers no key: each file `IdentityFile` names is missing.
                connect_kwargs["client_keys"] = [*(self.client_keys or ()), *(identity_files or ())] or None
                # `ssh` goes on to the next key when nobody can type a passphrase.
                connect_kwargs["ignore_encrypted"] = bool(identity_files)
            if self.compress:
                connect_kwargs["compression_algs"] = ["zlib@openssh.com", "zlib", "none"]
            if self.connect_timeout is not None:
                connect_kwargs["connect_timeout"] = self.connect_timeout
            elif self.default_connect_timeout is not None and not (
                openssh is not None and openssh.connect_timeout is not None
            ):
                connect_kwargs["connect_timeout"] = self.default_connect_timeout
            if isinstance(known_hosts, KnownHosts):
                config = openssh or await self._read_config([_USER_CONFIG])
                path, strict = self.known_hosts_file, config.strict
                if not known_hosts.authorities and not config.host_key_algorithms:
                    # No entry can prove a host certificate, and asyncssh asks an unknown host for one first and
                    # refuses it. `ssh` takes the plain key (nixidae/nixidae#2296).
                    connect_kwargs["server_host_key_algs"] = "-*-cert-*"
                connect_kwargs["client_factory"] = lambda: FirstUseClient(known_hosts, path, strict=strict)
            conn = await asyncssh.connect(**connect_kwargs)
        await settle(conn)
        return conn

    async def _openssh_config(self, options: Sequence[str] = ()) -> OpenSSHConfig | None:
        """What :attr:`ssh_config` sets for this host; ``None`` without one."""
        if not self.ssh_config and not options:
            return None
        return await self._read_config([*options, *self.ssh_config])

    async def _read_config(self, files: Sequence[str]) -> OpenSSHConfig:
        host, port, username = self.host, self.port, self.username
        return await anyio.to_thread.run_sync(lambda: read_openssh_config(files, host, port, username))

    async def _known_hosts(self, openssh: OpenSSHConfig | None = None) -> KnownHostsArg:
        """What :mod:`asyncssh` checks the host key against: the pin, ``None`` for any key, else the entries for first use.

        The entries are every file that exists of :attr:`known_hosts`, then *openssh*'s, then the first-use
        record. A host they do not name is trusted on first use (:class:`FirstUseClient`). An empty list here
        never reaches :mod:`asyncssh`, which reads it as ``~/.ssh/known_hosts`` alone (nixidae/nixidae#1172).
        """
        if self.host_public_key is not None:
            return ([asyncssh.import_public_key(self.host_public_key)], [], [], [], [], [], [])
        if self.known_hosts == ACCEPT_ANY_HOST_KEY:
            return None
        named = [self.known_hosts] if isinstance(self.known_hosts, str) else list(self.known_hosts)
        paths = [Path(path).expanduser() for path in [*named, *(openssh.known_hosts if openssh else ())]]
        return await anyio.to_thread.run_sync(read_known_hosts, [*paths, self.known_hosts_file])

    async def open_channel[T](
        self,
        open_on: Callable[[asyncssh.SSHClientConnection], Awaitable[T]],
        clock: tuple[anyio.CancelScope, Callable[[T], object]] | None = None,
    ) -> T:
        """*open_on* the SSH connection; once more on a fresh one when a reused connection turns out closed.

        *clock* is the scope of :meth:`handshake_deadline`, which starts when the login has ended, and how to close
        what *open_on* answers: :meth:`opened_whole` closes it when it comes after the caller left.

        A cached connection the far end closed (its pynixd restarted, the link dropped) looks alive until a
        channel fails on it. Failing the operation then failed a client's push for a connection pynixd
        replaced a second later (nixidae/nixidae#1641). A failure on a connection just dialled still raises.

        A connection that is full because it carries others is no failure, however often: each one takes a channel
        at least, so callers that came together all get theirs.
        """
        reused = self.conn is not None
        while True:
            try:
                return await self._open_once(open_on, clock)
            except _FullOfOthers:
                pass
            except (asyncssh.misc.Error, OSError) as e:
                # `StoreUnreachable` here: the store closed while the channel opened, and a new dial would outlive it.
                if not reused or isinstance(e, StoreUnreachable):
                    raise
                log.info("ssh_reused_connection_closed", store_id=self.store_id, error=str(e))
            reused = False

    def carries_others(self, conn: asyncssh.SSHClientConnection) -> bool:
        """Whether a session is open on *conn*, or opens now, so a refusal of one more says that *conn* is full. Never
        for a store whose channels are no sessions."""
        del conn
        return False

    def retire_ssh(self, conn: asyncssh.SSHClientConnection) -> None:
        """Take *conn* out of use. A store whose connection can be full lets its channels end first."""
        del conn
        self.invalidate_ssh()

    async def _open_once[T](
        self,
        open_on: Callable[[asyncssh.SSHClientConnection], Awaitable[T]],
        clock: tuple[anyio.CancelScope, Callable[[T], object]] | None,
    ) -> T:
        """*open_on* the SSH connection, which a failure invalidates. The end of *clock* does not: it is a cancel.

        A full one is retired (:meth:`retire_ssh`): to close it would end every build on it.
        """
        conn: asyncssh.SSHClientConnection | None = None
        try:
            if clock is None:
                conn = await self.ensure_ssh()
                return await self._counted(open_on, conn)
            scope, close = clock
            # A retry dials again: its login is outside the limit too.
            scope.deadline = math.inf
            conn = dialled = await self.ensure_ssh()
            self.start_handshake_clock(scope)
            return await self.opened_whole(lambda: self._counted(open_on, dialled), close)
        except (asyncssh.misc.Error, OSError) as error:
            full = conn is not None and refused_the_channel(error) and self.carries_others(conn)
            # Another caller may have replaced *conn* since: the new connection carries its work.
            if conn is self.conn:
                if conn is not None and full:
                    self.retire_ssh(conn)
                else:
                    self.invalidate_ssh()
            if full:
                raise _FullOfOthers from error
            raise

    async def _counted[T](
        self, open_on: Callable[[asyncssh.SSHClientConnection], Awaitable[T]], conn: asyncssh.SSHClientConnection
    ) -> T:
        """*open_on* *conn*, which :attr:`_opening` counts until it ends."""
        self._opening[conn] += 1
        try:
            return await open_on(conn)
        finally:
            self._opening[conn] -= 1
            if not self._opening[conn]:
                del self._opening[conn]
            self._open_ended.set()
            self._open_ended = anyio.Event()

    async def opened_whole[T](self, open_it: Callable[[], Awaitable[T]], close: Callable[[T], object]) -> T:
        """*open_it*, run to its end in the background even when the caller leaves; *close* takes what comes too late.

        asyncssh keeps a channel whose open was cancelled: the remote's late confirmation opens it, and nobody holds
        it (``process_open_confirmation``, asyncssh 2.24.0 ``channel.py:519-539``). Each such channel takes one of
        ``sshd``'s ten sessions. An open that never ends ends with the transport.
        """
        if not self._background.open:
            return await open_it()
        done = anyio.Event()
        opened: list[T] = []
        failed: list[Exception] = []
        left = False

        async def run() -> None:
            try:
                try:
                    value = await open_it()
                except Exception as error:  # noqa: BLE001 -- the caller raises it
                    failed.append(error)
                    return
                if left:
                    close(value)
                else:
                    opened.append(value)
            finally:
                done.set()

        self._background.spawn(run)
        try:
            await done.wait()
        except BaseException:
            left = True
            for value in opened:
                close(value)
            raise
        if failed:
            raise failed[0]
        if not opened:
            raise StoreUnreachable(f"pynixd: store {self.store_id} closed while a channel opened")
        return opened[0]

    async def greet(
        self,
        conn: Connection,
        channel: asyncssh.SSHClientProcess[bytes] | asyncssh.SSHWriter[bytes],
        stderr: RemoteStderr | None = None,
    ) -> None:
        """Handshake with the daemon over the new *channel*; a failure or a cancel closes it, which ends that daemon.

        A daemon that ended before it answered says why on *stderr* alone.
        """
        try:
            await conn.connect()
        except (OSError, EOFError, asyncssh.Error) as error:
            if stderr is not None:
                await stderr.settled()
                if stderr.text:
                    raise ConnectionError(f"the remote command failed: {stderr.text}") from error
            raise
        finally:
            if not conn.connected:
                channel.close()

    def reach_soon(self) -> None:
        """:meth:`DaemonStore.reach_soon`, past the SSH connect backoff too: the next connect does not wait.

        A flag, not a reset of :attr:`last_failure`: a connect that fails at the same time sets it again, and
        the reconnect then slept the full 60 s backoff (tests.builder-takeover, `gone`)."""
        self._connect_now = True
        super().reach_soon()

    def invalidate_ssh(self) -> None:
        """Mark SSH connection as dead so next ensure_ssh reconnects."""
        if self.conn is not None:
            with contextlib.suppress(Exception):
                self.conn.close()
            self.conn = None
            # It samples over that connection, and the next one starts its own (nixidae/nixidae#2304).
            self.stop_psi_polling()
        self._schedule_reconnect()

    async def close_ssh(self) -> None:
        """Stop resource polling and close the SSH connection."""

        self.stop_psi_polling()
        if self.conn is not None:
            self.conn.close()
            self.conn = None


class _FullOfOthers(Exception):  # noqa: N818 -- not an error of the store: :meth:`SSHStore.open_channel` dials again
    """The far end refused a channel on a connection that carries others."""


def refused_the_channel(error: Exception) -> bool:
    """Whether *error* says that the far end refused one channel, and the connection itself goes on.

    asyncssh raises the same class with a reason of its own when the connection ends under the channel, and may do so
    before :meth:`~asyncssh.SSHClientConnection.is_closed` says it (``channel.py:491``, ``connection.py:1463``, 2.24.0).
    """
    return isinstance(error, asyncssh.ChannelOpenError) and error.reason != _CONNECTION_CLOSED


def close_process(proc: asyncssh.SSHClientProcess[bytes]) -> None:
    proc.close()


def close_tunnel(pair: tuple[asyncssh.SSHReader[bytes], asyncssh.SSHWriter[bytes]]) -> None:
    pair[1].close()


class SSHSubprocessStore(SSHStore):
    """Persistent SSH connection, spawns nix-daemon --stdio channels.

    Used primarily for "fake Nix" stores like nixbuild.net that provide
    a nix-daemon protocol over stdin/stdout. For real Nix stores over SSH,
    SSHSocketStore (tunnelling to a Unix socket) is preferred.

    If store_path is set, runs ``nix daemon --store <path> --stdio``.
    Otherwise runs ``nix-daemon --stdio`` (default store, nixbuild.net compat).
    """

    MAX_CONNECTIONS: int = SSHD_DEFAULT_MAX_SESSIONS - 2
    """Every connection here is :meth:`create_process`, which is an SSH **session**
    channel, and ``sshd`` permits ten of those per network connection.

    The inherited 64 let six times that through, and ``sshd`` does not queue the
    extra ones -- it refuses them, and each refusal costs another login
    (:meth:`retire_ssh`). Issue #43, found while bounding the probe in #15.

    Two below the ceiling: the monitor holds one session (``pynixd-agent``,
    or the SFTP poller), and one stays free for a session somebody else
    opens on the same connection. The agent's one-time upload borrows that
    free one. It stays above :data:`PROBE_CONCURRENCY`: the probe's
    builds are pool connections too, and a pool no wider than the probe would
    let a probe block every other caller."""

    def __init__(self, spec: SSHSubprocessStoreSpec) -> None:
        """Configure SSH subprocess with host, port, and client key settings."""
        super().__init__(spec)
        self.reach(spec)
        self.nix_bin = spec.nix_bin
        self.remote_command = spec.remote_command
        self.expand_program = spec.expand_program
        self.ssh_processes: list[asyncssh.SSHClientProcess[bytes]] = []
        self._retired: set[asyncssh.SSHClientConnection] = set()
        """Connections that ``sshd`` gives no more sessions. Each ends with its last one."""

    def command_line(self) -> str:
        """What the remote shell runs."""
        if self.remote_command is not None:
            words = self.remote_command
            program = words.index("--stdio") if self.expand_program and "--stdio" in words else 0
            return " ".join([*words[:program], *([shlex.join(words[program:])] if words[program:] else [])])
        if self.store_path and self.store_path != Path("/"):
            return f"{self.nix_bin} daemon --store {self.store_path} --stdio"
        if self.nix_bin != "nix":
            return f"{self.nix_bin} daemon --stdio"
        return "nix-daemon --stdio"

    async def create_conn(self) -> Connection:
        """Spawn a nix-daemon --stdio subprocess over the SSH connection."""
        conn_id = f"{self.store_id}-{self.conn_counter}"
        cmd = self.command_line()
        log.debug(
            "spawning_remote_daemon",
            cmd=cmd,
            conn_id=conn_id,
        )
        with self.handshake_deadline(starts=False) as clock:

            async def spawn(ssh_conn: asyncssh.SSHClientConnection) -> asyncssh.SSHClientProcess[bytes]:
                process: asyncssh.SSHClientProcess[bytes] = await ssh_conn.create_process(cmd, encoding=None)
                # Before anything else runs: a full connection closes once it has no session in the list.
                self.track_process(process)
                return process

            proc = await self.open_channel(spawn, (clock, close_process))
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

    def retire_ssh(self, conn: asyncssh.SSHClientConnection) -> None:
        """Open every new session on another connection, and close this one when its last session ends."""
        log.info("ssh_connection_full", store_id=self.store_id, sessions=len(self._sessions_on(conn)))
        self.stop_psi_polling()
        self.conn = None
        self._retired.add(conn)
        if self._background.open:
            self._background.spawn(self._close_when_unused, conn)

    def _sessions_on(self, conn: asyncssh.SSHClientConnection) -> list[asyncssh.SSHClientChannel[bytes]]:
        return [
            process.channel
            for process in self.ssh_processes
            if not process.is_closing() and process.channel.get_connection() is conn
        ]

    def carries_others(self, conn: asyncssh.SSHClientConnection) -> bool:
        return bool(self._opening[conn] or self._sessions_on(conn))

    async def _close_when_unused(self, conn: asyncssh.SSHClientConnection) -> None:
        # No new one starts. One that never gets an answer is given up at that limit.
        with anyio.move_on_after(self.handshake_limit):
            while self._opening[conn]:
                await self._open_ended.wait()
        for session in self._sessions_on(conn):
            await session.wait_closed()
        conn.close()
        self._retired.discard(conn)

    async def close_ssh(self) -> None:
        for conn in self._retired:
            conn.close()
        self._retired.clear()
        await super().close_ssh()

    def track_process(self, proc: asyncssh.SSHClientProcess[bytes]) -> None:
        """Keep *proc* for :meth:`close`, and drop each process whose channel has closed.

        A pool connection has a process, and a pool closes connections all the time: a store kept all 16,586 of a
        Chromium build's, each with its channel, streams and logger, and the garbage collector walked every one.
        """
        self.ssh_processes = [kept for kept in self.ssh_processes if not kept.is_closing()]
        self.ssh_processes.append(proc)

    async def close(self) -> None:
        """Close daemon store, terminate subprocess channels, and close SSH connection."""
        await super().close()
        for proc in self.ssh_processes:
            with contextlib.suppress(Exception):
                proc.terminate()
            proc.close()
        self.ssh_processes.clear()
        await self.close_ssh()


_DAEMON_SOCKET_PATH = Path("/nix/var/nix/daemon-socket/socket")


class SSHSocketStore(SSHStore):
    """Persistent SSH connection, tunnels to remote Unix socket.

    Keeps the inherited :attr:`MAX_CONNECTIONS`. :meth:`open_unix_connection` is a
    forwarded channel, not a session, and ``sshd_config(5)`` says ``MaxSessions``
    at 0 still permits forwarding. So the ceiling that bounds
    :class:`SSHSubprocessStore` does not apply here. Issue #43.
    """

    def __init__(self, spec: SSHSocketStoreSpec) -> None:
        """Configure SSH socket tunnel store with host, port, and remote socket path."""
        super().__init__(spec)
        self.reach(spec)
        self.socket_path = spec.socket_path

    async def create_conn(self) -> Connection:
        """Open a Unix socket tunnel over the SSH connection."""
        conn_id = f"{self.store_id}-{self.conn_counter}"
        log.debug(
            "tunneling_to_socket",
            socket_path=str(self.socket_path),
            conn_id=conn_id,
        )
        with self.handshake_deadline(starts=False) as clock:
            r, w = await self.open_channel(
                lambda ssh_conn: ssh_conn.open_unix_connection(str(self.socket_path)), (clock, close_tunnel)
            )
            conn = Connection(
                SSHNixReader(r, identifier=conn_id),
                SSHNixWriter(w, identifier=conn_id),
                conn_id,
                store_id=self.store_id,
            )
            await self.greet(conn, w)
        return conn

    async def close(self) -> None:
        """Close daemon store and close the SSH connection."""
        await super().close()
        await self.close_ssh()
