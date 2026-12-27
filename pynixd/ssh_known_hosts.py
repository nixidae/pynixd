"""Trust on first use for the SSH peers pynixd dials, as OpenSSH's ``StrictHostKeyChecking=accept-new``.

A peer that no known-hosts entry names is admitted, and pynixd records its key once the peer has
proven it: the connection is up, or the login is complete. A peer that an entry names with other
keys is refused, and pynixd never rewrites an entry. nixidae/nixidae#1811.
"""

from __future__ import annotations

import fcntl
import os
from pathlib import Path
from typing import TYPE_CHECKING

import anyio.to_thread
import asyncssh
import structlog

from .constants import SSH_KNOWN_HOSTS_FILE, SSH_KNOWN_HOSTS_FILE_ENV

if TYPE_CHECKING:
    from collections.abc import Sequence

    from asyncssh.known_hosts import _KnownHostsResult as KnownHostsResult

    from .config import PynixdSettings

log = structlog.get_logger(__name__)


class KnownHostsError(asyncssh.HostKeyNotVerifiable):
    """The record file refuses a key: it names the host with another key, or it does not parse."""


def record_file(settings: PynixdSettings | None) -> Path:
    """The file that holds first-use keys: the setting, else its environment variable or default.

    A store spec built outside a configuration (an ``ssh-ng://`` URL a client sends) carries no settings.
    """
    if settings is not None:
        return settings.ssh_known_hosts_file
    return Path(os.environ.get(SSH_KNOWN_HOSTS_FILE_ENV, str(SSH_KNOWN_HOSTS_FILE)))


def host_pattern(host: str, port: int | None) -> str:
    """The host as OpenSSH writes it in ``known_hosts``: ``[host]:port`` off port 22."""
    return host if port in (None, 22) else f"[{host}]:{port}"


class KnownHosts(asyncssh.SSHKnownHosts):
    """Entries that match by name alone, and say whether one of them names a certificate authority."""

    def __init__(self) -> None:
        self.authorities = False
        super().__init__()

    def load(self, known_hosts: str) -> None:
        super().load(known_hosts)
        self.authorities |= any(line.lstrip().startswith("@cert-authority") for line in known_hosts.splitlines())

    def match(self, host: str, addr: str, port: int | None) -> KnownHostsResult:
        """The entries for the name *host*, as ``ssh`` looks one up.

        :mod:`asyncssh` adds those of the peer's address *addr*, and a machine that is listed by address then
        stands for any name that leads to it. nixidae/security#95.
        """
        return super().match(host, "", port)


def _load(known: KnownHosts, text: str, source: Path) -> KnownHosts:
    try:
        known.load(text)
    except ValueError as error:
        raise KnownHostsError(f"{source}: {error}") from None
    return known


def read_known_hosts(paths: Sequence[Path]) -> KnownHosts:
    """Every entry of the *paths* that exist, as one list. Blocking: run it in a thread."""
    known = KnownHosts()
    for path in paths:
        if path.is_file():
            _load(known, path.read_text(), path)
    return known


def named_keys(known: KnownHosts, host: str, port: int | None) -> list[asyncssh.SSHKey] | None:
    """The host keys *known* trusts for the host, or ``None`` when no entry names the host."""
    host_keys, ca_keys, _revoked, certs, _revoked_certs, subjects, _revoked_subjects = known.match(host, "", port)
    if host_keys or ca_keys or certs or subjects:
        return list(host_keys)
    return None


def record(path: Path, host: str, port: int | None, key: asyncssh.SSHKey) -> bool:
    """Append *key* for the host to *path*; ``False`` when an entry already names it with this key.

    Raises :exc:`KnownHostsError` when an entry names the host with another key: a second first dial won
    the race, and this one met another peer. Blocking: run it in a thread.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a+") as file:
        # Two first dials of one host, in this process or in another.
        fcntl.flock(file, fcntl.LOCK_EX)
        file.seek(0)
        keys = named_keys(_load(KnownHosts(), file.read(), path), host, port)
        if keys is not None:
            if key.public_data in {named.public_data for named in keys}:
                return False
            raise KnownHostsError(f"{path} names {host_pattern(host, port)} with another key")
        algorithm, data = key.export_public_key("openssh").decode().split()[:2]
        file.write(f"{host_pattern(host, port)} {algorithm} {data}\n")
        file.flush()
        os.fsync(file.fileno())
    return True


async def record_first_use(path: Path, host: str, port: int | None, key: asyncssh.SSHKey) -> None:
    """:func:`record` off the event loop, logged when it adds an entry."""
    if await anyio.to_thread.run_sync(record, path, host, port, key):
        log.info(
            "ssh_host_key_recorded",
            host=host_pattern(host, port),
            fingerprint=key.get_fingerprint(),
            known_hosts=str(path),
        )


class FirstUseClient(asyncssh.SSHClient):
    """An SSH client that admits a host key no entry of *known* names, and holds it for :meth:`settle`.

    With *strict* it admits only a key that an entry names: ``StrictHostKeyChecking yes``. nixidae/security#96.
    """

    def __init__(self, known: KnownHosts, path: Path, *, strict: bool = False) -> None:
        self._known = known
        self._strict = strict
        self._path = path
        self._unrecorded: tuple[str, int | None, asyncssh.SSHKey] | None = None

    def validate_host_public_key(self, host: str, addr: str, port: int, key: asyncssh.SSHKey) -> bool:
        # asyncssh asks only about a key that no entry trusts.
        if named_keys(self._known, host, port) is not None:
            log.warning(
                "ssh_host_key_changed",
                host=host_pattern(host, port),
                fingerprint=key.get_fingerprint(),
                detail="a known_hosts entry names this host with another key",
            )
            return False
        if self._strict:
            log.warning(
                "ssh_host_key_unknown",
                host=host_pattern(host, port),
                fingerprint=key.get_fingerprint(),
                detail="no known_hosts entry names this host, and ssh_config sets StrictHostKeyChecking",
            )
            return False
        self._unrecorded = (host, port, key)
        return True

    async def settle(self) -> None:
        """Record the key the peer proved on first use; nothing when an entry already named it."""
        if self._unrecorded is not None:
            await record_first_use(self._path, *self._unrecorded)
            self._unrecorded = None


async def settle(conn: asyncssh.SSHClientConnection) -> None:
    """Record the first-use key of *conn*'s peer; close *conn* and raise when pynixd cannot record it."""
    client = conn.get_owner()
    if not isinstance(client, FirstUseClient):
        return
    try:
        await client.settle()
    except BaseException:
        conn.close()
        raise
