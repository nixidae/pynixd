"""Every SSH peer pynixd dials is trusted on first use, as OpenSSH's `StrictHostKeyChecking=accept-new`.

Real asyncssh connections on loopback: an SSH store dials a builder and checks its host key. nixidae/nixidae#1811.
"""

from __future__ import annotations

import contextlib
from typing import TYPE_CHECKING

import asyncssh
import pytest

from pynixd.config import SSHSocketStoreSpec, SSHStoreSpecBase, SSHSubprocessStoreSpec
from pynixd.ssh_known_hosts import KnownHostsError, host_pattern, record
from pynixd.store.ssh import SSHSocketStore, SSHStore, SSHSubprocessStore

if TYPE_CHECKING:
    from collections.abc import AsyncIterator
    from pathlib import Path


def _key() -> asyncssh.SSHKey:
    return asyncssh.generate_private_key("ssh-ed25519")


def _line(host: str, port: int, key: asyncssh.SSHKey) -> str:
    return f"{host_pattern(host, port)} {key.export_public_key().decode().strip()}\n"


class _Open(asyncssh.SSHServer):
    def begin_auth(self, username: str) -> bool:
        return False


@contextlib.asynccontextmanager
async def _builder(host_key: asyncssh.SSHKey, *, authorized: asyncssh.SSHKey | None = None) -> AsyncIterator[int]:
    """An SSH server on loopback with *host_key*; it admits anyone, or only *authorized*."""
    if authorized is None:
        server = await asyncssh.listen("127.0.0.1", 0, server_host_keys=[host_key], server_factory=_Open)
    else:
        server = await asyncssh.listen(
            "127.0.0.1",
            0,
            server_host_keys=[host_key],
            authorized_client_keys=asyncssh.import_authorized_keys(authorized.export_public_key().decode()),
        )
    try:
        yield server.sockets[0].getsockname()[1]
    finally:
        server.close()
        await server.wait_closed()


async def _dial(port: int, **fields: object) -> None:
    """Dial as an SSH store with the spec *fields*."""
    spec = SSHSubprocessStoreSpec.model_validate(
        {
            "store_id": "builder",
            "host": "127.0.0.1",
            "port": port,
            "username": "pynixd",
            "client_keys": [_key()],
            "monitor": False,
            **fields,
        }
    )
    store = SSHSubprocessStore(spec)
    conn = await store.ensure_ssh()
    conn.close()
    await conn.wait_closed()


async def test_a_first_dial_records_the_host_key(known_hosts: Path) -> None:
    host_key = _key()
    async with _builder(host_key) as port:
        await _dial(port)
    assert known_hosts.read_text() == _line("127.0.0.1", port, host_key)


async def test_the_recorded_key_passes_and_the_record_stays(known_hosts: Path) -> None:
    host_key = _key()
    async with _builder(host_key) as port:
        await _dial(port)
        await _dial(port)
    assert known_hosts.read_text() == _line("127.0.0.1", port, host_key)


@pytest.mark.parametrize(
    ("spec_class", "store_class"),
    [(SSHSubprocessStoreSpec, SSHSubprocessStore), (SSHSocketStoreSpec, SSHSocketStore)],
    ids=["subprocess", "socket"],
)
async def test_a_pinned_host_key_is_the_only_one_accepted(
    known_hosts: Path, spec_class: type[SSHStoreSpecBase], store_class: type[SSHStore]
) -> None:
    host_key = _key()
    async with _builder(host_key) as port:
        for pinned, accepted in ((host_key, True), (_key(), False)):
            spec = spec_class.model_validate(
                {
                    "store_id": "builder",
                    "host": "127.0.0.1",
                    "port": port,
                    "username": "pynixd",
                    "client_keys": [_key()],
                    "monitor": False,
                    "host_public_key": pinned.export_public_key().decode(),
                }
            )
            store = store_class(spec)
            if not accepted:
                with pytest.raises(asyncssh.HostKeyNotVerifiable):
                    await store.ensure_ssh()
                continue
            conn = await store.ensure_ssh()
            conn.close()
            await conn.wait_closed()
    assert not known_hosts.exists()


async def test_a_changed_host_key_is_refused_and_the_record_stays(known_hosts: Path) -> None:
    async with _builder(_key()) as port:
        recorded = _line("127.0.0.1", port, _key())
        known_hosts.write_text(recorded)
        with pytest.raises(asyncssh.HostKeyNotVerifiable):
            await _dial(port)
    assert known_hosts.read_text() == recorded


async def test_a_configured_file_with_another_key_refuses_and_records_nothing(
    tmp_path: Path, known_hosts: Path
) -> None:
    configured = tmp_path / "builders.known_hosts"
    async with _builder(_key()) as port:
        configured.write_text(_line("127.0.0.1", port, _key()))
        with pytest.raises(asyncssh.HostKeyNotVerifiable):
            await _dial(port, known_hosts=str(configured))
    assert not known_hosts.exists()


async def test_a_failed_login_records_nothing(known_hosts: Path) -> None:
    async with _builder(_key(), authorized=_key()) as port:
        with pytest.raises(asyncssh.PermissionDenied):
            await _dial(port)
    assert not known_hosts.exists()


async def test_an_unwritable_record_fails_the_dial(known_hosts: Path) -> None:
    known_hosts.mkdir()
    async with _builder(_key()) as port:
        with pytest.raises(OSError):
            await _dial(port)


async def test_accept_any_records_nothing(known_hosts: Path) -> None:
    async with _builder(_key()) as port:
        await _dial(port, known_hosts="accept-any")
        await _dial(port, known_hosts=None)
    assert not known_hosts.exists()


def test_a_racing_first_dial_with_another_key_is_refused(tmp_path: Path) -> None:
    path, first, second = tmp_path / "known_hosts", _key(), _key()
    assert record(path, "builder", 2222, first)
    assert not record(path, "builder", 2222, first)
    with pytest.raises(KnownHostsError):
        record(path, "builder", 2222, second)
    assert path.read_text() == _line("builder", 2222, first)
