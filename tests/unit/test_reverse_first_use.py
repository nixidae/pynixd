"""A reverse builder with no controller pin records the first controller key, as OpenSSH's `accept-new`.

Real asyncssh logins on loopback: the controller logs in to the builder's SSH server. nixidae/nixidae#1811.
"""

from __future__ import annotations

import contextlib
from typing import TYPE_CHECKING

import anyio
import asyncssh
import pytest

from pynixd.config import PynixdSettings, ReverseInitiatorSettings
from pynixd.context import PynixdContext
from pynixd.provisioning.ticket import LEASE_COMMAND, Lease
from pynixd.reverse_client import ReverseInitiator, _ReverseSSHServer, first_use
from pynixd.ssh_known_hosts import host_pattern

if TYPE_CHECKING:
    from collections.abc import AsyncIterator
    from pathlib import Path

LEASE = Lease(idle_seconds=95.0, boot_seconds=95.0).model_dump_json().encode()


def _key() -> asyncssh.SSHKey:
    return asyncssh.generate_private_key("ssh-ed25519")


def _line(host: str, port: int, key: asyncssh.SSHKey) -> str:
    return f"{host_pattern(host, port)} {key.export_public_key().decode().strip()}\n"


@contextlib.asynccontextmanager
async def _reverse_builder(known_hosts: Path) -> AsyncIterator[int]:
    """A reverse builder's SSH server with no controller pin, as `ReverseInitiator` serves it."""
    initiator = ReverseInitiator(
        PynixdContext(settings=PynixdSettings(), _stores={}),
        ReverseInitiatorSettings(enabled=True, systems=["x86_64-linux"]),
    )
    unpinned = first_use(known_hosts, "controller.example", 2235)
    server = await asyncssh.listen(
        "127.0.0.1",
        0,
        server_host_keys=[_key()],
        server_factory=lambda: _ReverseSSHServer(None, unpinned),
        process_factory=initiator._handle_request,
        encoding=None,
    )
    try:
        yield server.sockets[0].getsockname()[1]
    finally:
        server.close()
        await server.wait_closed()


async def _lease(port: int, controller: asyncssh.SSHKey) -> int | None:
    async with asyncssh.connect(
        "127.0.0.1", port, username="controller", known_hosts=None, client_keys=[controller], encoding=None
    ) as conn:
        return (await conn.run(LEASE_COMMAND, input=LEASE)).exit_status


async def test_a_reverse_builder_records_the_first_controller_key(known_hosts: Path) -> None:
    controller = _key()
    async with _reverse_builder(known_hosts) as port:
        assert await _lease(port, controller) == 0
    assert known_hosts.read_text() == _line("controller.example", 2235, controller)


async def test_a_reverse_builder_serves_the_recorded_controller_again(known_hosts: Path) -> None:
    controller = _key()
    known_hosts.write_text(_line("controller.example", 2235, controller))
    async with _reverse_builder(known_hosts) as port:
        assert await _lease(port, controller) == 0
    assert known_hosts.read_text() == _line("controller.example", 2235, controller)


async def test_a_reverse_builder_refuses_another_controller_key(known_hosts: Path) -> None:
    recorded = _line("controller.example", 2235, _key())
    known_hosts.write_text(recorded)
    async with _reverse_builder(known_hosts) as port:
        with pytest.raises(asyncssh.PermissionDenied):
            await _lease(port, _key())
    assert known_hosts.read_text() == recorded


async def test_a_reverse_builder_records_no_failed_login(known_hosts: Path) -> None:
    async with _reverse_builder(known_hosts) as port:
        with pytest.raises(asyncssh.PermissionDenied):
            async with asyncssh.connect("127.0.0.1", port, username="controller", known_hosts=None, client_keys=None):
                pass
    assert not known_hosts.exists()


async def test_a_session_opened_before_the_record_fails_is_refused(
    known_hosts: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """asyncssh sends the login's success before `auth_completed` records the key: a session may open first."""

    async def slow_failure(*_: object) -> None:
        await anyio.sleep(1)
        raise OSError("the record is not written")

    monkeypatch.setattr("pynixd.reverse_client.record_first_use", slow_failure)
    status: int | None = None
    async with _reverse_builder(known_hosts) as port:
        with contextlib.suppress(asyncssh.Error, OSError):
            status = await _lease(port, _key())
    assert status != 0


async def test_a_reverse_builder_serves_nothing_it_cannot_record(known_hosts: Path) -> None:
    known_hosts.mkdir()
    status: int | None = None
    async with _reverse_builder(known_hosts) as port:
        # The builder closes the connection; a session the controller opened first ends with 1.
        with contextlib.suppress(asyncssh.Error, OSError):
            status = await _lease(port, _key())
    assert status != 0
