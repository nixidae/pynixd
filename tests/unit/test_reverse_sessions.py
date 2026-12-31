"""A controller holds as many sessions on a reverse builder as its pool wants.

Each connection of the pool is one SSH session, and asyncssh's server refuses the eleventh unless told otherwise.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import anyio
import asyncssh

from pynixd.config import PynixdSettings, ReverseInitiatorSettings
from pynixd.context import PynixdContext
from pynixd.reverse_client import ReverseInitiator

if TYPE_CHECKING:
    from pathlib import Path

    import pytest

SESSIONS = 24


async def _hold(process: asyncssh.SSHServerProcess[bytes]) -> None:
    process.stdout.write(b"up")
    await process.stdin.read()
    process.exit(0)


async def test_a_builder_serves_more_than_ten_sessions_at_once(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    controller = asyncssh.generate_private_key("ssh-ed25519")
    pinned = tmp_path / "controller.pub"
    pinned.write_bytes(controller.export_public_key())
    dialled = anyio.Event()
    builders: list[object] = []

    def accept(conn: object) -> None:
        builders.append(conn)
        dialled.set()

    acceptor = await asyncssh.listen_reverse(
        "127.0.0.1", 0, acceptor=accept, client_keys=[controller], known_hosts=None, config=None, encoding=None
    )
    settings = ReverseInitiatorSettings(
        acceptor_port=acceptor.get_port(), systems=["x86_64-linux"], max_jobs=1, controller_keys=[pinned]
    )
    initiator = ReverseInitiator(PynixdContext(settings=PynixdSettings(), _stores={}), settings)
    monkeypatch.setattr(initiator, "_handle_request", _hold)
    async with anyio.create_task_group() as tg:
        tg.start_soon(initiator._connect_and_serve)
        await dialled.wait()
        [conn] = builders
        assert isinstance(conn, asyncssh.SSHClientConnection)
        held = [await conn.create_process("nix-daemon --stdio", encoding=None) for _ in range(SESSIONS)]
        assert [await process.stdout.readexactly(2) for process in held] == [b"up"] * SESSIONS
        conn.close()
        await conn.wait_closed()
    acceptor.close()
    await acceptor.wait_closed()
