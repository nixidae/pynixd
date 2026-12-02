"""A session whose login set no role is refused, never served as `Role.USER`.

Only `validate_public_key` sets a role. A login asyncssh completes another
way (GSS, which it turns on when `gssapi` imports) skipped the keyring and got
`Role.USER`. nixidae/nixidae#1779.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import asyncssh
import pytest

from nix_daemon_protocol.ids import StoreId
from pynixd import ssh_server
from pynixd.config import PynixdSettings
from pynixd.context import PynixdContext
from pynixd.ssh_server import start_ssh_server
from tests._conftest.ssh_keys import make_ssh_test_keys
from tests.functional.mock_store import MockStore

if TYPE_CHECKING:
    from pathlib import Path


async def test_a_session_without_a_role_is_refused(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    async def admit_without_role(_self: object, _username: str, _key: asyncssh.SSHKey) -> bool:
        return True

    monkeypatch.setattr(ssh_server._NixSSHServer, "validate_public_key", admit_without_role)
    keys = make_ssh_test_keys(tmp_path)
    ctx = PynixdContext(
        settings=PynixdSettings(),
        _stores={StoreId("local"): MockStore("local", feature_matrix={"x86_64-linux": set()})},
    )
    server = await start_ssh_server(ctx, port=0, user_keys=[keys.user_keys])
    try:
        async with asyncssh.connect(
            "127.0.0.1",
            server.get_port(),
            username="u",
            client_keys=[keys.user],
            known_hosts=None,
            agent_path=None,
            login_timeout=10,
        ) as conn:
            result = await conn.run("nix-daemon --stdio", encoding=None, timeout=10)
    finally:
        server.close()
        await server.wait_closed()
    assert result.exit_status == 1
    assert result.stderr == b"pynixd: no role for this session\n"
