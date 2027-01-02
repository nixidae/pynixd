"""A plugin of the server names SSH keys: a whole pynixd with real clients. nixidae/nixidae#2509.

``tests/unit/test_ssh_key_sources.py`` has the rules of the keys.
"""

from __future__ import annotations

from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, Any, ClassVar

import anyio
import asyncssh
import pytest

from nix_daemon_protocol.ids import StoreId
from nix_daemon_protocol.logs import LogResult
from nix_daemon_protocol.protocol import ResultType
from pynixd import Server
from pynixd.connection import Connection
from pynixd.serde import BuildMode, BuildPathsWithResultsRequest, DerivedPath, IsValidPathRequest, StorePath
from pynixd.server_plugins import ServerPlugin
from pynixd.store import local_store_for
from pynixd.wire import SSHNixReader, SSHNixWriter
from tests._conftest.nix_config import for_test_store
from tests._conftest.ssh_keys import make_ssh_test_keys
from tests.conftest import NIX_BIN, make_test_spec, run_subproc

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Mapping
    from pathlib import Path

    from nix_daemon_protocol.logs import LogMessage
    from pynixd.server_plugins import KeySet, ServerHooks

ENDLESS = (
    'derivation { name = "endless"; system = builtins.currentSystem; builder = "/bin/sh"; '
    'args = [ "-c" "echo started; while :; do :; done" ]; }'
)
NO_SUCH_PATH = StorePath("/nix/store/00000000000000000000000000000000-none")


class Keys(ServerPlugin):
    """It names what the test gives it."""

    made: ClassVar[list[Keys]] = []

    def __init__(self, options: Mapping[str, Any]) -> None:
        self.options = options
        self.running = anyio.Event()
        self.ends = True
        self.goes_on = anyio.Event()
        self._give, self._lists = anyio.create_memory_object_stream[tuple[list[str], anyio.Event]](1)
        Keys.made.append(self)

    def attach(self, hooks: ServerHooks) -> None:
        self.keys: KeySet = hooks.ssh_keys()

    async def run(self) -> None:
        self.running.set()
        try:
            while True:
                lines, done = await self._lists.receive()
                await self.keys.replace((line, f"key {n}") for n, line in enumerate(lines))
                done.set()
        finally:
            if not self.ends:
                with anyio.CancelScope(shield=True):
                    await self.goes_on.wait()

    async def name(self, *keys: asyncssh.SSHKey) -> None:
        lines = [" ".join(key.export_public_key().decode().split()[:2]) for key in keys]
        done = anyio.Event()
        await self._give.send((lines, done))
        await done.wait()


@pytest.fixture(autouse=True)
def made() -> list[Keys]:
    Keys.made = []
    return Keys.made


@asynccontextmanager
async def _serving(tmp_path: Path, *user_keys: Path) -> AsyncGenerator[Server]:
    spec = make_test_spec(
        store_id="local", store_path=tmp_path / "store", no_probe=True, nix_config=for_test_store(substituters=())
    )
    async with Server(
        stores={StoreId("local"): local_store_for(spec)},
        unix_path=tmp_path / "pynixd.sock",
        ssh_port=0,
        http_port=None,
        server_plugins=[{"use": "no_such_module:Keys"}, {"use": f"{__name__}:Keys", "options": {"url": "u"}}],
        ssh_user_keys=list(user_keys),
        ssh_admin_keys=[],
    ) as server:
        yield server


@asynccontextmanager
async def _logged_in(
    port: int, key: asyncssh.SSHKey
) -> AsyncGenerator[tuple[asyncssh.SSHClientConnection, Connection]]:
    async with asyncssh.connect(
        "127.0.0.1", port, username="x", client_keys=[key], known_hosts=None, agent_path=None
    ) as ssh:
        process = await ssh.create_process("nix-daemon --stdio", encoding=None)
        conn = Connection(
            SSHNixReader(process.stdout, identifier="t"), SSHNixWriter(process.stdin, identifier="t"), "t"
        )
        await conn.connect()
        yield ssh, conn


async def test_a_file_key_logs_in_while_a_source_never_answers(tmp_path: Path, made: list[Keys]) -> None:
    """A plugin that cannot load stands beside it."""
    files = make_ssh_test_keys(tmp_path / "keys")
    async with _serving(tmp_path, files.user_keys) as server:
        (plugin,) = made
        await plugin.running.wait()
        assert plugin.options == {"url": "u"}
        async with _logged_in(server.port, asyncssh.read_private_key(str(files.user))) as (_ssh, conn):
            assert not (await conn.call(IsValidPathRequest(path=NO_SUCH_PATH), raise_on_error=True)).valid
        with pytest.raises(asyncssh.PermissionDenied):
            async with _logged_in(server.port, asyncssh.generate_private_key("ssh-ed25519")):
                pass


class _Started:
    def __init__(self) -> None:
        self.event = anyio.Event()

    async def send(self, message: LogMessage, /) -> None:
        if isinstance(message, LogResult) and message.result_type == ResultType.BUILD_LOG_LINE:
            self.event.set()


async def test_a_removed_key_ends_its_build(tmp_path: Path, made: list[Keys]) -> None:
    leaves, stays = (asyncssh.generate_private_key("ssh-ed25519") for _ in range(2))
    async with _serving(tmp_path) as server:
        (plugin,) = made
        await plugin.name(leaves, stays)
        url = f"unix://{tmp_path / 'pynixd.sock'}?root={tmp_path / 'store'}"
        _rc, drv, _err, _both = await run_subproc(
            [NIX_BIN, "eval", "--store", url, "--impure", "--raw", "--expr", f"({ENDLESS}).drvPath"]
        )
        scheduler = server.ctx.scheduler
        assert scheduler is not None
        started, failed = _Started(), anyio.Event()
        async with _logged_in(server.port, stays) as (_ssh, other), _logged_in(server.port, leaves) as (ssh, conn):

            async def builds() -> None:
                request = BuildPathsWithResultsRequest(
                    derived_paths=[DerivedPath(f"{drv.strip()}!*")], build_mode=BuildMode.NORMAL
                )
                with pytest.raises(Exception):  # noqa: B017, PT011 -- the connection is cut, and how it shows is not the point
                    await conn.call(request, sink=started, raise_on_error=True)
                failed.set()

            async with anyio.create_task_group() as tg:
                tg.start_soon(builds)
                await started.event.wait()
                (build,) = scheduler.queue.building
                await plugin.name(stays)
                await failed.wait()
                await ssh.wait_closed()
                await build.answer.wait()
            assert not (await other.call(IsValidPathRequest(path=NO_SUCH_PATH), raise_on_error=True)).valid


async def test_a_key_that_is_removed_during_a_drain_ends_its_session(tmp_path: Path, made: list[Keys]) -> None:
    key = asyncssh.generate_private_key("ssh-ed25519")
    async with _serving(tmp_path) as server:
        (plugin,) = made
        await plugin.name(key)
        async with _logged_in(server.port, key) as (ssh, conn):
            await server.drain()
            assert not (await conn.call(IsValidPathRequest(path=NO_SUCH_PATH), raise_on_error=True)).valid
            assert not server.drained.is_set()
            await plugin.name()
            await ssh.wait_closed()
            await server.drained.wait()


async def test_a_plugin_that_does_not_end_keeps_no_store_open(
    tmp_path: Path, made: list[Keys], monkeypatch: pytest.MonkeyPatch
) -> None:
    """The database closes, and a lease would go to the next pynixd."""
    monkeypatch.setattr("pynixd.instance.END_TIMEOUT", 0.1)
    async with _serving(tmp_path) as server:
        (plugin,) = made
        plugin.ends = False
        await plugin.running.wait()
        await server.close()
        assert server.ctx.db is None
        plugin.goes_on.set()
