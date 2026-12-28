"""A client that joined a build and then reads nothing holds up only itself. nixidae/security#108.

Ctrl-Z on `nix build` makes such a client: it stays connected, and its socket fills. The build ends, the client that asked
for it gets its result, and a new client is served, while the stopped one has unread output. When it reads again it gets
the whole log, the end of its "waiting for lock" activity, and the answer.
"""

from __future__ import annotations

import contextlib
import os
from typing import TYPE_CHECKING

import anyio
import asyncssh
import pytest

from nix_daemon_protocol.ids import StoreId
from nix_daemon_protocol.logs import LogResult, LogStartActivity, LogStopActivity
from nix_daemon_protocol.protocol import ActivityType, ResultType
from pynixd import Server
from pynixd.config import SSHSubprocessStoreSpec
from pynixd.serde import BuildMode, BuildPathsWithResultsRequest, BuildResultStatus, DerivedPath
from pynixd.store import local_store_for
from pynixd.store.ssh import SSHSubprocessStore
from tests._conftest.import_lab import client, valid
from tests._conftest.nix_config import for_test_store
from tests.conftest import NIX_BIN, make_test_spec, run_subproc

if TYPE_CHECKING:
    from collections.abc import AsyncIterator
    from pathlib import Path

    from nix_daemon_protocol.logs import LogMessage
    from pynixd.connection import Connection

SYNC = "/slow-sync"
LINES = 20_000
LINE = "0123456789" * 200
"""40 MB of log: past the buffers of a Unix socket, and past the 16 MB window of an SSH channel."""
CHATTY = (
    'derivation { name = "chatty"; system = builtins.currentSystem; builder = "/bin/sh"; args = [ "-c" '
    f"''echo > {SYNC}/started; read go < {SYNC}/go; i=0; "
    f"while [ $i -lt {LINES} ]; do echo {LINE}; i=$((i+1)); done; echo done > $out'' ]; }}"
)
SOON = 120.0
"""Long for 40 MB of log and the end of its build on a busy host: 10 to 25 s were measured at a load of 60. Without the fix
there is no end."""


class _Stops:
    """A client's log. It takes one "waiting for lock" and then reads nothing until *goes_on*."""

    def __init__(self) -> None:
        self.messages: list[LogMessage] = []
        self.joined = anyio.Event()
        self.goes_on = anyio.Event()

    async def send(self, message: LogMessage, /) -> None:
        self.messages.append(message)
        if isinstance(message, LogStartActivity) and message.type == ActivityType.BUILD_WAITING:
            self.joined.set()
            await self.goes_on.wait()

    def lines(self) -> int:
        return sum(
            isinstance(m, LogResult) and m.result_type == ResultType.BUILD_LOG_LINE and m.fields[0].valstr == LINE
            for m in self.messages
        )


@contextlib.asynccontextmanager
async def _connect(transport: str, server: Server, socket: Path, key: asyncssh.SSHKey) -> AsyncIterator[Connection]:
    if transport == "unix":
        async with client(socket) as conn:
            yield conn
        return
    store = SSHSubprocessStore(
        SSHSubprocessStoreSpec(
            store_id=StoreId("over-ssh"),
            host="127.0.0.1",
            port=server.port,
            username=server.username,
            client_keys=[key],
            # A server this test started on the loopback interface: there is no host key to pin.
            known_hosts="accept-any",
            nix_bin=str(NIX_BIN),
            monitor=False,
            probe=False,
        )
    )
    async with store:
        conn = await store.create_conn()
        try:
            yield conn
        finally:
            await conn.close()


@pytest.mark.parametrize("transport", ["unix", "ssh"])
async def test_the_others_get_their_result_and_it_loses_nothing(tmp_path: Path, transport: str) -> None:
    sync, root, socket = tmp_path / "sync", tmp_path / "store", tmp_path / "pynixd.sock"
    await anyio.Path(sync).mkdir()
    for name in ("started", "go"):
        os.mkfifo(sync / name)
    key = asyncssh.generate_private_key("ssh-ed25519")
    admin_keys = tmp_path / "admin_keys"
    await anyio.Path(admin_keys).write_bytes(key.export_public_key())
    spec = make_test_spec(store_id="local", store_path=root, no_probe=True, nix_config=for_test_store(substituters=()))
    url = f"unix://{socket}?root={root}"
    async with Server(
        stores={StoreId("local"): local_store_for(spec)},
        unix_path=socket,
        ssh_port=0,
        http_port=None,
        ssh_admin_keys=[admin_keys],
    ) as server:
        _rc, drv, _err, _both = await run_subproc(
            [NIX_BIN, "eval", "--store", url, "--impure", "--raw", "--expr", f"({CHATTY}).drvPath"]
        )
        first_ended = anyio.Event()

        async def first() -> None:
            realise = [NIX_BIN.with_name("nix-store"), "--store", url, "--realise", drv.strip()]
            await run_subproc([*realise, "--option", "extra-sandbox-paths", f"{SYNC}={sync}"])
            first_ended.set()

        log = _Stops()
        statuses: list[int] = []

        async def joins() -> None:
            async with _connect(transport, server, socket, key) as conn:
                request = BuildPathsWithResultsRequest(
                    derived_paths=[DerivedPath(f"{drv.strip()}!*")], build_mode=BuildMode.NORMAL
                )
                response = await conn.call(request, sink=log, raise_on_error=True)
                statuses.extend(int(result.result.status) for result in response.results)

        # Open until the build ends: a FIFO that nobody holds open loses what was written to it.
        started = os.open(sync / "started", os.O_RDONLY | os.O_NONBLOCK)
        go = os.open(sync / "go", os.O_RDWR)
        try:
            async with anyio.create_task_group() as tg:
                tg.start_soon(first)
                with anyio.fail_after(60):
                    await anyio.wait_readable(started)
                tg.start_soon(joins)
                with anyio.fail_after(60):
                    await log.joined.wait()
                os.write(go, b"\n")

                with anyio.move_on_after(SOON):
                    await first_ended.wait()
                ended_while_stopped = first_ended.is_set()
                with anyio.fail_after(SOON):
                    async with client(socket) as fresh:
                        assert await valid(fresh, drv.strip())
                assert log.lines() == 0
                log.goes_on.set()
        finally:
            os.close(go)
            os.close(started)

    assert ended_while_stopped, "the client that asked for the build waited for the one that reads nothing"
    assert statuses in ([BuildResultStatus.BUILT], [BuildResultStatus.ALREADY_VALID])
    assert log.lines() == LINES
    starts = [m for m in log.messages if isinstance(m, LogStartActivity)]
    waiting = [m.act_id for m in starts if m.type == ActivityType.BUILD_WAITING]
    assert len(waiting) == 1
    assert [m for m in log.messages if isinstance(m, LogStopActivity) and m.act_id == waiting[0]] == [log.messages[-1]]
