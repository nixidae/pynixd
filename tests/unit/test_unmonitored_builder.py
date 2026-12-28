"""A builder that refuses some channels is monitored over the ones it allows.

Exec without SFTP still runs `pynixd-agent`, and a builder that refuses both
falls to no monitor with one warning, not a traceback each interval. It then
ranks last (`tests/unit/test_store_choice.py`). nixidae/nixidae#1016.
"""

from __future__ import annotations

import shutil
import subprocess
from pathlib import Path
from typing import TYPE_CHECKING, Any

import anyio
import asyncssh

from nix_daemon_protocol.ids import StoreId
from pynixd.agent import AGENT_HELLO, agent_args
from pynixd.config import PressureSettings, SSHSubprocessStoreSpec
from pynixd.monitor import GenericResourcePoller
from pynixd.store.ssh import AGENT_DIR, SSHSubprocessStore

if TYPE_CHECKING:
    from pynixd.psi import SystemHealth


class _ExecOnly(asyncssh.SSHServer):
    def begin_auth(self, username: str) -> bool:
        del username
        return False


def _exec_in(home: Path, ended: list[anyio.Event]) -> Any:
    """Run each command in a local shell in *home*, as sshd runs it in the login's home.

    *ended* gets an event per command, set when its process is gone: a closed server does not wait for them.
    """

    async def handle(process: asyncssh.SSHServerProcess[bytes]) -> None:
        if process.command is None:
            process.exit(1)  # the SFTP subsystem, refused
            return
        done = anyio.Event()
        ended.append(done)
        try:
            await run(process)
        finally:
            done.set()

    async def run(process: asyncssh.SSHServerProcess[bytes]) -> None:
        async with await anyio.open_process(
            str(process.command), cwd=home, stdin=subprocess.PIPE, stdout=subprocess.PIPE
        ) as local:
            assert local.stdin is not None and local.stdout is not None
            stdin, stdout = local.stdin, local.stdout

            async def feed() -> None:
                while data := await process.stdin.read(65536):
                    await stdin.send(data)
                await stdin.aclose()

            async with anyio.create_task_group() as tg:
                tg.start_soon(feed)
                async for data in stdout:
                    process.stdout.write(data)
                tg.cancel_scope.cancel()
            process.exit(await local.wait())

    return handle


async def test_the_agent_goes_up_over_exec_when_sftp_is_refused(tmp_path: Path) -> None:
    binary = shutil.which("pynixd-agent")
    assert binary is not None, "pynixd-agent is not on PATH"
    agent = Path(binary).resolve()
    ended: list[anyio.Event] = []
    server = await asyncssh.create_server(
        _ExecOnly,
        "127.0.0.1",
        0,
        server_host_keys=[asyncssh.generate_private_key("ssh-ed25519")],
        process_factory=_exec_in(tmp_path, ended),
        encoding=None,
    )
    store = SSHSubprocessStore(SSHSubprocessStoreSpec(store_id=StoreId("exec-only"), host="127.0.0.1"))
    store._feature_matrix = {"this-system": set()}
    store.pressure_settings = PressureSettings(agents={"this-system": agent})
    try:
        async with (
            store._background.running(),
            asyncssh.connect(
                "127.0.0.1", server.get_port(), username="nix", known_hosts=None, agent_path=None, client_keys=None
            ) as conn,
            store._run_agent(conn, agent_args(PressureSettings(interval=10.0))) as stream,
        ):
            with anyio.fail_after(10):
                hello = (await stream.readline()).decode()
    finally:
        server.close()
        await server.wait_closed()
        with anyio.fail_after(10):
            for done in ended:
                await done.wait()

    assert hello.startswith(AGENT_HELLO)
    assert (tmp_path / AGENT_DIR / agent.parent.parent.name).is_file()


async def test_a_host_that_refuses_sftp_is_not_polled_again() -> None:
    seen: list[SystemHealth] = []
    fell_back: list[bool] = []
    asked: list[str] = []

    async def refused(path: str) -> str | None:
        asked.append(path)
        raise asyncssh.ChannelOpenError(1, "subsystem request failed")  # 1: administratively prohibited

    poller = GenericResourcePoller(
        PressureSettings(interval=0.01), seen.append, refused, lambda: fell_back.append(True)
    )
    poller.running = True
    with anyio.fail_after(5):
        await poller.run()

    assert fell_back == [True]
    assert seen == []
    assert len(asked) == 1


async def test_a_host_that_answers_no_sftp_is_not_waited_for_without_end() -> None:
    """nixidae/nixidae#2379: a builder that logs in and answers no command answers no SFTP either."""
    fell_back: list[bool] = []

    async def silent(path: str) -> str | None:
        del path
        await anyio.sleep_forever()
        return None

    poller = GenericResourcePoller(
        PressureSettings(interval=0.01), lambda _: None, silent, lambda: fell_back.append(True)
    )
    poller.first_sample_limit = 0.1
    poller.running = True
    with anyio.fail_after(5):
        await poller.run()

    assert fell_back == [True]
