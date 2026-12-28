"""What an SSH store does when a channel, its daemon or its connection ends early. Real asyncssh on loopback.

nixidae/nixidae#2295, #2296, #2297, #2298, #2299, #2304.
"""

from __future__ import annotations

import contextlib
from typing import TYPE_CHECKING, Any

import anyio
import asyncssh
import pytest

from pynixd.config import SSHSubprocessStoreSpec
from pynixd.store.ssh import SSHSubprocessStore

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Awaitable, Callable
    from pathlib import Path

    type Handler = Callable[[asyncssh.SSHServerProcess[bytes]], Awaitable[None]]


class _Open(asyncssh.SSHServer):
    def begin_auth(self, username: str) -> bool:
        return False


async def _until_eof(process: asyncssh.SSHServerProcess[bytes]) -> None:
    await process.stdin.read()
    process.exit(0)


@contextlib.asynccontextmanager
async def _builder(handler: Handler = _until_eof, **options: Any) -> AsyncIterator[int]:  # noqa: ANN401 -- asyncssh's own keywords
    options.setdefault("server_host_keys", [asyncssh.generate_private_key("ssh-ed25519")])
    server = await asyncssh.listen(
        "127.0.0.1", 0, server_factory=_Open, process_factory=handler, encoding=None, **options
    )
    try:
        yield server.sockets[0].getsockname()[1]
    finally:
        server.close()
        await server.wait_closed()


@contextlib.asynccontextmanager
async def _store(port: int, **fields: object) -> AsyncIterator[SSHSubprocessStore]:
    spec = SSHSubprocessStoreSpec.model_validate(
        {
            "store_id": "builder",
            "host": "127.0.0.1",
            "port": port,
            "username": "pynixd",
            "monitor": False,
            "known_hosts": "accept-any",
            **fields,
        }
    )
    store = SSHSubprocessStore(spec)
    async with store._background.running():
        try:
            yield store
        finally:
            await store.close_ssh()


async def test_compression_is_a_wish() -> None:
    """`ssh -C` connects to a server with compression off."""
    async with _builder(compression_algs=["none"]) as port, _store(port, compress=True) as store:
        await store.ensure_ssh()


async def test_a_first_dial_takes_the_plain_key_of_a_host_with_a_certificate(known_hosts: Path) -> None:
    authority, host_key = asyncssh.generate_private_key("ssh-ed25519"), asyncssh.generate_private_key("ssh-ed25519")
    certificate = authority.generate_host_certificate(host_key, "builder", principals=["127.0.0.1"])
    async with _builder(server_host_keys=[(host_key, certificate)]) as port:
        async with _store(port, known_hosts=[]) as store:
            await store.ensure_ssh()
        assert host_key.export_public_key().decode().split()[1] in known_hosts.read_text()
        async with _store(port, known_hosts=[]) as store:
            await store.ensure_ssh()


async def test_a_listed_authority_still_proves_a_certificate(tmp_path: Path, known_hosts: Path) -> None:
    authority, host_key = asyncssh.generate_private_key("ssh-ed25519"), asyncssh.generate_private_key("ssh-ed25519")
    certificate = authority.generate_host_certificate(host_key, "builder", principals=["127.0.0.1"])
    listed = tmp_path / "listed"
    listed.write_text(f"@cert-authority * {authority.export_public_key().decode()}")
    async with (
        _builder(server_host_keys=[(host_key, certificate)]) as port,
        _store(port, known_hosts=[str(listed)]) as store,
    ):
        await store.ensure_ssh()
    assert not known_hosts.exists()


async def test_a_late_failure_leaves_the_connection_that_replaced_its_own() -> None:
    async with _builder() as port, _store(port) as store:
        first = await store.ensure_ssh()
        waiting, late = anyio.Event(), anyio.Event()

        async def fail_late(conn: asyncssh.SSHClientConnection) -> object:
            if conn is not first:
                return await conn.create_process("x", encoding=None)
            waiting.set()
            await late.wait()
            raise asyncssh.ConnectionLost("the first connection")

        async def fail_now(conn: asyncssh.SSHClientConnection) -> asyncssh.SSHClientProcess[bytes]:
            if conn is first:
                raise asyncssh.ConnectionLost("the first connection")
            return await conn.create_process("x", encoding=None)

        async def open_late() -> None:
            await store.open_channel(fail_late)

        async with anyio.create_task_group() as tg:
            tg.start_soon(open_late)
            await waiting.wait()
            build = await store.open_channel(fail_now)
            second = store.conn
            late.set()
        assert store.conn is second
        assert not build.is_closing()


async def test_a_cancelled_handshake_ends_the_remote_daemon() -> None:
    started, ended = anyio.Event(), anyio.Event()

    async def silent(process: asyncssh.SSHServerProcess[bytes]) -> None:
        started.set()
        await _until_eof(process)
        ended.set()

    async with _builder(silent) as port, _store(port) as store:
        async with anyio.create_task_group() as tg:
            tg.start_soon(store.create_conn)
            await started.wait()
            tg.cancel_scope.cancel()
        with anyio.fail_after(10):
            await ended.wait()


async def test_the_error_carries_what_the_remote_command_said() -> None:
    async def missing(process: asyncssh.SSHServerProcess[bytes]) -> None:
        process.stderr.write(b"sh: nix-daemon: command not found\n")
        process.exit(127)

    async with _builder(missing) as port, _store(port) as store:
        with pytest.raises(ConnectionError, match="nix-daemon: command not found"):
            await store.create_conn()


async def test_much_stderr_does_not_stop_the_daemon() -> None:
    said = anyio.Event()

    async def noisy(process: asyncssh.SSHServerProcess[bytes]) -> None:
        for _ in range(48):
            process.stderr.write(b"w" * 65536)
            await process.stderr.drain()
        said.set()
        process.exit(1)

    async with _builder(noisy) as port, _store(port) as store:
        with pytest.raises(ConnectionError, match=r"w{4096}$"), anyio.fail_after(20):
            await store.create_conn()
        assert said.is_set()


async def test_monitoring_follows_the_connection() -> None:
    """The poller kept the closed connection, and every later sample was empty."""
    async with _builder(sftp_factory=True) as port, _store(port, monitor=True) as store:
        store.pressure_settings = store.pressure_settings.model_copy(update={"agent": False})
        await store.ensure_ssh()
        first = store.monitor
        assert first is not None
        store.invalidate_ssh()
        assert store.monitor is None
        fresh = anyio.Event()
        store.sample_listeners.add(lambda health: fresh.set() if health.meminfo is not None else None)
        await store.ensure_ssh()
        assert store.monitor is not first
        with anyio.fail_after(20):
            await fresh.wait()


@pytest.mark.parametrize("field", ["client_keys", "host_public_key", "ssh_config"])
async def test_a_file_asyncssh_cannot_read_fails_as_a_connection(tmp_path: Path, field: str) -> None:
    """asyncssh raises a `ValueError`, which no caller takes for a transport error, and no backoff followed."""
    bad = tmp_path / "bad"
    bad.write_text("Port twentytwo\n")
    async with (
        _builder() as port,
        _store(port, **{field: str(bad) if field == "host_public_key" else [str(bad)]}) as store,
    ):
        with pytest.raises(ConnectionError, match=r"127\.0\.0\.1"):
            await store.ensure_ssh()
        assert store.last_failure > 0
