"""An SSH connection with no session left gets a second one beside it, and the builds on it go on.

``sshd`` refuses each session past its ``MaxSessions`` and keeps the connection. ``docs/design/liveness.md``, part L.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, cast

import anyio
import asyncssh
import pytest

from nix_daemon_protocol.ids import StoreId
from pynixd.config import SSHSocketStoreSpec, SSHSubprocessStoreSpec
from pynixd.store.ssh import SSHSocketStore, SSHSubprocessStore

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

SESSIONS = 2


class _Login(asyncssh.SSHServer):
    """``sshd`` with ``MaxSessions 2``."""

    def __init__(self) -> None:
        self.open = 0
        self.closed = False
        self.refuses_all = False

    def begin_auth(self, username: str) -> bool:
        del username
        return False

    def connection_lost(self, exc: Exception | None) -> None:
        del exc
        self.closed = True

    def session_requested(self) -> asyncssh.SSHServerSession[bytes] | bool:
        if self.refuses_all or self.open == SESSIONS:
            return False
        self.open += 1
        return asyncssh.SSHServerProcess(self._echo, None, 3, allow_scp=False)

    async def _echo(self, process: asyncssh.SSHServerProcess[bytes]) -> None:
        try:
            async for line in process.stdin:
                process.stdout.write(line)
        finally:
            self.open -= 1
        process.exit(0)


class _Remote:
    def __init__(self) -> None:
        self.logins: list[_Login] = []
        self.port = 0
        self.refuses_all = False

    def login(self) -> _Login:
        self.logins.append(_Login())
        self.logins[-1].refuses_all = self.refuses_all
        return self.logins[-1]


@pytest.fixture
async def remote() -> AsyncIterator[_Remote]:
    remote = _Remote()
    server = await asyncssh.create_server(
        remote.login, "127.0.0.1", 0, server_host_keys=[asyncssh.generate_private_key("ssh-ed25519")], encoding=None
    )
    remote.port = server.sockets[0].getsockname()[1]
    try:
        yield remote
    finally:
        server.close()
        await server.wait_closed()


@pytest.fixture
async def store(remote: _Remote) -> AsyncIterator[SSHSubprocessStore]:
    spec = SSHSubprocessStoreSpec(
        store_id=StoreId("builder"), host="127.0.0.1", port=remote.port, monitor=False, known_hosts="accept-any"
    )
    store = SSHSubprocessStore(spec)
    try:
        yield store
    finally:
        await store.close_ssh()


async def _session(store: SSHSubprocessStore) -> asyncssh.SSHClientProcess[bytes]:
    """A session as `create_conn` opens one."""

    async def spawn(conn: asyncssh.SSHClientConnection) -> asyncssh.SSHClientProcess[bytes]:
        process: asyncssh.SSHClientProcess[bytes] = await conn.create_process("build", encoding=None)
        store.track_process(process)
        return process

    return await store.open_channel(spawn)


async def _answers(process: asyncssh.SSHClientProcess[bytes]) -> bool:
    process.stdin.write(b"still here\n")
    return await process.stdout.readline() == b"still here\n"


async def test_one_session_too_many_goes_on_another_connection(remote: _Remote, store: SSHSubprocessStore) -> None:
    running = [await _session(store) for _ in range(SESSIONS)]

    more = [await _session(store) for _ in range(SESSIONS)]

    assert [login.open for login in remote.logins] == [SESSIONS, SESSIONS]
    assert [await _answers(process) for process in [*running, *more]] == [True] * 4, "the builds went on"


async def test_callers_that_waited_for_one_login_together_all_get_a_session(
    remote: _Remote, store: SSHSubprocessStore
) -> None:
    came: list[asyncssh.SSHClientProcess[bytes]] = []

    async def session() -> None:
        came.append(await _session(store))

    async with anyio.create_task_group() as tg:
        for _ in range(SESSIONS * 4):
            tg.start_soon(session)

    assert [await _answers(process) for process in came] == [True] * SESSIONS * 4
    assert [login.open for login in remote.logins] == [SESSIONS] * 4


async def test_a_full_connection_closes_after_its_last_session(remote: _Remote, store: SSHSubprocessStore) -> None:
    async with store._background.running():
        running = [await _session(store) for _ in range(SESSIONS)]
        full = store.conn
        assert full is not None
        later = await _session(store)
        running[0].close()

        await running[0].wait_closed()
        await anyio.wait_all_tasks_blocked()
        assert not full.is_closed()
        assert await _answers(running[1])

        running[1].close()
        with anyio.fail_after(5):
            await full.wait_closed()
        assert await _answers(later)
        assert len(remote.logins) == 2


async def test_a_session_that_opens_while_the_connection_retires_is_not_cut(
    remote: _Remote, store: SSHSubprocessStore
) -> None:
    """It holds no place in the list of sessions until it is open."""
    asked, go = anyio.Event(), anyio.Event()
    late: list[asyncssh.SSHClientProcess[bytes]] = []

    async def slow(conn: asyncssh.SSHClientConnection) -> asyncssh.SSHClientProcess[bytes]:
        asked.set()
        await go.wait()
        process: asyncssh.SSHClientProcess[bytes] = await conn.create_process("build", encoding=None)
        store.track_process(process)
        return process

    async def opens() -> None:
        late.append(await store.open_channel(slow))

    async with store._background.running(), anyio.create_task_group() as tg:
        tg.start_soon(opens)
        await asked.wait()
        full = store.conn
        assert full is not None
        store.retire_ssh(full)
        await anyio.wait_all_tasks_blocked()
        go.set()
        with anyio.fail_after(5):
            while not late:  # noqa: ASYNC110 -- the open runs in the store's own group
                await anyio.sleep(0.01)
        await anyio.wait_all_tasks_blocked()
        assert await _answers(late[0])
        assert len(remote.logins) == 1

        late[0].close()
        with anyio.fail_after(5):
            await full.wait_closed()


async def test_a_server_that_refuses_an_old_login_gets_a_new_one(remote: _Remote, store: SSHSubprocessStore) -> None:
    await _session(store)
    remote.logins[0].refuses_all = True

    process = await _session(store)

    assert len(remote.logins) == 2
    assert await _answers(process)


async def test_a_server_that_refuses_every_login_fails_the_caller(remote: _Remote, store: SSHSubprocessStore) -> None:
    running = await _session(store)
    remote.refuses_all = True
    remote.logins[0].refuses_all = True

    with pytest.raises(asyncssh.ChannelOpenError):
        await _session(store)

    assert len(remote.logins) == 2
    assert await _answers(running)


async def test_a_server_that_refuses_everything_keeps_no_login_open(remote: _Remote, store: SSHSubprocessStore) -> None:
    remote.refuses_all = True
    async with store._background.running():
        for _ in range(3):
            with pytest.raises(asyncssh.ChannelOpenError):
                await _session(store)
            assert store.conn is None
        with anyio.fail_after(5):
            while any(not login.closed for login in remote.logins):  # noqa: ASYNC110 -- the server's side has no event
                await anyio.sleep(0.01)
    assert len(remote.logins) == 3


async def test_the_store_closes_a_full_connection_with_the_rest(store: SSHSubprocessStore) -> None:
    for _ in range(SESSIONS):
        await _session(store)
    full = store.conn
    assert full is not None
    await _session(store)

    await store.close_ssh()

    with anyio.fail_after(5):
        await full.wait_closed()


async def test_a_connection_that_ended_is_replaced(remote: _Remote, store: SSHSubprocessStore) -> None:
    await _session(store)
    assert store.conn is not None
    store.conn.abort()

    process = await _session(store)

    assert len(remote.logins) == 2
    assert await _answers(process)


async def test_a_connection_that_failed_closes_at_once(remote: _Remote, store: SSHSubprocessStore) -> None:
    """asyncssh says that a connection ended with the class of a refusal, and the sessions on it may not know yet."""
    await _session(store)
    ended = store.conn
    assert ended is not None

    async def fails(conn: asyncssh.SSHClientConnection) -> bool:
        if conn is ended:
            raise asyncssh.ChannelOpenError(asyncssh.OPEN_CONNECT_FAILED, "SSH connection closed")
        return True

    assert await store.open_channel(fails)

    with anyio.fail_after(5):
        await ended.wait_closed()
    assert len(remote.logins) == 2


def test_a_tunnel_to_a_socket_is_never_full() -> None:
    """A refusal there says that the daemon's socket is gone."""
    store = SSHSocketStore(SSHSocketStoreSpec(store_id=StoreId("builder"), host="builder", monitor=False))
    conn = cast("asyncssh.SSHClientConnection", object())
    store._opening[conn] = 1
    assert not store.carries_others(conn)
