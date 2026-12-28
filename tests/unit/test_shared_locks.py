"""Shared path locks: two processes on one store database take turns (nixidae/nixidae#2154).

Two :class:`SharedLocks` on one database stand for two processes: each has its own connection, or its own open
file, which is what the lock belongs to. A wait across them has no event to sync on, so "still waits" is a bounded
wait that the holder outlasts.
"""

from __future__ import annotations

import os
import threading
from typing import TYPE_CHECKING, Any

import anyio
import anyio.to_thread
import psycopg
import pytest

from pynixd_store import postgres_locks, shared_locks
from pynixd_store.background import Background
from pynixd_store.database import DatabaseError, SharedLockLost
from pynixd_store.postgres_locks import PostgresSharedLocks
from pynixd_store.shared_locks import FileSharedLocks

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Callable
    from pathlib import Path

    from pynixd_store.shared_locks import SharedLocks

KEY = "/nix/store/00000000000000000000000000000001-locked"
OTHER = "/nix/store/00000000000000000000000000000002-other"
STILL_WAITS = 0.5
"""How long a waiter must stay out while another process holds its key."""
ENTERS = 5.0
"""How long a waiter may take to enter once the key is free: far below :data:`postgres_locks.RETRY_SECONDS`."""

type Make = Callable[[], SharedLocks]


@pytest.fixture(params=["sqlite", "postgres"])
async def make(request: pytest.FixtureRequest, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[Make]:
    """Makes the shared locks of one more process on one database, started; each closes at the end."""
    # A waiter that enters within ENTERS was woken, not retried.
    monkeypatch.setattr(postgres_locks, "RETRY_SECONDS", 60.0)
    made: list[SharedLocks] = []
    conninfo = request.getfixturevalue("postgres_conninfo") if request.param == "postgres" else ""
    background = Background("test")
    async with background.running():

        def new() -> SharedLocks:
            locks: SharedLocks = (
                PostgresSharedLocks(conninfo) if conninfo else FileSharedLocks(tmp_path / "bucket.locks")
            )
            locks.start(background)
            made.append(locks)
            return locks

        try:
            yield new
        finally:
            for locks in made:
                await locks.close()


async def _holding(locks: SharedLocks, key: str, entered: anyio.Event, release: anyio.Event) -> None:
    async with locks.hold(key):
        entered.set()
        await release.wait()


async def _stays_out(locks: SharedLocks, key: str) -> bool:
    """Whether *locks* stays out of *key* for :data:`STILL_WAITS`."""
    with anyio.move_on_after(STILL_WAITS):
        async with locks.hold(key):
            return False
    return True


async def test_a_second_process_waits_for_the_holder(make: Make) -> None:
    first, second = make(), make()
    entered, release, second_in = anyio.Event(), anyio.Event(), anyio.Event()
    async with anyio.create_task_group() as tg:
        tg.start_soon(_holding, first, KEY, entered, release)
        await entered.wait()
        assert await _stays_out(second, KEY)
        tg.start_soon(_holding, second, KEY, second_in, anyio.Event())
        release.set()
        with anyio.fail_after(ENTERS):
            await second_in.wait()
        tg.cancel_scope.cancel()


async def test_another_key_does_not_wait(make: Make) -> None:
    first, second = make(), make()
    async with first.hold(KEY):
        with anyio.fail_after(ENTERS):
            async with second.hold(OTHER):
                pass


async def test_a_cancelled_wait_takes_nothing(make: Make) -> None:
    first, second, third = make(), make(), make()
    entered, release = anyio.Event(), anyio.Event()
    async with anyio.create_task_group() as tg:
        tg.start_soon(_holding, first, KEY, entered, release)
        await entered.wait()
        assert await _stays_out(second, KEY)
        release.set()
    with anyio.fail_after(ENTERS):
        async with third.hold(KEY):
            pass


async def test_a_closed_holder_frees_its_locks(make: Make, monkeypatch: pytest.MonkeyPatch) -> None:
    """A process that dies closes its connection or its file: a waiter enters at its next try.

    The end of a PostgreSQL session wakes nobody, and it comes after the client's close returns, so a waiter that tried
    in between enters by its retry alone.
    """
    monkeypatch.setattr(postgres_locks, "RETRY_SECONDS", 0.1)
    first, second = make(), make()
    entered = anyio.Event()
    async with anyio.create_task_group() as tg:
        tg.start_soon(_holding, first, KEY, entered, anyio.Event())
        await entered.wait()
        assert await _stays_out(second, KEY)
        waiter = anyio.Event()
        tg.start_soon(_holding, second, KEY, waiter, anyio.Event())
        await anyio.wait_all_tasks_blocked()
        await first.close()
        with anyio.fail_after(postgres_locks.PING_SECONDS - 1):
            await waiter.wait()
        tg.cancel_scope.cancel()


async def test_two_keys_on_one_byte_stay_exclusive_across_processes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An OFD lock is the open file's: the first key's release must not free the byte the second key still holds."""
    monkeypatch.setattr(shared_locks, "byte_of", lambda _key: 7)
    first, second = FileSharedLocks(tmp_path / "bucket.locks"), FileSharedLocks(tmp_path / "bucket.locks")
    try:
        async with first.hold(KEY):
            async with first.hold(OTHER):
                assert await _stays_out(second, KEY)
            assert await _stays_out(second, OTHER)
        with anyio.fail_after(ENTERS):
            async with second.hold(KEY):
                pass
    finally:
        await first.close()
        await second.close()


@pytest.fixture
async def listening(
    postgres_conninfo: str, monkeypatch: pytest.MonkeyPatch
) -> AsyncIterator[tuple[PostgresSharedLocks, anyio.Event]]:
    """Locks whose listener is up, and an event its next wake sets. The listener pings the lock connection often."""
    monkeypatch.setattr(postgres_locks, "PING_SECONDS", 0.1)
    locks = PostgresSharedLocks(postgres_conninfo)
    heard = anyio.Event()
    woken = locks._woken  # noqa: SLF001 -- the test counts the wakes

    def counted() -> None:
        woken()
        heard.set()

    locks._woken = counted  # type: ignore[method-assign]  # noqa: SLF001 -- the test counts the wakes
    background = Background("test")
    async with background.running():
        locks.start(background)
        with anyio.fail_after(ENTERS):
            await heard.wait()
        yield locks, heard
        await locks.close()


async def test_a_release_between_the_try_and_the_wait_wakes_the_waiter(
    postgres_conninfo: str, listening: tuple[PostgresSharedLocks, anyio.Event], monkeypatch: pytest.MonkeyPatch
) -> None:
    """The waiter takes its event before the try, so the ``NOTIFY`` of a release just after the try is not lost."""
    monkeypatch.setattr(postgres_locks, "RETRY_SECONDS", 60.0)
    second, _ = listening
    first = PostgresSharedLocks(postgres_conninfo)
    entered, release, left = anyio.Event(), anyio.Event(), anyio.Event()
    ask = second._ask  # noqa: SLF001 -- the release goes between the try and the wait

    async def holding() -> None:
        await _holding(first, KEY, entered, release)
        left.set()

    async def ask_then_release(sql: str, key: str) -> tuple[bool, psycopg.AsyncConnection]:
        answer = await ask(sql, key)
        if sql == postgres_locks._TRY and not answer[0] and not release.is_set():  # noqa: SLF001 -- as above
            heard = anyio.Event()
            woken = second._woken  # noqa: SLF001 -- as above

            def counted() -> None:
                woken()
                heard.set()

            second._woken = counted  # type: ignore[method-assign]  # noqa: SLF001 -- as above
            release.set()
            await left.wait()
            await heard.wait()
        return answer

    second._ask = ask_then_release  # type: ignore[method-assign]  # noqa: SLF001 -- as above
    try:
        async with anyio.create_task_group() as tg:
            tg.start_soon(holding)
            await entered.wait()
            with anyio.fail_after(ENTERS):
                async with second.hold(KEY):
                    pass
    finally:
        await first.close()


async def test_a_lost_lock_connection_cancels_the_holder(
    postgres_conninfo: str, listening: tuple[PostgresSharedLocks, anyio.Event]
) -> None:
    """The server ends the session, so another process can take the key: the body that held it must stop."""
    first, _ = listening
    second = PostgresSharedLocks(postgres_conninfo)
    try:
        with pytest.raises(SharedLockLost), anyio.fail_after(ENTERS + postgres_locks.ANSWER_SECONDS):
            async with first.hold(KEY):
                conn = first._conn  # noqa: SLF001 -- the test ends this session from outside
                assert conn is not None
                async with await psycopg.AsyncConnection.connect(postgres_conninfo, autocommit=True) as admin:
                    await admin.execute("SELECT pg_terminate_backend(%s)", (conn.info.backend_pid,))
                await anyio.sleep_forever()
        with anyio.fail_after(ENTERS):
            async with second.hold(KEY):
                pass
        # The next hold opens a new connection.
        with anyio.fail_after(ENTERS):
            async with first.hold(KEY):
                pass
    finally:
        await second.close()


SLOW_TRY = "SELECT pg_try_advisory_lock(hashtextextended(%s, 0)), pg_sleep(0.4)"
"""The server takes the lock, then answers late: a cancel lands between the two. The real gap is one round trip."""


async def _terminate(conninfo: str, conn: psycopg.AsyncConnection) -> None:
    async with await psycopg.AsyncConnection.connect(conninfo, autocommit=True) as admin:
        await admin.execute("SELECT pg_terminate_backend(%s)", (conn.info.backend_pid,))


async def test_a_cancelled_try_harms_no_other_holder(postgres_conninfo: str, monkeypatch: pytest.MonkeyPatch) -> None:
    """A cancelled statement left the connection busy: the next one failed, and every holder of the process was lost.

    Found by review (nixidae/nixidae#2154).
    """
    locks = PostgresSharedLocks(postgres_conninfo)
    try:
        async with locks.hold(KEY):
            monkeypatch.setattr(postgres_locks, "_TRY", SLOW_TRY)
            with anyio.move_on_after(0.1):
                async with locks.hold(OTHER):
                    pass
            monkeypatch.undo()
            async with locks.hold(OTHER + "-third"):
                pass
    finally:
        await locks.close()


async def test_a_try_cancelled_after_the_server_locked_leaves_no_lock(
    postgres_conninfo: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A session advisory lock outlives a cancelled statement: the hold must read the answer and release it."""
    first, second = PostgresSharedLocks(postgres_conninfo), PostgresSharedLocks(postgres_conninfo)
    try:
        monkeypatch.setattr(postgres_locks, "_TRY", SLOW_TRY)
        with anyio.move_on_after(0.1):
            async with first.hold(KEY):
                pass
        monkeypatch.undo()
        with anyio.fail_after(ENTERS):
            async with second.hold(KEY):
                pass
    finally:
        await first.close()
        await second.close()


async def test_an_idle_connection_the_server_ended_fails_no_hold(postgres_conninfo: str) -> None:
    """Nothing pings a connection no body holds a lock on: a server restart must not fail the next add."""
    locks = PostgresSharedLocks(postgres_conninfo)
    try:
        async with locks.hold(KEY):
            conn = locks._conn  # noqa: SLF001 -- the test ends this session from outside
        assert conn is not None
        await _terminate(postgres_conninfo, conn)
        async with locks.hold(KEY):
            pass
    finally:
        await locks.close()


async def test_the_ping_runs_while_the_listener_cannot_connect(
    postgres_conninfo: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The ping was a step of the listener's loop, which a refused connect skipped."""
    monkeypatch.setattr(postgres_locks, "PING_SECONDS", 0.1)
    monkeypatch.setattr(postgres_locks, "RECONNECT_SECONDS", 0.1)
    locks = PostgresSharedLocks(postgres_conninfo)
    background = Background("test")
    async with background.running():
        try:
            with pytest.raises(SharedLockLost), anyio.fail_after(ENTERS):
                async with locks.hold(KEY):
                    conn = locks._conn  # noqa: SLF001 -- the test ends this session from outside
                    assert conn is not None
                    await _terminate(postgres_conninfo, conn)

                    async def refused(*_args: object, **_kwargs: object) -> None:
                        raise psycopg.OperationalError("connection slots are full")

                    monkeypatch.setattr(psycopg.AsyncConnection, "connect", refused)
                    locks.start(background)
                    await anyio.sleep_forever()
        finally:
            monkeypatch.undo()
            await locks.close()


async def test_a_file_waiter_takes_nothing_after_close(tmp_path: Path) -> None:
    """The waiter kept the closed descriptor's number, which the next open file got, and locked that file."""
    first, second = FileSharedLocks(tmp_path / "bucket.locks"), FileSharedLocks(tmp_path / "bucket.locks")
    entered = anyio.Event()
    waiting = anyio.Event()

    async def wait() -> None:
        with pytest.raises(DatabaseError):
            async with second.hold(KEY):
                entered.set()
        waiting.set()

    try:
        async with first.hold(KEY), anyio.create_task_group() as tg:
            tg.start_soon(wait)
            # The waiter polls `fcntl`, which no event reports: a few of its polls.
            await anyio.sleep(0.2)
            stale = second._fd  # noqa: SLF001 -- the number the waiter holds
            assert stale is not None
            await second.close()
            unrelated = os.open(tmp_path / "unrelated", os.O_RDWR | os.O_CREAT)
            if unrelated != stale:
                os.dup2(unrelated, stale)
            with anyio.fail_after(ENTERS):
                await waiting.wait()
            os.close(stale)
            if unrelated != stale:
                os.close(unrelated)
        assert not entered.is_set()
    finally:
        await first.close()


async def test_a_file_hold_after_close_is_refused(tmp_path: Path) -> None:
    locks = FileSharedLocks(tmp_path / "bucket.locks")
    async with locks.hold(KEY):
        assert await locks.holds(KEY)
    await locks.close()
    with pytest.raises(DatabaseError):
        async with locks.hold(KEY):
            pass
    assert not await locks.holds(KEY)


async def test_a_close_while_the_file_opens_refuses_the_hold(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A close that comes while a thread opens the file: the hold kept the new descriptor once. By review."""
    locks = FileSharedLocks(tmp_path / "bucket.locks")
    opening = threading.Event()
    go_on = threading.Event()
    real_open = os.open

    def slow_open(*args: Any, **kwargs: Any) -> int:  # noqa: ANN401 -- os.open's own arguments
        opening.set()
        go_on.wait(10)
        return real_open(*args, **kwargs)

    monkeypatch.setattr(os, "open", slow_open)
    refused: list[BaseException] = []

    async def hold() -> None:
        try:
            async with locks.hold(KEY):
                pass
        except DatabaseError as error:
            refused.append(error)

    async with anyio.create_task_group() as group:
        group.start_soon(hold)
        await anyio.to_thread.run_sync(opening.wait, 10)
        group.start_soon(locks.close)
        await anyio.wait_all_tasks_blocked()
        go_on.set()
    assert refused
    assert locks._fd is None  # noqa: SLF001 -- no descriptor stays open
