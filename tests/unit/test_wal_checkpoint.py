"""A full WAL is copied beside its writers and readers, and SQLite starts it again (nixidae/nixidae#2364)."""

from __future__ import annotations

import errno
import sqlite3
import subprocess
import sys
import threading
import time
from contextlib import closing
from typing import TYPE_CHECKING

import aiosqlite
import anyio
import pytest
from structlog.testing import capture_logs

from pynixd_store import sqlite_db, wal_checkpoint
from pynixd_store.background import Background
from pynixd_store.db_slots import DatabaseSlots
from pynixd_store.local_store_db import LocalStoreDB
from pynixd_store.wal_checkpoint import FALLBACK_PAGES, WalCheckpointer, WalState

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Callable
    from pathlib import Path

pytestmark = pytest.mark.anyio

FULL = 200
NIX_PAGES = 40_000


class Log:
    """One database with a WAL, a writer, and a connection that looks from outside."""

    def __init__(self, path: Path) -> None:
        self.path = path
        self.writer = self.connect()
        self.writer.execute("PRAGMA journal_mode = WAL")
        self.writer.execute("PRAGMA wal_autocheckpoint = 0")
        self.writer.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, x BLOB)")

    def connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.path, isolation_level=None, check_same_thread=False, timeout=5)
        # A sync at each commit made the tests eight times as long.
        conn.execute("PRAGMA synchronous = OFF")
        return conn

    def write(self, rows: int = 1) -> None:
        for _ in range(rows):
            self.writer.execute("INSERT INTO t (x) VALUES (randomblob(3500))")

    def pages(self) -> int:
        with closing(self.connect()) as other:
            return int(other.execute("PRAGMA wal_checkpoint(NOOP)").fetchone()[1])

    def reader(self) -> sqlite3.Connection:
        """A connection that reads the state of now until it is closed."""
        conn = self.connect()
        conn.execute("BEGIN")
        conn.execute("SELECT count(*) FROM t").fetchone()
        return conn


@pytest.fixture
def wal(tmp_path: Path) -> Log:
    return Log(tmp_path / "db.sqlite")


@pytest.fixture
async def own(wal: Log) -> AsyncIterator[aiosqlite.Connection]:
    async with aiosqlite.connect(wal.path, isolation_level=None) as conn:
        await conn.execute(f"PRAGMA busy_timeout = {wal_checkpoint._LOCK_MS}")
        yield conn


def _keeper(wal: Log, synchronous: str | None = "NORMAL") -> WalCheckpointer:
    return WalCheckpointer(wal.path, full_pages=FULL, synchronous=synchronous, writers=DatabaseSlots(wal.path, 1))


def _after(monkeypatch: pytest.MonkeyPatch, mode: str, act: Callable[[], None]) -> list[str]:
    """Run *act* after each checkpoint of *mode*; the names of all checkpoints and syncs, in their order."""
    seen: list[str] = []
    checkpoint, sync = wal_checkpoint._checkpoint, wal_checkpoint._sync

    async def told(conn: aiosqlite.Connection, asked: str) -> wal_checkpoint._Answer:
        answer = await checkpoint(conn, asked)
        seen.append(asked)
        if asked == mode:
            act()
        return answer

    def synced(path: Path) -> None:
        seen.append("sync")
        sync(path)

    monkeypatch.setattr(wal_checkpoint, "_checkpoint", told)
    monkeypatch.setattr(wal_checkpoint, "_sync", synced)
    return seen


async def test_a_wal_that_is_not_full_is_left_alone(
    wal: Log, own: aiosqlite.Connection, monkeypatch: pytest.MonkeyPatch
) -> None:
    seen = _after(monkeypatch, "NOOP", lambda: None)
    wal.write(FULL // 4)

    assert await _keeper(wal).look(own) is WalState.NOT_FULL
    assert seen == ["NOOP"]


async def test_the_wal_starts_again_beside_a_steady_writer(
    wal: Log, own: aiosqlite.Connection, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The writer adds pages during each copy, so no copy leaves the WAL empty, and SQLite syncs after none of them."""

    def write_beside() -> None:
        wal.write()

    seen = _after(monkeypatch, "PASSIVE", write_beside)
    wal.write(2 * FULL)

    assert await _keeper(wal).look(own) is WalState.STARTED_AGAIN
    wal.write()
    assert wal.pages() < 10
    # What the copies wrote is on the disk before the last step takes the lock.
    assert seen == ["NOOP", *["PASSIVE", "sync"] * 3, "PASSIVE", "RESTART"]


async def test_a_slow_sync_is_not_taken_for_an_old_reader(
    wal: Log, own: aiosqlite.Connection, monkeypatch: pytest.MonkeyPatch
) -> None:
    """2 s of sync on a busy disk let 1,000 pages in, with no reader at all."""
    monkeypatch.setattr(wal_checkpoint, "_LAST_PAGES", 10)
    monkeypatch.setattr(wal_checkpoint, "_sync", lambda _path: wal.write(20))
    wal.write(2 * FULL)

    assert await _keeper(wal).look(own) is WalState.STARTED_AGAIN


async def test_the_connection_stays_after_a_failed_sync(wal: Log, monkeypatch: pytest.MonkeyPatch) -> None:
    """Linux tells a failed write only to the descriptors that are open, so SQLite must keep its own."""
    asked: list[aiosqlite.Connection] = []
    look = WalCheckpointer.look
    twice = anyio.Event()

    async def told(self: WalCheckpointer, conn: aiosqlite.Connection) -> WalState:
        asked.append(conn)
        if len(asked) == 2:
            assert not self.works
            twice.set()
        return await look(self, conn)

    def fail(path: Path) -> None:
        raise OSError(errno.EIO, "the disk failed", str(path))

    monkeypatch.setattr(wal_checkpoint, "POLL_S", 0.01)
    monkeypatch.setattr(WalCheckpointer, "look", told)
    monkeypatch.setattr(wal_checkpoint, "_sync", fail)
    wal.write(2 * FULL)
    with capture_logs() as logs, anyio.fail_after(20):
        async with anyio.create_task_group() as group:
            group.start_soon(_keeper(wal).run)
            await twice.wait()
            group.cancel_scope.cancel()

    assert asked[0] is asked[1]
    assert [line["event"] for line in logs if line["log_level"] == "warning"] == ["db_checkpoint_loop_failed"]


async def test_the_sync_keeps_no_writer_out(
    wal: Log, own: aiosqlite.Connection, monkeypatch: pytest.MonkeyPatch
) -> None:
    written: list[bool] = []

    def write_beside(path: Path) -> None:
        del path
        with closing(sqlite3.connect(wal.path, isolation_level=None, timeout=0)) as other:
            other.execute("INSERT INTO t (x) VALUES (1)")
        written.append(True)

    monkeypatch.setattr(wal_checkpoint, "_sync", write_beside)
    wal.write(2 * FULL)

    assert await _keeper(wal).look(own) is WalState.STARTED_AGAIN
    assert len(written) == 3


async def test_a_store_that_does_not_sync_its_commits_syncs_no_copy(
    wal: Log, own: aiosqlite.Connection, monkeypatch: pytest.MonkeyPatch
) -> None:
    seen = _after(monkeypatch, "RESTART", lambda: None)
    wal.write(2 * FULL)

    assert await _keeper(wal, synchronous="OFF").look(own) is WalState.STARTED_AGAIN
    assert "sync" not in seen


async def test_the_wal_starts_again_beside_short_readers(
    wal: Log, own: aiosqlite.Connection, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Each read began before the newest commit, so the last copy leaves pages behind. The last step waits for it."""
    readers: list[threading.Timer] = []

    def read_beside() -> None:
        reader = wal.reader()
        wal.write()
        readers.append(threading.Timer(0.03, reader.close))
        readers[-1].start()

    _after(monkeypatch, "PASSIVE", read_beside)
    wal.write(2 * FULL)

    assert await _keeper(wal).look(own) is WalState.STARTED_AGAIN
    wal.write()
    assert wal.pages() < 10
    for reader in readers:
        reader.join()


async def test_the_size_stays_bounded_beside_busy_readers_and_a_writer(wal: Log, own: aiosqlite.Connection) -> None:
    """No planned moment: threads that overlap at all times. Without the last step the WAL only grew."""
    stop = threading.Event()

    def read() -> None:
        while not stop.is_set():
            with closing(wal.reader()):
                time.sleep(0.004)

    def write() -> None:
        while not stop.is_set():
            wal.write()
            time.sleep(0.001)

    threads = [threading.Thread(target=read) for _ in range(6)] + [threading.Thread(target=write)]
    for thread in threads:
        thread.start()
    keeper, again = _keeper(wal, synchronous="OFF"), 0
    try:
        # Twice, so a whole WAL is written in between. The limit is for a machine under load.
        with anyio.fail_after(60):
            while again < 2:
                again += await keeper.look(own) is WalState.STARTED_AGAIN
                await anyio.sleep(0.02)
    finally:
        stop.set()
        for thread in threads:
            await anyio.to_thread.run_sync(thread.join, None)


async def test_an_old_reader_costs_no_writer_a_wait(
    wal: Log, own: aiosqlite.Connection, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A collection's plan reads one state for tens of seconds. The last step could copy nothing beside it."""
    monkeypatch.setattr(wal_checkpoint, "_LAST_PAGES", 10)
    seen = _after(monkeypatch, "RESTART", lambda: None)
    with closing(wal.reader()), capture_logs() as logs:
        wal.write(3 * FULL)
        keeper = _keeper(wal)
        assert await keeper.look(own) is WalState.BLOCKED
        assert await keeper.look(own) is WalState.BLOCKED
    assert "RESTART" not in seen
    # One line for an operator, not one at each look.
    assert [line["event"] for line in logs] == ["db_wal_grows"]
    assert await _keeper(wal).look(own) is WalState.STARTED_AGAIN


async def test_a_reader_that_stays_blocks_the_last_step_for_a_moment(wal: Log, own: aiosqlite.Connection) -> None:
    wal.write(2 * FULL)
    with closing(wal.reader()):
        began = time.monotonic()
        assert await _keeper(wal).look(own) is WalState.BLOCKED
        assert time.monotonic() - began < 5
        wal.write()


async def test_the_last_step_waits_for_its_turn_among_the_writers(
    wal: Log, own: aiosqlite.Connection, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(wal_checkpoint, "_QUEUE_S", 0.05)
    seen = _after(monkeypatch, "RESTART", lambda: None)
    wal.write(2 * FULL)
    writers = DatabaseSlots(wal.path, 1)
    keeper = WalCheckpointer(wal.path, full_pages=FULL, synchronous="OFF", writers=writers)

    turn = await writers.acquire()
    assert await keeper.look(own) is WalState.BLOCKED
    assert "RESTART" not in seen
    writers.release(turn)
    assert await keeper.look(own) is WalState.STARTED_AGAIN
    assert writers.in_use == 0


async def test_another_checkpoint_is_left_to_its_owner(
    wal: Log, own: aiosqlite.Connection, monkeypatch: pytest.MonkeyPatch
) -> None:
    checkpoint = wal_checkpoint._checkpoint
    modes: list[str] = []

    async def taken(conn: aiosqlite.Connection, mode: str) -> wal_checkpoint._Answer:
        modes.append(mode)
        return await checkpoint(conn, mode) if mode == "NOOP" else wal_checkpoint._Answer(True, -1, -1)

    monkeypatch.setattr(wal_checkpoint, "_checkpoint", taken)
    wal.write(2 * FULL)

    assert await _keeper(wal).look(own) is WalState.TAKEN
    assert modes == ["NOOP", "PASSIVE"]


async def test_a_database_without_a_wal_is_seen_when_it_gets_one(tmp_path: Path) -> None:
    path = tmp_path / "db.sqlite"
    with closing(sqlite3.connect(path, isolation_level=None)) as other:
        other.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, x BLOB)")
        keeper = WalCheckpointer(path, full_pages=FULL, synchronous="OFF", writers=DatabaseSlots(path, 1))
        async with aiosqlite.connect(path, isolation_level=None) as own:
            assert await keeper.look(own) is WalState.ABSENT
            other.execute("PRAGMA journal_mode = WAL")
            assert await keeper.look(own) is WalState.NOT_FULL


async def test_a_sync_leaves_the_locks_of_sqlite(wal: Log) -> None:
    """A POSIX lock goes when its process closes any descriptor of the file. Another process that closes the database can
    then take itself for the last one, which deletes the WAL."""
    wal.write()
    for _ in range(2):
        wal_checkpoint._sync(wal.path)
    # `SHARED_FIRST` and `SHARED_SIZE` of SQLite's `os.h`: every open connection holds it.
    ask = "import fcntl, sys; fcntl.lockf(open(sys.argv[1], 'r+b'), fcntl.LOCK_EX | fcntl.LOCK_NB, 510, 0x40000002)"
    done = await anyio.to_thread.run_sync(
        lambda: subprocess.run([sys.executable, "-c", ask, str(wal.path)], capture_output=True, text=True, check=False)
    )

    assert "BlockingIOError" in done.stderr


async def _interval(db: LocalStoreDB) -> int:
    async with db.connection() as pooled:
        row = await pooled.fetchone("PRAGMA wal_autocheckpoint")
    with db.sync_session(write=True) as own:
        assert own.fetchone("PRAGMA wal_autocheckpoint") == row
    assert row is not None
    return int(row[0])


def _store(wal: Log) -> LocalStoreDB:
    return LocalStoreDB(db_path=wal.path, store_path=wal.path.parent, read_only=False, reference_flush_interval=60.0)


async def test_writers_leave_the_wal_to_a_checkpointer_that_works(wal: Log, monkeypatch: pytest.MonkeyPatch) -> None:
    db = _store(wal)
    looked, fails = anyio.Event(), False
    look = WalCheckpointer.look

    async def told(self: WalCheckpointer, conn: aiosqlite.Connection) -> WalState:
        try:
            if fails:
                raise aiosqlite.OperationalError("disk I/O error")
            return await look(self, conn)
        finally:
            looked.set()

    monkeypatch.setattr(wal_checkpoint, "POLL_S", 0.01)
    monkeypatch.setattr(WalCheckpointer, "look", told)
    assert await _interval(db) == NIX_PAGES
    with capture_logs() as logs, anyio.fail_after(20):
        background = Background("test")
        async with background.running():
            db.start(background)
            for _ in range(2):
                looked = anyio.Event()
                await looked.wait()
            assert await _interval(db) == FALLBACK_PAGES

            fails = True
            for _ in range(5):
                looked = anyio.Event()
                await looked.wait()
            await anyio.wait_all_tasks_blocked()
            assert await _interval(db) == NIX_PAGES

            fails = False
            for _ in range(2):
                looked = anyio.Event()
                await looked.wait()
            assert await _interval(db) == FALLBACK_PAGES
            await db.close()
    failures = [
        line for line in logs if line["event"] == "db_checkpoint_loop_failed" and line["log_level"] == "warning"
    ]
    assert len(failures) == 1


async def test_the_loop_empties_a_full_wal_and_ends_with_its_store(wal: Log, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(wal_checkpoint, "POLL_S", 0.01)
    # On a busy machine this test's own reader can block the last step.
    monkeypatch.setattr(wal_checkpoint, "_BLOCKED_PAUSE_S", 0.01)
    monkeypatch.setattr(sqlite_db, "_AUTOCHECKPOINT_PAGES", FULL)
    db = _store(wal)
    wal.write(2 * FULL)
    with anyio.fail_after(20):
        background = Background("test")
        async with background.running():
            db.start(background)
            while await anyio.to_thread.run_sync(wal.pages) >= FULL:
                await anyio.sleep(0.02)  # SQLite does not say when a checkpoint is over.
                wal.write()
            await db.close()
    for thread in threading.enumerate():
        if "_connection_worker_thread" in thread.name:
            await anyio.to_thread.run_sync(thread.join, 10)
            assert not thread.is_alive(), "the loop left its connection open"


async def test_an_older_sqlite_keeps_the_checkpoint_of_the_writers(wal: Log, monkeypatch: pytest.MonkeyPatch) -> None:
    """It takes NOOP for PASSIVE, and would copy at each look."""
    monkeypatch.setattr(sqlite3, "sqlite_version_info", (3, 50, 4))
    db = _store(wal)
    with anyio.fail_after(20):
        background = Background("test")
        async with background.running():
            db.start(background)
            await anyio.wait_all_tasks_blocked()
            assert await _interval(db) == NIX_PAGES
            await db.close()


@pytest.mark.parametrize("last", ["checkpointer", "cut write"])
async def test_the_last_close_leaves_no_wal(wal: Log, last: str) -> None:
    """Whatever ends last was interrupted, and SQLite copies no WAL at the close of an interrupted connection."""
    background = Background("test")
    async with background.running():
        db = _store(wal)
        if last == "checkpointer":
            db.start(background)
            with anyio.fail_after(20):
                while not (keeper := db.backend._checkpointer) or not keeper.works:  # type: ignore[attr-defined]  # zuban: the backend of this engine
                    await anyio.sleep(0.01)  # It does not say when its connection is open.
            wal.write()
            wal.writer.close()
            await db.close()
        else:
            with pytest.raises(ArithmeticError):
                async with db.connection() as session:
                    wal.write()
                    await session.execute("INSERT INTO t (x) VALUES (zeroblob(10))")
                    wal.writer.close()
                    raise ArithmeticError
            assert not db.backend._all_conns  # type: ignore[attr-defined]  # zuban: the backend of this engine
    left = {file.name for file in wal.path.parent.iterdir()}
    assert left == {"db.sqlite"}
    with closing(sqlite3.connect(f"file:{wal.path}?immutable=1", uri=True)) as reader:
        assert reader.execute("SELECT count(*) FROM t").fetchone()[0] == 1


@pytest.mark.parametrize("last", ["checkpointer", "pool"])
async def test_the_last_close_leaves_no_wal_after_a_read_cut_as_it_answers(
    wal: Log, last: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The thread has the first row, and the caller is cancelled before it hears so: nobody closes that cursor."""
    reads, answers = threading.Event(), threading.Event()

    def first_row() -> int:
        reads.set()
        return int(answers.wait(20))

    async def read(conn: aiosqlite.Connection) -> None:
        await conn.create_function("first_row", 0, first_row)
        async with conn.execute("SELECT first_row() UNION ALL SELECT id FROM t"):
            raise AssertionError("the read was not cut")

    async def look(_keeper: WalCheckpointer, conn: aiosqlite.Connection) -> WalState:
        await read(conn)
        return WalState.NOT_FULL

    async def pooled(db: LocalStoreDB) -> None:
        async with db.backend.acquire_conn() as conn:  # type: ignore[attr-defined]  # zuban: the backend of this engine
            await read(conn)

    monkeypatch.setattr(WalCheckpointer, "look", look)
    db = _store(wal)
    wal.write()
    async with anyio.create_task_group() as tasks:
        if last == "checkpointer":
            tasks.start_soon(db.backend.checkpoint_loop)  # type: ignore[attr-defined]  # zuban: the backend of this engine
        else:
            tasks.start_soon(pooled, db)
        with anyio.fail_after(20):
            while not reads.is_set():
                await anyio.sleep(0.01)  # A thread sets it.
        wal.writer.close()
        answers.set()
        time.sleep(0.2)  # noqa: ASYNC251 -- the loop must not hear the answer before the cancellation
        tasks.cancel_scope.cancel()
    await db.close()
    assert {file.name for file in wal.path.parent.iterdir()} == {"db.sqlite"}


async def test_the_pool_closes_after_the_checkpointer(wal: Log, monkeypatch: pytest.MonkeyPatch) -> None:
    """Closed at one moment, each of the two found the other one open, and the WAL stayed: 2 of 1,500 closes."""
    ends: list[str] = []
    look_while_open, close = WalCheckpointer._look_while_open, sqlite_db.SqliteBackend.close
    looking = anyio.Event()

    async def look(_keeper: WalCheckpointer, _conn: aiosqlite.Connection) -> WalState:
        looking.set()
        return WalState.NOT_FULL

    async def slow_end(keeper: WalCheckpointer) -> None:
        try:
            await look_while_open(keeper)
        finally:
            with anyio.CancelScope(shield=True):
                await anyio.sleep(0.2)
                ends.append("checkpointer")

    async def pool_close(backend: sqlite_db.SqliteBackend) -> None:
        ends.append("pool")
        await close(backend)

    monkeypatch.setattr(WalCheckpointer, "look", look)
    monkeypatch.setattr(WalCheckpointer, "_look_while_open", slow_end)
    monkeypatch.setattr(sqlite_db.SqliteBackend, "close", pool_close)
    background = Background("test")
    async with background.running():
        db = _store(wal)
        db.start(background)
        with anyio.fail_after(20):
            await looking.wait()
        await db.close()
    assert ends == ["checkpointer", "pool"]
