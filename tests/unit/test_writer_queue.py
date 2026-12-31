"""The writers of a store database wait in one queue, and leave it clean at every point (nixidae/nixidae#2364).

Eight writers behind a lock of another process kept all eight connections, so no client could read. And a caller that was
cancelled twice in its clean-up lost its connection slot for ever, or went on while its write still ran.
"""

from __future__ import annotations

import ast
import asyncio
import random
import sqlite3
import subprocess
import sys
import threading
import time
from contextlib import closing
from functools import partial
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal

import anyio
import pytest
from structlog.testing import capture_logs

import pynixd
import pynixd_store
from pynixd_store import crossings, nix_tables, sqlite_db
from pynixd_store.database import DatabaseBusy, DatabaseError
from pynixd_store.local_store_db import LocalStoreDB
from pynixd_store.postgres_db import PostgresBackend
from pynixd_store.sql import POSTGRES
from pynixd_store.sqlite_db import SQLITE_DEFAULTS, SqliteBackend, SqliteConnections, TimedConnection

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Callable, Iterator

    from pynixd_store.database import Session, Write

pytestmark = pytest.mark.anyio


class Store:
    """A database with one table, and a connection that sees it as another process does."""

    def __init__(self, where: Path, *, wal: bool = True, connections: SqliteConnections = SQLITE_DEFAULTS) -> None:
        self.path = where / "db.sqlite"
        self.other = sqlite3.connect(self.path, isolation_level=None, check_same_thread=False, timeout=0)
        self.other.execute(f"PRAGMA journal_mode = {'WAL' if wal else 'TRUNCATE'}")
        self.other.execute("CREATE TABLE t (x INTEGER)")
        self.db = LocalStoreDB(
            self.path, where, read_only=False, reference_flush_interval=60.0, connections=connections
        )
        self.db.synchronous = "OFF"
        backend = self.db.backend
        assert isinstance(backend, SqliteBackend)
        self.backend = backend

    def rows(self) -> list[int]:
        return [row[0] for row in self.other.execute("SELECT x FROM t ORDER BY rowid")]

    async def add(self, x: int, until: float | None = None) -> None:
        async with self.db.backend.transaction("add", until) as session:
            await session.execute("INSERT INTO t VALUES (?)", (x,))

    async def add_whole(self, x: int, until: float | None = None) -> None:
        async def write(session: Session) -> None:
            await session.execute("INSERT INTO t VALUES (?)", (x,))

        await self.db.run_write("add", write, until)

    async def is_unused(self) -> bool:
        """No slot is lost, and the next write passes."""
        with anyio.fail_after(20):
            await self.add(-1)
        return (self.backend.slots.in_use, self.backend.writers.in_use) == (0, 0)


@pytest.fixture
async def store(tmp_path: Path) -> AsyncIterator[Store]:
    made = Store(tmp_path)
    yield made
    await made.db.close_db_pool()
    made.other.close()


async def test_reads_go_on_while_many_writers_wait_for_another_process(store: Store) -> None:
    store.other.execute("BEGIN IMMEDIATE")
    async with anyio.create_task_group() as tg:
        for x in range(20):
            tg.start_soon(partial(store.add, x))
        while store.backend.writers.waiting < 19:
            await anyio.sleep(0.01)  # Polled: the first one is in SQLite's thread.
        with anyio.fail_after(10):
            assert await store.db.fetchall("SELECT x FROM t") == []
        assert store.backend.slots.in_use == 0
        store.other.execute("ROLLBACK")
    # In the order they came.
    assert store.rows() == list(range(20))
    assert await store.is_unused()


async def test_the_patience_of_a_writer_covers_the_queue(store: Store) -> None:
    """The one before it waits for a lock with more patience, and must not lend it."""
    store.other.execute("BEGIN IMMEDIATE")
    async with anyio.create_task_group() as tg:
        tg.start_soon(store.add, 1, time.monotonic() + 60)
        while not store.backend.writers.in_use:
            await anyio.sleep(0)
        began = time.monotonic()
        with pytest.raises(DatabaseBusy, match="held by"):
            await store.add(2, began + 0.3)
        assert 0.3 <= time.monotonic() - began < 10
        store.other.execute("ROLLBACK")
    assert store.rows() == [1]


async def test_the_patience_of_a_writer_covers_the_lock_and_names_its_process(store: Store) -> None:
    hold = "import sqlite3, sys; c = sqlite3.connect(sys.argv[1], isolation_level=None); c.execute('BEGIN IMMEDIATE'); print(1, flush=True); sys.stdin.read()"
    async with await anyio.open_process([sys.executable, "-c", hold, str(store.path)], stdin=subprocess.PIPE) as other:
        assert other.stdout is not None
        await other.stdout.receive()
        began = time.monotonic()
        with pytest.raises(DatabaseBusy, match=f"pid {other.pid} " if sys.platform == "linux" else "outside pynixd"):
            await store.add(1, began + 0.6)
        assert 0.5 <= time.monotonic() - began < 10

        async with anyio.create_task_group() as tg:
            tg.start_soon(partial(store.add, 2))
            await anyio.sleep(0.1)
            # It dies with the lock.
            other.kill()
    assert store.rows() == [2]


async def test_a_read_waits_for_a_connection_with_a_limit(store: Store, monkeypatch: pytest.MonkeyPatch) -> None:
    taken = [await store.backend.slots.acquire() for _ in range(store.backend.slots.size)]
    monkeypatch.setattr(sqlite_db, "_READ_PATIENCE_S", 0.1)
    with pytest.raises(DatabaseBusy, match="held by"), anyio.fail_after(30):
        await _in_a_task(store.db.fetchall("SELECT 1"))
    for checkout in taken:
        store.backend.slots.release(checkout)
    assert await store.db.fetchall("SELECT 1") == [(1,)]


async def test_a_write_goes_on_while_the_readers_have_every_connection(store: Store) -> None:
    taken = [await store.backend.slots.acquire() for _ in range(store.backend.slots.size)]
    # In a task of its own: this one has the connections.
    with anyio.fail_after(30):
        await _in_a_task(store.add(1, time.monotonic() + 10))
        await _in_a_task(store.add_whole(2, time.monotonic() + 10))
    assert store.rows() == [1, 2]
    for checkout in taken:
        store.backend.slots.release(checkout)
    assert await store.is_unused()


async def _in_a_task(work: Any) -> None:  # noqa: ANN401 -- a coroutine
    errors: list[Exception] = []

    async def run() -> None:
        try:
            await work
        except DatabaseError as error:
            errors.append(error)

    async with anyio.create_task_group() as tg:
        tg.start_soon(run)
    for error in errors:
        raise error


async def test_a_write_inside_another_use_of_the_database_is_an_error(store: Store) -> None:
    """In a write it would wait for itself. In a read it would keep a reader's place for as long as it waits."""
    for use, why in (
        (store.db.connection(), "would keep a reader's connection"),
        (store.db.backend.transaction("test"), "would wait for itself"),
    ):
        async with use:
            with pytest.raises(DatabaseError, match=why):
                await store.add(1)
    assert await store.is_unused()


async def test_a_commit_that_a_reader_refuses_runs_again(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Without a WAL, COMMIT waits for the readers. The plan of a collection reads for longer than the busy timeout."""
    monkeypatch.setattr(sqlite_db, "_POOL_BUSY_S", 0.1)
    store = Store(tmp_path, wal=False)
    store.other.execute("BEGIN")
    store.other.execute("SELECT x FROM t").fetchall()
    ran = 0

    async def body(session: Any) -> None:  # noqa: ANN401 -- a session
        nonlocal ran
        ran += 1
        await session.execute("INSERT INTO t VALUES (1)")
        if ran == 3:
            store.other.execute("COMMIT")

    with anyio.fail_after(30):
        await store.db.nix._write("body", body)
    assert (ran, store.rows()) == (3, [1])

    store.other.execute("BEGIN")
    store.other.execute("SELECT x FROM t").fetchall()
    monkeypatch.setattr(nix_tables, "_LOCK_PATIENCE_S", 0.5)
    ran = 4
    with pytest.raises(DatabaseBusy), anyio.fail_after(30):
        await store.db.nix._write("body", body)
    store.other.execute("COMMIT")
    assert store.rows() == [1]
    assert await store.is_unused()
    await store.db.close_db_pool()
    store.other.close()


async def _write(
    store: Store,
    write: Write[None],
    until: float | None = None,
    committed: Callable[[None], None] | None = None,
    *,
    whole: bool,
) -> None:
    if whole:
        await store.db.run_write("write", write, until, committed)
        return
    async with store.db.backend.transaction("write", until) as session:
        await write(session)


type Cancel = Literal["scope", "once", "twice"]


class Trial:
    """One write whose caller is cancelled, and what the caller sees at the moment it goes on."""

    def __init__(self, store: Store, x: int) -> None:
        self.store = store
        self.x = x
        self.scope = anyio.CancelScope()
        self.end = "none"
        self.whole = False
        self.seen = False
        self.committed = 0
        """How often the work that follows a commit ran."""
        self.settled = 0
        """The same at the moment the caller went on."""
        self.task: asyncio.Task[None] | None = None

    async def run(self, write: Callable[[], Any]) -> None:
        with self.scope:
            try:
                await write()
                self.end = "returned"
            except (DatabaseError, ArithmeticError):
                self.end = "error"
            except asyncio.CancelledError:  # noqa: TID251 -- `Task.cancel()` is a subject here
                self.end = "cancelled"
                raise
            finally:
                self.seen = self.x in self.store.rows()
                self.settled = self.committed

    def on_commit(self, _answer: None) -> None:
        # In the event loop, where the caches of a store live.
        asyncio.get_running_loop()
        self.committed += 1

    def start(self, write: Callable[[], Any]) -> asyncio.Task[None]:
        # Not in a task group: only `asyncio` calls `Task.cancel()`.
        self.task = asyncio.create_task(self.run(write))  # noqa: TID251 -- see above
        return self.task

    async def cancel(self, how: Cancel) -> None:
        assert self.task is not None
        if how == "scope":
            self.scope.cancel()
            return
        self.task.cancel()
        if how == "twice":
            await anyio.sleep(0.02)
            self.task.cancel()


class Gates:
    """Calls of SQLite's thread that stop until the test lets them go on, or that fail."""

    def __init__(self) -> None:
        self.closed: dict[str, threading.Event] = {}
        self.failing: set[str] = set()
        self.reached = threading.Event()

    def passed(self, name: str) -> None:
        if name in self.failing:
            raise sqlite3.OperationalError("disk I/O error")
        if (gate := self.closed.get(name)) is not None:
            self.reached.set()
            gate.wait(30)


@pytest.fixture
def gates(store: Store, monkeypatch: pytest.MonkeyPatch) -> Iterator[Gates]:
    del store  # Its own connection is an ordinary one.
    made = Gates()

    class Gated(sqlite3.Connection):
        def execute(self, sql: str, parameters: Any = (), /) -> sqlite3.Cursor:  # noqa: ANN401 -- as sqlite3
            if sql.startswith("BEGIN"):
                made.passed("begin")
            return super().execute(sql, parameters)

        def commit(self) -> None:
            made.passed("commit")
            super().commit()

        def rollback(self) -> None:
            made.passed("rollback")
            super().rollback()

        def close(self) -> None:
            made.passed("close")
            super().close()

    def connect(database: str, **options: Any) -> sqlite3.Connection:  # noqa: ANN401 -- as sqlite3
        made.passed("connect")
        return Gated(database, **options)

    real = sqlite3.connect
    monkeypatch.setattr(sqlite3, "connect", connect)
    yield made
    monkeypatch.setattr(sqlite3, "connect", real)
    made.failing.clear()
    for gate in made.closed.values():
        gate.set()


@pytest.mark.parametrize("whole", [False, True])
@pytest.mark.parametrize("how", ["scope", "once", "twice"])
@pytest.mark.parametrize("point", ["queue", "begin", "commit", "rollback", "close"])
async def test_a_cancelled_writer_goes_on_when_its_write_is_over(
    store: Store, gates: Gates, point: str, how: Cancel, whole: bool
) -> None:
    """The caller asks then if the path is valid, and removes the files when it is not."""
    turn = await store.backend.writers.acquire() if point == "queue" else None
    gate = gates.closed[point] = threading.Event()

    async def statements(session: Session) -> None:
        await session.execute("INSERT INTO t VALUES (1)")
        if point in ("rollback", "close"):
            # After an error of the database, and not after one of its own, a whole write closes its connection.
            raise DatabaseError if point == "close" else ArithmeticError

    trial = Trial(store, 1)
    task = trial.start(partial(_write, store, statements, committed=trial.on_commit, whole=whole))
    if turn is None:
        assert await anyio.to_thread.run_sync(gates.reached.wait, 30)
        await trial.cancel(how)
        await anyio.sleep(0.05)
        assert not task.done(), "the caller went on while the thread was in the call"
        del gates.closed[point]
        gate.set()
    else:
        while not store.backend.writers.waiting:
            await anyio.sleep(0)
        await trial.cancel(how)
    with anyio.fail_after(30):
        await asyncio.wait({task})
    if turn is not None:
        store.backend.writers.release(turn)

    assert await store.is_unused()
    assert (1 in store.rows()) == trial.seen
    # A whole write that asked for the lock runs to its end.
    assert trial.seen == (point == "commit" or (whole and point == "begin"))
    assert (trial.committed, trial.settled) == ((1, 1) if whole and trial.seen else (0, 0))
    if how != "scope":
        # `asyncio` cancels once: a caller that hears only of an error goes on working.
        assert trial.end == "cancelled"


@pytest.mark.parametrize("whole", [False, True])
@pytest.mark.parametrize("point", ["connect", "begin", "commit", "rollback", "close"])
async def test_an_error_at_any_point_leaves_no_slot_taken(store: Store, gates: Gates, point: str, whole: bool) -> None:
    ran: list[int] = []

    async def statements(session: Session) -> None:
        await session.execute("INSERT INTO t VALUES (1)")
        if point in ("rollback", "close"):
            raise DatabaseError("its own") if point == "close" else ArithmeticError

    gates.failing.add(point)
    # A failed rollback or close does not replace the error of the write.
    with pytest.raises(
        ArithmeticError if point == "rollback" else DatabaseError, match="its own" if point == "close" else None
    ):
        await _write(store, statements, committed=lambda _: ran.append(1), whole=whole)
    assert ran == []
    gates.failing.clear()
    assert await store.is_unused()
    assert 1 not in store.rows()


@pytest.mark.parametrize("seed", range(4))
async def test_writers_that_leave_at_any_moment(store: Store, seed: int) -> None:
    """Every caller has an answer, the rows fit what it saw when it went on, and no slot is lost."""
    rnd = random.Random(seed)
    trials: list[Trial] = []
    stop = threading.Event()

    def lock_now_and_then() -> None:
        own = random.Random(seed + 100)
        with closing(sqlite3.connect(store.path, isolation_level=None, timeout=10)) as conn:
            while not stop.is_set():
                conn.execute("BEGIN IMMEDIATE")
                time.sleep(own.uniform(0, 0.03))
                conn.execute("COMMIT")
                time.sleep(own.uniform(0, 0.03))

    async def one(x: int) -> None:
        trial = Trial(store, x)
        trials.append(trial)
        fails, wait, patience = rnd.random() < 0.2, rnd.uniform(0, 0.01), rnd.choice([0.05, 30, 30])
        trial.whole = whole = rnd.random() < 0.5

        async def statements(session: Session) -> None:
            await session.execute("INSERT INTO t VALUES (?)", (x,))
            if whole:
                time.sleep(wait)  # noqa: ASYNC251 -- in the thread of the connection
            else:
                await anyio.sleep(wait)
            if fails:
                raise ArithmeticError

        until = time.monotonic() + patience
        task = trial.start(partial(_write, store, statements, until, trial.on_commit, whole=whole))
        if rnd.random() < 0.6:
            # Short ones too: on a quiet machine each write is over in a few milliseconds.
            await anyio.sleep(rnd.uniform(0, rnd.choice([0.005, 0.4])))
            await trial.cancel(rnd.choice(["scope", "once", "twice"]))
        await asyncio.wait({task})

    async def read() -> None:
        while not stop.is_set():
            with anyio.move_on_after(rnd.uniform(0, 0.02)):
                await store.db.fetchall("SELECT count(*) FROM t")
            await anyio.sleep(0.005)

    other = threading.Thread(target=lock_now_and_then)
    other.start()
    try:
        with anyio.fail_after(60):
            async with anyio.create_task_group() as tg:
                for _ in range(4):
                    tg.start_soon(read)
                async with anyio.create_task_group() as writers:
                    for x in range(60):
                        writers.start_soon(one, x)
                        await anyio.sleep(rnd.uniform(0, 0.01))
                stop.set()
    finally:
        stop.set()
        await anyio.to_thread.run_sync(other.join, 10)

    rows = store.rows()
    assert len(rows) == len(set(rows))
    wrong = [(trial.x, trial.end, trial.seen, trial.x in rows) for trial in trials if trial.seen != (trial.x in rows)]
    assert wrong == []
    assert all(trial.x in rows for trial in trials if trial.end == "returned")
    assert not any(trial.x in rows for trial in trials if trial.end == "error")
    assert {trial.end for trial in trials} >= {"returned", "error", "cancelled"}
    assert [(trial.x, trial.committed, trial.settled) for trial in trials if trial.whole] == [
        (trial.x, int(trial.x in rows), int(trial.x in rows)) for trial in trials if trial.whole
    ]
    assert await store.is_unused()


async def _uses_every_statement(session: Session) -> list[object]:
    row_id = await session.insert("INSERT INTO t VALUES (?)", (7,))
    await session.executemany("INSERT INTO t VALUES (?)", [(8,), (9,)])
    return [
        row_id,
        await session.execute("UPDATE t SET x = x + 1 WHERE x > ?", (7,)),
        await session.fetchone("SELECT x FROM t ORDER BY x DESC"),
        await session.fetchone("SELECT x FROM t WHERE x = 0"),
        await session.fetchall("SELECT x FROM t ORDER BY x"),
        session.sql,
    ]


async def test_a_whole_write_has_the_answers_of_one_by_statements(store: Store) -> None:
    async with store.db.backend.transaction("test") as session:
        expected = await _uses_every_statement(session)
        await session.execute("DELETE FROM t")
    assert expected[:-1] == [1, 2, (10,), None, [(7,), (9,), (10,)]]
    assert await store.db.run_write("all", _uses_every_statement) == expected


async def test_a_whole_write_waits_for_nothing_else(store: Store) -> None:
    """The write lock would be held for as long as that takes, and nothing in the thread can end the wait."""

    async def sleeps(session: Session) -> None:
        await session.execute("INSERT INTO t VALUES (1)")
        await asyncio.sleep(0)  # noqa: TID251 -- `anyio` needs an event loop before it waits

    async def begins(session: Session) -> None:
        await session.execute("INSERT INTO t VALUES (1)")
        async with session.transaction():
            pass

    with pytest.raises(RuntimeError, match="sleeps waits for something other than its session"):
        await store.db.run_write("sleeps", sleeps)
    with pytest.raises(DatabaseError, match="inside a write"):
        await store.db.run_write("begins", begins)
    assert store.rows() == []
    assert await store.is_unused()


async def test_the_event_loop_does_not_keep_the_lock_of_a_whole_write(store: Store) -> None:
    """Statement by statement, the lock waited for a turn of the event loop eight times in one registration."""
    has_the_lock, loop_is_busy = threading.Event(), threading.Event()

    async def write(session: Session) -> None:
        has_the_lock.set()
        loop_is_busy.wait(10)
        for x in range(8):
            await session.execute("INSERT INTO t VALUES (?)", (x,))

    async with anyio.create_task_group() as tg:
        tg.start_soon(partial(store.db.run_write, "write", write))
        assert await anyio.to_thread.run_sync(has_the_lock.wait, 10)
        # No `await` from here on.
        loop_is_busy.set()
        deadline = time.monotonic() + 10
        while len(store.rows()) < 8 and time.monotonic() < deadline:
            time.sleep(0.01)  # noqa: ASYNC251 -- the subject
        assert store.rows() == list(range(8))


async def test_an_error_after_the_commit_leaves_the_write_a_success(store: Store) -> None:
    async def write(session: Session) -> int:
        await session.execute("INSERT INTO t VALUES (1)")
        return 7

    def breaks(answer: int) -> None:
        raise ArithmeticError(answer)

    with capture_logs() as logs:
        assert await store.db.run_write("write", write, committed=breaks) == 7
    assert [(line["event"], line["writer"]) for line in logs if line["log_level"] == "error"] == [
        ("db_after_commit_failed", "write")
    ]
    assert store.rows() == [1]
    assert await store.is_unused()


async def test_a_whole_write_between_two_tries_ends_with_the_close(store: Store) -> None:
    """The thread of its connection is gone by the next try, and would never answer."""
    store.other.execute("BEGIN IMMEDIATE")
    with anyio.fail_after(10):
        async with anyio.create_task_group() as tg:

            async def write() -> None:
                with pytest.raises(DatabaseError, match="losed"):
                    await store.add_whole(1)

            tg.start_soon(write)
            while not store.backend.writers.in_use:
                await anyio.sleep(0.01)
            await anyio.sleep(0.1)
            await store.backend.close()
    store.other.execute("ROLLBACK")
    assert store.rows() == []


async def test_the_close_waits_for_a_whole_write_and_refuses_the_next(store: Store, gates: Gates) -> None:
    gate = gates.closed["commit"] = threading.Event()
    refused: list[int] = []

    async def write(x: int) -> None:
        try:
            await store.add_whole(x)
        except DatabaseError:
            refused.append(x)

    async with anyio.create_task_group() as tg:
        tg.start_soon(write, 1)
        assert await anyio.to_thread.run_sync(gates.reached.wait, 30)
        tg.start_soon(write, 2)
        while not store.backend.writers.waiting:
            await anyio.sleep(0)
        closed = anyio.Event()

        async def close() -> None:
            await store.backend.close()
            closed.set()

        tg.start_soon(close)
        await anyio.sleep(0.05)
        assert not closed.is_set()
        gate.set()
    assert (refused, store.rows()) == ([2], [1])


async def test_the_patience_of_a_whole_write_covers_the_lock(store: Store) -> None:
    store.other.execute("BEGIN IMMEDIATE")
    began = time.monotonic()
    with pytest.raises(DatabaseBusy, match=r"waited 0.* for the write lock"):
        await store.add_whole(1, began + 0.6)
    assert 0.5 <= time.monotonic() - began < 10
    async with anyio.create_task_group() as tg:
        tg.start_soon(partial(store.add_whole, 2))
        await anyio.sleep(0.6)
        store.other.execute("ROLLBACK")
    assert store.rows() == [2]
    assert await store.is_unused()


async def test_the_end_of_the_event_loop_waits_for_a_whole_write(tmp_path: Path) -> None:
    """The end cancels every task that is left. The rows are there when the caller hears of it, and so is what follows."""
    store = Store(tmp_path)
    in_it = threading.Event()
    heard: list[object] = []

    async def write(session: Session) -> None:
        in_it.set()
        time.sleep(0.2)  # noqa: ASYNC251 -- in the thread of the connection
        await session.execute("INSERT INTO t VALUES (1)")

    async def caller() -> None:
        try:
            await store.db.run_write("write", write, committed=lambda _: heard.append("committed"))
        except asyncio.CancelledError:  # noqa: TID251 -- `Task.cancel()` is the subject
            heard.append(store.rows())
            raise

    async def main() -> None:
        task = asyncio.create_task(caller())  # noqa: TID251 -- left behind on purpose
        while not in_it.is_set():
            await anyio.sleep(0.01)
        assert not task.done()

    await anyio.to_thread.run_sync(anyio.run, main)
    assert heard == ["committed", [1]]
    store.other.close()


async def test_a_writer_in_the_queue_writes_nothing_after_the_close(store: Store) -> None:
    """Its new connection had no owner. With aiosqlite 0.21 the thread of it kept the process alive."""
    threads = set(threading.enumerate())
    in_it, go = anyio.Event(), anyio.Event()
    refused: list[int] = []

    async def write(x: int) -> None:
        try:
            async with store.db.backend.transaction("write") as session:
                await session.execute("INSERT INTO t VALUES (?)", (x,))
                in_it.set()
                await go.wait()
        except DatabaseError:
            refused.append(x)

    async with anyio.create_task_group() as tg:
        tg.start_soon(write, 1)
        await in_it.wait()
        tg.start_soon(write, 2)
        while not store.backend.writers.waiting:
            await anyio.sleep(0)
        await store.backend.close()
        go.set()
    # The one that waits hears of the close at once, before the holder's next statement.
    assert (refused, store.rows()) == ([2, 1], [])
    left = [thread for thread in threading.enumerate() if thread not in threads and "AnyIO" not in thread.name]
    for thread in left:
        await anyio.to_thread.run_sync(thread.join, 10)
    assert not [thread for thread in left if thread.is_alive()]


async def test_who_waits_hears_of_the_close_while_a_write_still_runs(store: Store, gates: Gates) -> None:
    gate = gates.closed["commit"] = threading.Event()
    heard = anyio.Semaphore(0)

    async def refused(call: Callable[[], Any]) -> None:
        with pytest.raises(DatabaseError, match="is closed"):
            await call()
        heard.release()

    async with anyio.create_task_group() as tg:
        tg.start_soon(store.add_whole, 1)
        assert await anyio.to_thread.run_sync(gates.reached.wait, 30)
        taken = [await store.backend.slots.acquire() for _ in range(store.backend.slots.size)]
        tg.start_soon(refused, partial(store.add_whole, 2))
        tg.start_soon(refused, partial(store.add, 3))
        tg.start_soon(refused, partial(store.db.fetchall, "SELECT x FROM t"))
        # A leader waits under a shield.
        tg.start_soon(refused, partial(store.db.nix.is_valid_path, f"/nix/store/{'0' * 32}-x"))
        while (store.backend.writers.waiting, store.backend.slots.waiting) != (2, 2):
            await anyio.sleep(0.01)
        tg.start_soon(store.backend.close)
        with anyio.fail_after(10):
            for _ in range(4):
                await heard.acquire()
        assert store.backend.writers.in_use == 1, "the write is still in its COMMIT"
        gate.set()
        for checkout in taken:
            store.backend.slots.release(checkout)
    assert store.rows() == [1]


async def test_a_connection_made_during_the_close_is_closed(store: Store, gates: Gates) -> None:
    gate = gates.closed["connect"] = threading.Event()
    async with anyio.create_task_group() as tg:

        async def read() -> None:
            with pytest.raises(DatabaseError, match="closed"):
                await store.db.fetchall("SELECT x FROM t")

        tg.start_soon(read)
        assert await anyio.to_thread.run_sync(gates.reached.wait, 30)
        await store.backend.close()
        gate.set()
    assert store.backend._all_conns == []


async def test_a_cancelled_statement_keeps_no_other_writer_out(store: Store) -> None:
    endless = (
        "INSERT INTO t WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n) SELECT i FROM n WHERE i < 0"
    )

    async def write() -> None:
        async with store.db.backend.transaction("test") as session:
            await session.execute(endless)

    async with anyio.create_task_group() as tg:
        tg.start_soon(write)
        await anyio.sleep(0.1)
        tg.cancel_scope.cancel()
    assert await store.is_unused()


async def test_the_second_who_ends_a_connection_waits_too(store: Store, gates: Gates) -> None:
    """The store closes behind a COMMIT, and its writer is cancelled: the writer must not go on before the row is there."""
    gate = gates.closed["commit"] = threading.Event()
    trial = Trial(store, 1)
    task = trial.start(partial(store.add, 1))
    assert await anyio.to_thread.run_sync(gates.reached.wait, 30)
    async with anyio.create_task_group() as tg:
        tg.start_soon(store.backend.close)
        await anyio.sleep(0.02)
        await trial.cancel("twice")
        await anyio.sleep(0.02)
        assert not task.done()
        gate.set()
    with anyio.fail_after(30):
        await asyncio.wait({task})
    assert trial.seen == (1 in store.rows())


async def test_a_closed_pool_leaves_no_thread(store: Store) -> None:
    async with anyio.create_task_group() as tg:
        for x in range(5):
            tg.start_soon(partial(store.add, x))
            tg.start_soon(partial(store.db.fetchall, "SELECT x FROM t"))
    conns: list[TimedConnection] = list(store.backend._all_conns)
    assert conns
    await store.db.backend.close()
    await store.db.backend.close()
    assert not store.backend._all_conns
    assert all(conn._connection is None for conn in conns)


async def test_every_write_has_the_same_connection_and_no_read_gets_it(store: Store) -> None:
    """Another connection's commit empties the cache of this one, so a second one that writes would make it useless."""
    await store.add(0)
    writer = store.backend._write_conn
    assert writer is not None

    async def read() -> None:
        async with store.backend.acquire_conn() as conn:
            assert conn is not writer
            await anyio.sleep(0.01)

    # The pool is empty, and the writer has nothing to do.
    await read()
    async with anyio.create_task_group() as tg:
        for x in range(1, 20):
            tg.start_soon(store.add if x % 2 else store.add_whole, x)
            tg.start_soon(read)
    assert store.backend._write_conn is writer
    assert writer not in store.backend._idle_conns
    assert len(store.backend._all_conns) <= store.backend.slots.size + 1
    assert sorted(store.rows()) == list(range(20))


@pytest.mark.parametrize("how", ["scope", "once", "twice"])
async def test_a_write_that_is_over_leaves_its_connection_to_the_next(store: Store, gates: Gates, how: Cancel) -> None:
    """One whose caller is cancelled during the COMMIT, and one that its own rules refuse."""
    await store.add(0)
    writer = store.backend._write_conn
    gate = gates.closed["commit"] = threading.Event()
    trial = Trial(store, 1)
    task = trial.start(partial(store.add_whole, 1))
    assert await anyio.to_thread.run_sync(gates.reached.wait, 30)
    await trial.cancel(how)
    gate.set()
    with anyio.fail_after(30):
        await asyncio.wait({task})
    assert (trial.seen, writer is not None, store.backend._write_conn is writer) == (True, True, True)

    async def refuses(session: Session) -> None:
        await session.execute("INSERT INTO t VALUES (2)")
        raise ArithmeticError

    with pytest.raises(ArithmeticError):
        await store.db.run_write("refuses", refuses)
    assert store.backend._write_conn is writer
    assert await store.is_unused()
    assert store.rows() == [0, 1, -1]


@pytest.mark.parametrize("whole", [False, True])
@pytest.mark.parametrize("point", ["begin", "commit", "rollback"])
async def test_a_write_with_an_error_of_the_database_closes_its_connection(
    store: Store, gates: Gates, point: str, whole: bool
) -> None:
    async def statements(session: Session) -> None:
        await session.execute("INSERT INTO t VALUES (1)")
        if point == "rollback":
            raise ArithmeticError

    # On a connection that has done well before.
    await store.add(0)
    gates.failing.add(point)
    with pytest.raises(ArithmeticError if point == "rollback" else DatabaseError):
        await _write(store, statements, whole=whole)
    assert (store.backend._write_conn, store.backend._all_conns) == (None, [])
    gates.failing.clear()
    assert await store.is_unused()
    assert store.rows() == [0, -1]


@pytest.mark.parametrize("point", ["begin", "rollback"])
@pytest.mark.parametrize("how", ["scope", "once", "twice"])
async def test_a_transaction_cancelled_at_its_edges_closes_its_connection(
    store: Store, gates: Gates, point: str, how: Cancel
) -> None:
    """The call that was cut may still run in the thread: a BEGIN that gets the lock then, or a ROLLBACK."""

    async def statements(session: Session) -> None:
        await session.execute("INSERT INTO t VALUES (1)")
        raise ArithmeticError

    # On a connection that has done well before.
    await store.add(0)
    gate = gates.closed[point] = threading.Event()
    trial = Trial(store, 1)
    task = trial.start(partial(_write, store, statements, whole=False))
    assert await anyio.to_thread.run_sync(gates.reached.wait, 30)
    await trial.cancel(how)
    await anyio.sleep(0.05)
    gate.set()
    with anyio.fail_after(30):
        await asyncio.wait({task})
    assert (store.backend._write_conn, store.backend._all_conns) == (None, [])
    assert await store.is_unused()


@pytest.mark.parametrize("whole", [False, True])
async def test_nobody_asks_a_cut_connection_for_its_transaction(
    store: Store, monkeypatch: pytest.MonkeyPatch, whole: bool
) -> None:
    """SQLite answers that after the statement that still runs, so the event loop stood for as long: 2.8 s in one trial."""
    asked: list[bool] = []

    class Asked(TimedConnection):
        @property
        def in_transaction(self) -> bool:
            asked.append(self.write_over)
            return super().in_transaction

    monkeypatch.setattr(sqlite_db, "TimedConnection", Asked)

    async def statements(session: Session) -> None:
        await session.execute("INSERT INTO t VALUES (1)")
        raise DatabaseError("cut")

    with pytest.raises(DatabaseError, match="cut"):
        await _write(store, statements, whole=whole)
    assert asked == []
    await _write(store, _nothing, whole=whole)
    assert asked == [True]


async def _nothing(_session: Session) -> None:
    pass


async def test_a_write_sees_what_another_process_committed(store: Store) -> None:
    await store.add(1)
    store.other.execute("INSERT INTO t VALUES (2)")

    async def rows(session: Session) -> list[tuple[Any, ...]]:
        return await session.fetchall("SELECT x FROM t ORDER BY x")

    assert await store.db.run_write("rows", rows) == [(1,), (2,)]


async def test_the_kept_connection_takes_new_settings(store: Store) -> None:
    async def settings(session: Session) -> list[object]:
        return [await session.fetchone(f"PRAGMA {name}") for name in ("synchronous", "wal_autocheckpoint")]

    assert await store.db.run_write("settings", settings) == [(0,), (40_000,)]
    kept = store.backend._write_conn
    store.db.synchronous = "NORMAL"
    store.backend.checkpoint_pages = 1234
    assert await store.db.run_write("settings", settings) == [(1,), (1234,)]
    assert store.backend._write_conn is kept


async def test_a_writers_connection_made_during_the_close_is_closed(store: Store, gates: Gates) -> None:
    gate = gates.closed["connect"] = threading.Event()
    threads = set(threading.enumerate())

    async def write() -> None:
        with pytest.raises(DatabaseError, match="closed"):
            await store.add_whole(1)

    async with anyio.create_task_group() as tg:
        tg.start_soon(write)
        assert await anyio.to_thread.run_sync(gates.reached.wait, 30)
        await store.backend.close()
        gate.set()
    assert (store.backend._write_conn, store.backend._all_conns, store.rows()) == (None, [], [])
    left = [thread for thread in threading.enumerate() if thread not in threads and "AnyIO" not in thread.name]
    for thread in left:
        await anyio.to_thread.run_sync(thread.join, 10)
    assert not [thread for thread in left if thread.is_alive()]


async def test_a_write_that_ends_during_the_close_keeps_no_connection(store: Store, gates: Gates) -> None:
    gate, close = threading.Event(), threading.Event()
    gates.closed |= {"commit": gate, "close": close}
    async with anyio.create_task_group() as tg:
        tg.start_soon(store.add_whole, 1)
        assert await anyio.to_thread.run_sync(gates.reached.wait, 30)
        tg.start_soon(store.backend.close)
        await anyio.sleep(0.05)
        gate.set()
        # The write is over, and its connection still answers.
        await anyio.sleep(0.05)
        close.set()
    assert (store.backend._write_conn, store.backend._all_conns, store.rows()) == (None, [], [1])


async def test_without_a_wal_a_write_goes_on_beside_readers_that_hold_every_place(tmp_path: Path) -> None:
    store = Store(tmp_path, wal=False)
    taken = [await store.backend.slots.acquire() for _ in range(store.backend.slots.size)]
    with anyio.fail_after(30):
        await _in_a_task(store.add_whole(1))
    for checkout in taken:
        store.backend.slots.release(checkout)
    assert store.rows() == [1]
    await store.db.close_db_pool()
    store.other.close()


async def _cache_sizes(store: Store) -> dict[str, object]:
    """``PRAGMA cache_size`` of each kind of connection: KiB with a minus sign."""

    async def ask(session: Session) -> object:
        return await session.fetchone("PRAGMA cache_size")

    async with store.db.connection() as session:
        reader = await session.fetchone("PRAGMA cache_size")
    with store.backend.database().sync_session(write=True) as thread:
        of_a_thread = thread.fetchone("PRAGMA cache_size")
    sync = store.backend.sync_reader()
    conn = sync._connection()
    assert conn is not None
    of_a_client = conn.execute("PRAGMA cache_size").fetchone()
    sync.close()
    writer = await store.db.run_write("size", ask)
    return {"reader": reader, "writer": writer, "thread": of_a_thread, "client": of_a_client}


async def test_each_size_reaches_its_own_kind_of_connection(tmp_path: Path) -> None:
    default = (-2000,)
    for sizes, reader, writer in (
        (SQLITE_DEFAULTS, default, default),
        (SqliteConnections(reader_cache_mib=3), (-3072,), default),
        (SqliteConnections(writer_cache_mib=5), default, (-5120,)),
    ):
        where = tmp_path / f"{sizes.reader_cache_mib}-{sizes.writer_cache_mib}"
        where.mkdir()
        store = Store(where, connections=sizes)
        assert await _cache_sizes(store) == {
            "reader": reader,
            "writer": writer,
            "thread": default,
            "client": default,
        }
        await store.db.close_db_pool()
        store.other.close()


async def test_as_many_reads_at_once_as_there_are_readers(tmp_path: Path) -> None:
    store = Store(tmp_path, connections=SqliteConnections(readers=2))
    reading, done = anyio.Semaphore(0), anyio.Event()

    async def read() -> None:
        async with store.db.connection() as session:
            await session.fetchall("SELECT x FROM t")
            reading.release()
            await done.wait()

    async with anyio.create_task_group() as tg:
        for _ in range(3):
            tg.start_soon(read)
        with anyio.fail_after(30):
            await reading.acquire()
            await reading.acquire()
            while not store.backend.slots.waiting:
                await anyio.sleep(0)
            await store.add_whole(1)
        assert reading.value == 0
        done.set()
    assert store.rows() == [1]
    await store.db.close_db_pool()
    store.other.close()


@pytest.mark.parametrize(("readers", "at_once"), [(1, 1), (2, 1), (3, 1), (4, 2), (8, 6), (64, 6)])
async def test_one_pass_leaves_two_readers_to_the_others(tmp_path: Path, readers: int, at_once: int) -> None:
    connections = SqliteConnections(readers=readers)
    assert SqliteBackend(tmp_path / "db.sqlite", read_only=True, connections=connections).reads_at_once == at_once


async def test_postgresql_has_no_such_limit_of_its_own() -> None:
    assert PostgresBackend("dbname=none", POSTGRES, max_conns=2).reads_at_once == 6


def _writes_that_wait(tree: ast.AST) -> list[int]:
    """The lines where a function that gets a session waits for anything but that session."""
    lines: list[int] = []
    for function in ast.walk(tree):
        if not isinstance(function, ast.AsyncFunctionDef) or "session" not in {arg.arg for arg in function.args.args}:
            continue
        for node in ast.walk(function):
            if isinstance(node, ast.AsyncWith | ast.AsyncFor) or (
                isinstance(node, ast.Await)
                and not any(isinstance(part, ast.Name) and part.id == "session" for part in ast.walk(node.value))
            ):
                lines.append(node.lineno)
    return lines


async def test_the_statements_of_a_whole_write_wait_for_their_session_alone() -> None:
    """At run time a wait for something else ends the write with an error. This finds it before."""
    texts = {path.name: path.read_text() for path in Path(pynixd_store.__file__).parent.rglob("*.py")}
    engines = {"database.py", "local_store_db.py", "sqlite_db.py", "postgres_db.py"}
    writes = {name for name, text in texts.items() if "run_write(" in text} - engines | {"register.py"}
    assert writes >= {"nix_tables.py", "links_tables.py", "register.py"}
    assert {name: found for name in writes if (found := _writes_that_wait(ast.parse(texts[name])))} == {}
    planted = "async def f(session):\n  await session.execute(q)\n  await g(session)\n  await anyio.sleep(1)"
    assert _writes_that_wait(ast.parse(planted)) == [4]


# What a block may wait for while it has a connection: the session, or a function that gets the session.
_USES = frozenset({"connection", "transaction", "acquire_conn"})


def _waits_for_something_else(tree: ast.AST) -> list[int]:
    """The lines where a block that has a connection of the pool waits for anything but its session."""
    lines: list[int] = []
    for block in ast.walk(tree):
        if not isinstance(block, ast.AsyncWith):
            continue
        for item in block.items:
            call, name = item.context_expr, item.optional_vars
            if not (isinstance(call, ast.Call) and isinstance(call.func, ast.Attribute) and call.func.attr in _USES):
                continue
            if not isinstance(name, ast.Name):
                continue
            for statement in block.body:
                for node in ast.walk(statement):
                    match node:
                        case ast.Await(value=waited):
                            pass
                        case ast.AsyncWith(items=[ast.withitem(context_expr=waited), *_]):
                            pass
                        case _:
                            continue
                    if not any(isinstance(part, ast.Name) and part.id == name.id for part in ast.walk(waited)):
                        lines.append(node.lineno)
    return lines


@pytest.mark.parametrize(
    ("code", "found"),
    [
        ("async with db.connection() as s:\n  await s.fetchone(q)", []),
        ("async with db.transaction() as s:\n  await register(s, paths)", []),
        ("async with db.connection() as s:\n  await anyio.sleep(1)", [2]),
        ("async with db.connection() as s:\n  async with db.transaction() as t:\n    await t.execute(q)", [2, 3]),
    ],
)
async def test_the_check_of_the_waits_finds_one(code: str, found: list[int]) -> None:
    tree = ast.parse(f"async def f():\n{'\n'.join('  ' + line for line in code.splitlines())}")
    assert [line - 1 for line in _waits_for_something_else(tree)] == found


async def test_one_statement_is_one_call_with_the_name_of_its_caller(
    store: Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def adds_a_row() -> None:
        assert await store.db.execute("INSERT INTO t VALUES (?), (?)", (1, 2)) == 2

    async def adds_rows() -> None:
        await store.db.executemany("INSERT INTO t VALUES (?)", [(3,), (4,)])

    await store.add(0)  # Opens the connection of the writes.
    monkeypatch.setattr(crossings, "REPORT_EVERY_S", 0.0)
    with capture_logs() as logs:
        await adds_a_row()
        await adds_rows()
        await store.db.execute("DELETE FROM t WHERE x = 4", name="removes a row")
    kinds = {kind["kind"].rsplit(".", 1)[-1]: kind for line in logs for kind in line.get("kinds", [])}
    assert {name: kinds[name]["calls"] for name in ("adds_a_row", "adds_rows", "removes a row")} == {
        "adds_a_row": 1,
        "adds_rows": 1,
        "removes a row": 1,
    }
    assert store.rows() == [0, 1, 2, 3]
    assert await store.is_unused()


async def test_rows_of_one_call_are_there_together_or_not_at_all(store: Store) -> None:
    store.other.execute("CREATE UNIQUE INDEX once ON t (x)")
    with pytest.raises(DatabaseError, match="UNIQUE"):
        await store.db.executemany("INSERT INTO t VALUES (?)", [(1,), (2,), (1,)])
    assert store.rows() == []
    await store.db.executemany("INSERT INTO t VALUES (?)", [(1,), (2,)])
    assert store.rows() == [1, 2]
    assert await store.is_unused()


async def test_one_statement_gives_up_the_wait_for_the_lock_at_its_time(store: Store) -> None:
    store.other.execute("BEGIN IMMEDIATE")
    with anyio.fail_after(20):
        for call in (
            partial(store.db.execute, "INSERT INTO t VALUES (1)", until=time.monotonic() + 0.1),
            partial(store.db.executemany, "INSERT INTO t VALUES (?)", [(1,)], until=time.monotonic() + 0.1),
        ):
            with pytest.raises(DatabaseBusy):
                await call()
    store.other.execute("ROLLBACK")
    assert store.rows() == []
    assert await store.is_unused()


# Those that open a transaction by themselves: the engines, and PostgreSQL sessions that no writer waits behind.
_ENGINES = frozenset(
    {"sqlite_db.py", "postgres_db.py", "postgres_schema.py", "lease.py", "database_move.py", "shared_catalog.py"}
)


def _held_transactions(tree: ast.AST) -> list[int]:
    """The lines where a coroutine keeps a write transaction open from statement to statement."""
    return [
        item.context_expr.lineno
        for block in ast.walk(tree)
        if isinstance(block, ast.AsyncWith)
        for item in block.items
        if isinstance(call := item.context_expr, ast.Call)
        and isinstance(call.func, ast.Attribute)
        and call.func.attr == "transaction"
    ]


async def test_nobody_keeps_the_writer_from_statement_to_statement() -> None:
    """nixidae/nixidae#2497: :meth:`LocalStoreDB.execute` and :meth:`LocalStoreDB.run_write` take the whole write."""
    planted = "async def f(db):\n  async with db.transaction() as s:\n    await s.execute(q)"
    assert _held_transactions(ast.parse(planted)) == [2]
    sources = [
        path
        for package in (pynixd_store, pynixd)
        for path in Path(str(package.__file__)).parent.rglob("*.py")
        if path.name not in _ENGINES
    ]
    assert len(sources) > 200
    assert [f"{path.name}:{line}" for path in sources for line in _held_transactions(ast.parse(path.read_text()))] == []


async def test_nobody_waits_for_anything_else_with_a_connection_in_hand() -> None:
    """The order of the locks: whoever has a slot waits for the database alone, so the queue always moves."""
    sources = list(Path(pynixd_store.__file__).parent.rglob("*.py"))
    assert len(sources) > 50
    # The pool itself, and PostgreSQL, whose server queues the writers.
    skipped = {"sqlite_db.py", "postgres_db.py", "postgres_schema.py", "lease.py", "database_move.py"}
    found = [
        f"{path.name}:{line}"
        for path in sources
        if path.name not in skipped
        for line in _waits_for_something_else(ast.parse(path.read_text()))
    ]
    assert found == []
