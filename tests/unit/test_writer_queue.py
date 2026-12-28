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

import pynixd_store
from pynixd_store import nix_tables, sqlite_db
from pynixd_store.database import DatabaseBusy, DatabaseError
from pynixd_store.local_store_db import LocalStoreDB
from pynixd_store.sqlite_db import SqliteBackend, TimedConnection

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Callable, Iterator

pytestmark = pytest.mark.anyio


class Store:
    """A database with one table, and a connection that sees it as another process does."""

    def __init__(self, where: Path, *, wal: bool = True) -> None:
        self.path = where / "db.sqlite"
        self.other = sqlite3.connect(self.path, isolation_level=None, check_same_thread=False, timeout=0)
        self.other.execute(f"PRAGMA journal_mode = {'WAL' if wal else 'TRUNCATE'}")
        self.other.execute("CREATE TABLE t (x INTEGER)")
        self.db = LocalStoreDB(self.path, where, read_only=False, reference_flush_interval=60.0)
        self.db.synchronous = "OFF"
        backend = self.db.backend
        assert isinstance(backend, SqliteBackend)
        self.backend = backend

    def rows(self) -> list[int]:
        return [row[0] for row in self.other.execute("SELECT x FROM t ORDER BY rowid")]

    async def add(self, x: int, until: float | None = None) -> None:
        async with self.db.transaction("add", until) as session:
            await session.execute("INSERT INTO t VALUES (?)", (x,))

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
        assert store.backend.slots.in_use == 1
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


async def test_the_patience_of_a_writer_covers_the_connection(store: Store) -> None:
    taken = [await store.backend.slots.acquire() for _ in range(store.backend.slots.size)]
    # In a task of its own: this one has the connections.
    with pytest.raises(DatabaseBusy, match="held by"):
        await _in_a_task(store.add(1, time.monotonic() + 0.2))
    assert store.backend.writers.in_use == 0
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
    """It would wait for itself."""
    for use in (store.db.connection(), store.db.transaction()):
        async with use:
            with pytest.raises(DatabaseError, match="would wait for itself"):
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


type Cancel = Literal["scope", "once", "twice"]


class Trial:
    """One write whose caller is cancelled, and what the caller sees at the moment it goes on."""

    def __init__(self, store: Store, x: int) -> None:
        self.store = store
        self.x = x
        self.scope = anyio.CancelScope()
        self.end = "none"
        self.seen = False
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


@pytest.mark.parametrize("how", ["scope", "once", "twice"])
@pytest.mark.parametrize("point", ["queue", "begin", "commit", "rollback", "close"])
async def test_a_cancelled_writer_goes_on_when_its_write_is_over(
    store: Store, gates: Gates, point: str, how: Cancel
) -> None:
    """The caller asks then if the path is valid, and removes the files when it is not."""
    turn = await store.backend.writers.acquire() if point == "queue" else None
    gate = gates.closed[point] = threading.Event()

    async def write() -> None:
        async with store.db.transaction("write") as session:
            await session.execute("INSERT INTO t VALUES (1)")
            if point in ("rollback", "close"):
                raise ArithmeticError

    trial = Trial(store, 1)
    task = trial.start(write)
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
    assert trial.seen == (point == "commit")
    if how != "scope":
        # `asyncio` cancels once: a caller that hears only of an error goes on working.
        assert trial.end == "cancelled"


@pytest.mark.parametrize("point", ["connect", "begin", "commit", "rollback", "close"])
async def test_an_error_at_any_point_leaves_no_slot_taken(store: Store, gates: Gates, point: str) -> None:
    gates.failing.add(point)
    with pytest.raises((DatabaseError, ArithmeticError)):
        async with store.db.transaction() as session:
            await session.execute("INSERT INTO t VALUES (1)")
            if point in ("rollback", "close"):
                raise ArithmeticError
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

        async def write() -> None:
            async with store.db.transaction("one", time.monotonic() + patience) as session:
                await session.execute("INSERT INTO t VALUES (?)", (x,))
                await anyio.sleep(wait)
                if fails:
                    raise ArithmeticError

        task = trial.start(write)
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
    assert await store.is_unused()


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
    assert (refused, store.rows()) == ([1, 2], [])
    left = [thread for thread in threading.enumerate() if thread not in threads and "nyio" not in thread.name]
    for thread in left:
        await anyio.to_thread.run_sync(thread.join, 10)
    assert not [thread for thread in left if thread.is_alive()]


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
        async with store.db.transaction() as session:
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
