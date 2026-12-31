"""Writes that nobody waits for let the others go first, and are written once each (nixidae/nixidae#2497)."""

from __future__ import annotations

import asyncio
import random
import sqlite3
import time
from contextlib import asynccontextmanager
from itertools import pairwise
from typing import TYPE_CHECKING

import anyio
import pytest
from prometheus_client import REGISTRY
from structlog.testing import capture_logs

from pynixd import metrics
from pynixd_store import soon_writes
from pynixd_store.background import Background
from pynixd_store.database import DatabaseBusy, DatabaseError, LeaseLost
from pynixd_store.local_store_db import LocalStoreDB
from tests._conftest.sqlite import sqlite_backend

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Callable
    from pathlib import Path

    from pynixd_store.database import Session, Write
    from pynixd_store.db_slots import DatabaseSlots

pytestmark = pytest.mark.anyio

ADD = "INSERT INTO t VALUES (?)"
SLOW = "INSERT INTO t WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 400000) SELECT max(i) FROM n"


class Store:
    """A database with one table, and a connection that sees it as another process does."""

    def __init__(self, where: Path) -> None:
        path = where / "db.sqlite"
        self.other = sqlite3.connect(path, isolation_level=None, timeout=0)
        self.other.execute("PRAGMA journal_mode = WAL")
        self.other.execute("CREATE TABLE t (x INTEGER)")
        self.db = LocalStoreDB(path, where, read_only=False, reference_flush_interval=60.0)
        self.db.synchronous = "OFF"

    @property
    def writers(self) -> DatabaseSlots:
        return sqlite_backend(self.db).writers

    def soon(self, *xs: int) -> None:
        for x in xs:
            self.db.execute_soon(ADD, (x,), name="soon")

    def rows(self) -> list[int]:
        return [row[0] for row in self.other.execute("SELECT x FROM t ORDER BY rowid")]

    @asynccontextmanager
    async def running(self) -> AsyncIterator[None]:
        """The loop of the queue runs for the block."""
        async with anyio.create_task_group() as tg:
            tg.start_soon(self.db.soon.run)
            yield
            tg.cancel_scope.cancel()


@pytest.fixture
async def store(tmp_path: Path) -> AsyncIterator[Store]:
    made = Store(tmp_path)
    yield made
    await made.db.close_db_pool()
    made.other.close()


async def _written(store: Store, seconds: float = 10.0) -> None:
    with anyio.fail_after(seconds):
        await store.db.soon.empty()


async def test_it_answers_at_once_and_waits_for_the_write_that_runs(store: Store) -> None:
    async with store.running():
        turn = await store.writers.acquire()
        store.soon(1, 2)
        assert store.db.soon.waiting == 2
        await anyio.sleep(0.1)
        assert store.rows() == []
        store.writers.release(turn)
        await _written(store, 3.0)
    assert store.rows() == [1, 2]
    assert store.writers.in_use == 0


async def test_a_write_that_asks_later_goes_first(store: Store) -> None:
    """The statement stands at the gate, and not in the queue of the writers."""

    async def one_after_the_other(xs: tuple[int, ...]) -> None:
        for x in xs:
            await store.db.execute(ADD, (x,))

    async with store.running():
        turn = await store.writers.acquire()
        store.soon(1)
        await anyio.wait_all_tasks_blocked()
        assert store.writers.waiting == 0
        async with anyio.create_task_group() as tg:
            for more in ((2, 4), (3,)):
                tg.start_soon(one_after_the_other, more)
                await anyio.wait_all_tasks_blocked()
            store.writers.release(turn)
        await _written(store, 3.0)
    assert store.rows() == [2, 3, 4, 1], "4 asked when 3 was the only one that waited"


@pytest.mark.parametrize(
    ("how", "granted"),
    [("task", False), ("task", True), ("scope", False), ("scope", True), ("patience", False)],
    ids=["task-in-the-queue", "task-with-its-turn", "scope-in-the-queue", "scope-with-its-turn", "patience"],
)
async def test_one_that_gives_up_the_turn_wakes_the_queue(store: Store, how: str, granted: bool) -> None:
    """It gives its place back inside `anyio`, and nothing else would tell the statement for five seconds."""
    own = anyio.CancelScope()

    async def waits() -> None:
        with own:
            try:
                got = await store.writers.acquire(time.monotonic() + (0.05 if how == "patience" else 30))
            except DatabaseError:
                return
            store.writers.release(got)  # A scope does not stop one that has its turn.

    turn = await store.writers.acquire()
    task = asyncio.create_task(waits())  # noqa: TID251 -- only `asyncio` calls `Task.cancel()`
    await anyio.wait_all_tasks_blocked()
    async with store.running():
        store.soon(1)
        await anyio.wait_all_tasks_blocked()
        if granted:
            store.writers.release(turn)
        if how == "task":
            task.cancel()
        elif how == "scope":
            own.cancel()
        await asyncio.wait({task})
        if not granted:
            store.writers.release(turn)
        await _written(store, 3.0)
    assert store.rows() == [1]
    assert store.writers.in_use == 0


async def test_one_that_gives_up_last_wakes_the_queue(store: Store) -> None:
    """The holder is gone when the one behind it gives up, so `release` never sees an empty queue."""
    turn = await store.writers.acquire()
    task = asyncio.create_task(store.writers.acquire())  # noqa: TID251 -- as above
    await anyio.wait_all_tasks_blocked()
    async with store.running():
        store.soon(1)
        await anyio.wait_all_tasks_blocked()
        store.writers.release(turn)
        task.cancel()
        await _written(store, 3.0)
    assert task.cancelled()


async def test_the_close_refuses_a_statement_at_the_gate_at_once(store: Store) -> None:
    turn = await store.writers.acquire()
    async with store.running():
        store.soon(1)
        await anyio.wait_all_tasks_blocked()
        store.writers.close()
        await _written(store, 3.0)
    assert store.db.soon.dropped == 1
    store.writers.release(turn)


async def test_a_store_that_never_rests_writes_all_after_one_wait(
    store: Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The time counts from when a statement was put in: twenty of them do not wait twenty times."""
    monkeypatch.setattr(soon_writes, "ASIDE_S", 1.0)

    async def busy() -> None:
        while True:
            await store.db.execute(ADD, (0,))

    async with store.running(), anyio.create_task_group() as tg:
        for _ in range(3):
            tg.start_soon(busy)
        await anyio.sleep(0.05)
        asked = time.monotonic()
        store.soon(*range(1, 21))
        while store.db.soon.waiting == 20:
            await anyio.sleep(0.005)
        assert time.monotonic() - asked >= 1.0
        await _written(store, 60.0)
        tg.cancel_scope.cancel()
    rows = store.rows()
    assert [x for x in rows if x] == list(range(1, 21))
    # Then each has its place in the queue of the writers, behind the three others. In a second there are more of them.
    places = [place for place, x in enumerate(rows) if x]
    assert max(after - before for before, after in pairwise(places)) <= 4


@pytest.mark.parametrize("how", ["scope", "task"])
async def test_a_statement_that_ran_in_a_cancelled_loop_does_not_run_again(store: Store, how: str) -> None:
    scope = anyio.CancelScope()

    async def run() -> None:
        with scope:
            await store.db.soon.run()

    task = asyncio.create_task(run())  # noqa: TID251 -- as above
    store.db.execute_soon(SLOW)
    store.soon(2)
    while not store.writers.in_use:
        await anyio.sleep(0)
    await anyio.sleep(0.01)
    assert store.db.soon.waiting == 2, "it still runs"
    if how == "task":
        task.cancel()
    else:
        scope.cancel()
    await asyncio.wait({task})
    await store.db.soon.drain(time.monotonic() + 10)
    assert store.rows() == [400_000, 2]


async def test_a_statement_with_an_error_does_not_stop_the_next(store: Store, monkeypatch: pytest.MonkeyPatch) -> None:
    async def a_pass() -> None:
        store.db.execute_soon("INSERT INTO nowhere VALUES (1)")

    with capture_logs() as logs:
        async with store.running():
            await a_pass()
            await a_pass()
            store.soon(1)
            await _written(store)
            assert store.rows() == [1]
            assert store.db.soon.dropped == 2
            monkeypatch.setattr(store.db.soon, "_log_from", 0.0)
            await a_pass()
            await _written(store)
    # One line in a minute, with the count of all.
    said = [line for line in logs if line["event"] == "db_soon_dropped"]
    assert [line["dropped"] for line in said] == [1, 3]
    assert said[0]["writer"] == a_pass.__qualname__
    assert "nowhere" in said[0]["error"]


async def test_a_full_queue_drops_the_next(store: Store, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(soon_writes, "MOST", 3)
    store.soon(1, 2, 3, 4)
    assert (store.db.soon.waiting, store.db.soon.dropped) == (3, 1)
    await store.db.soon.drain(time.monotonic() + 10)
    assert store.rows() == [1, 2, 3]


async def test_a_lock_of_another_process_loses_nothing(store: Store, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(soon_writes, "_AGAIN_S", 0.01)
    real, tries = store.db.run_write, 0

    async def impatient[T](
        name: str, write: Write[T], _until: float | None = None, committed: Callable[[T], None] | None = None
    ) -> T:
        nonlocal tries
        tries += 1
        return await real(name, write, time.monotonic() + 0.1, committed)

    store.other.execute("BEGIN IMMEDIATE")
    store.soon(1, 2)
    with pytest.raises(DatabaseBusy):
        await store.db.soon.drain(time.monotonic() + 0.1)
    assert store.db.soon.waiting == 2
    monkeypatch.setattr(store.db, "run_write", impatient)
    async with store.running():
        with anyio.fail_after(20):
            while tries < 3:
                await anyio.sleep(0.01)
        store.other.execute("ROLLBACK")
        await _written(store)
    assert store.rows() == [1, 2]
    assert store.db.soon.dropped == 0


async def test_the_close_writes_what_waits(store: Store) -> None:
    """For a database that never began a loop."""
    store.soon(1, 2)
    await store.db.close()
    assert store.rows() == [1, 2]


async def test_the_close_writes_what_stands_at_the_gate(store: Store) -> None:
    background = Background("test")
    async with background.running(), anyio.create_task_group() as tg:
        store.db.start(background)
        turn = await store.writers.acquire()
        store.soon(1, 2)
        await anyio.wait_all_tasks_blocked()
        tg.start_soon(store.db.close)
        await anyio.wait_all_tasks_blocked()
        assert store.rows() == []
        store.writers.release(turn)
    assert store.rows() == [1, 2]


async def test_the_loop_of_the_store_runs_it(store: Store) -> None:
    background = Background("test")
    async with background.running():
        store.db.start(background)
        store.soon(1)
        await _written(store)
        assert store.rows() == [1]
        turn = await store.writers.acquire()
        store.soon(2)
        await anyio.wait_all_tasks_blocked()
        store.writers.release(turn)
        await store.db.close()
    assert store.rows() == [1, 2]


async def test_a_store_that_does_not_write_takes_nothing(tmp_path: Path, store: Store) -> None:
    reader = LocalStoreDB(tmp_path / "db.sqlite", tmp_path, read_only=True, reference_flush_interval=60.0)
    reader.execute_soon(ADD, (1,))
    assert reader.soon.waiting == 0
    await reader.close()
    await store.db.close()
    store.soon(1)
    assert store.db.soon.waiting == 0


async def test_each_engine_runs_it_and_a_lost_lease_ends_nothing(
    store_db: LocalStoreDB, monkeypatch: pytest.MonkeyPatch
) -> None:
    """PostgreSQL has many writers, and no turn to wait for."""
    await store_db.execute("CREATE TABLE soon (x INTEGER)")
    real, lost = store_db.run_write, True

    async def write[T](
        name: str, write: Write[T], until: float | None = None, committed: Callable[[T], None] | None = None
    ) -> T:
        nonlocal lost
        if lost:
            lost = False
            raise LeaseLost("another instance has it")
        return await real(name, write, until, committed)

    monkeypatch.setattr(store_db, "run_write", write)
    try:
        async with anyio.create_task_group() as tg:
            tg.start_soon(store_db.soon.run)
            for x in (1, 2, 3):
                store_db.execute_soon(f"INSERT INTO soon VALUES ({x})")
            with anyio.fail_after(10):
                await store_db.soon.empty()
            tg.cancel_scope.cancel()
        assert store_db.soon.dropped == 1
        assert [row[0] for row in await store_db.fetchall("SELECT x FROM soon ORDER BY x")] == [2, 3]
    finally:
        await store_db.execute("DROP TABLE soon")


async def test_the_metrics_show_what_waits_and_what_was_lost(store: Store, monkeypatch: pytest.MonkeyPatch) -> None:
    metrics.STORE_DATABASES.register("test-soon", store.db)
    monkeypatch.setattr(soon_writes, "MOST", 2)
    store.soon(1, 2, 3)
    values = [
        REGISTRY.get_sample_value(f"pynixd_store_db_soon_{name}", {"store_id": "test-soon"})
        for name in ("waiting", "dropped_total")
    ]
    assert values == [2, 1]


@pytest.mark.parametrize("seed", range(12))
async def test_at_any_moment_each_statement_is_written_once_and_in_order(store: Store, seed: int) -> None:
    """Beside writes that leave in every way, and with a loop that ends at a random moment."""
    rnd = random.Random(seed)
    turns: list[float] = []
    waits: list[tuple[float, float]] = []
    put: list[int] = []
    real = store.db.run_write

    async def spied[T](
        name: str, write: Write[T], until: float | None = None, committed: Callable[[T], None] | None = None
    ) -> T:
        async def noted(session: Session) -> T:
            if name == "soon":
                turns.append(time.monotonic())
            return await write(session)

        return await real(name, noted, until, committed)

    store.db.run_write = spied  # type: ignore[method-assign]  # a spy of this test alone

    async def ordinary(x: int, scope: anyio.CancelScope) -> None:
        asked = time.monotonic()

        async def write(session: Session) -> None:
            waits.append((asked, time.monotonic()))
            await session.execute(ADD, (-x,))

        with scope:
            try:
                await store.db.run_write("ordinary", write, asked + rnd.choice([0.004, 30.0]))
            except DatabaseError:
                return

    loop_scope = anyio.CancelScope()

    async def loop() -> None:
        with loop_scope:
            await store.db.soon.run()

    runs = asyncio.create_task(loop())  # noqa: TID251 -- as above
    others: list[asyncio.Task[None]] = []
    for x in range(1, 80):
        if rnd.random() < 0.5:
            store.soon(x)
            put.append(x)
        else:
            scope = anyio.CancelScope()
            others.append(task := asyncio.create_task(ordinary(x, scope)))  # noqa: TID251 -- as above
            ways: list[Callable[[], object]] = [task.cancel, scope.cancel, int]
            asyncio.get_running_loop().call_later(rnd.uniform(0, 0.006), rnd.choice(ways))
        if rnd.random() < 0.6:
            await anyio.sleep(rnd.uniform(0, 0.003))
    if to_the_end := bool(seed % 2):
        await asyncio.wait(others)
        await _written(store)
    loop_scope.cancel()
    await asyncio.wait({runs})
    await store.db.soon.drain(time.monotonic() + 20)
    await asyncio.wait(others)
    assert [x for x in store.rows() if x > 0] == put
    if to_the_end:
        behind = [sum(asked < turn < began for turn in turns) for asked, began in waits]
        assert max(behind, default=0) <= 1, "an ordinary write waits for one of them at most"
    assert store.writers.in_use == 0
