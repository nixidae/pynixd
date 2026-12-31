"""A slow operation says which wait made it slow. nixidae/nixidae#2405, ``docs/design/slow-operations.md``."""

from __future__ import annotations

import sqlite3
import time
from contextlib import closing
from typing import TYPE_CHECKING
from unittest.mock import MagicMock

import anyio
import anyio.to_thread
import pytest
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from structlog.testing import capture_logs

from pynixd import metrics, operation_parts
from pynixd.config import TracingSettings
from pynixd.goals import requests
from pynixd.operation_parts import Parts, PartsObserver, ThreadLimiter, TimedLimiter, opened, time_the_worker_threads
from pynixd.tracing import SessionIdentity
from pynixd.tracing_otel import OtelTracing
from pynixd_store import sqlite_db
from pynixd_store.coalesce import CoalescedReads
from pynixd_store.database import DatabaseBusy
from pynixd_store.local_store_db import LocalStoreDB
from pynixd_store.parts import Kind, Part, observe, tell, timed
from tests._conftest.sqlite import sqlite_backend

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Iterator
    from pathlib import Path

    from opentelemetry.sdk.trace import ReadableSpan

    from pynixd_store.database import Session

SLOW = 0.2
"""``tracing.slow_op_seconds`` here."""
WHO = SessionIdentity(session="s", user="u", role="user", transport="unix", pid=None)


@pytest.fixture
def told() -> Iterator[list[Part]]:
    heard: list[Part] = []
    observe(heard.append)
    yield heard
    observe(None)


class Traced:
    def __init__(self) -> None:
        self.exporter = InMemorySpanExporter()
        self.tracing = OtelTracing.start(TracingSettings(slow_op_seconds=SLOW), self.exporter)
        observe(PartsObserver(self.tracing, SLOW))

    def spans(self) -> list[ReadableSpan]:
        self.tracing.provider.force_flush()
        return list(self.exporter.get_finished_spans())


@pytest.fixture
def traced() -> Iterator[Traced]:
    it = Traced()
    yield it
    observe(None)
    it.tracing.close()


@pytest.fixture
def db_file(tmp_path: Path) -> Path:
    path = tmp_path / "db.sqlite"
    with closing(sqlite3.connect(path)) as conn, conn:
        conn.execute("PRAGMA journal_mode = WAL")
        conn.execute("CREATE TABLE t (x INTEGER)")
    return path


@pytest.fixture
async def db(db_file: Path) -> AsyncIterator[LocalStoreDB]:
    """Closed also after a failed test: the thread of an open connection keeps pytest from its end."""
    db = LocalStoreDB(db_path=db_file, store_path=db_file.parent, read_only=False, drv_hash_interval=60.0)
    try:
        yield db
    finally:
        await db.close_db_pool()


def _part(seconds: float, kind: Kind = Kind.SQLITE, name: str = "f") -> Part:
    return Part(name, seconds, {kind: seconds}, "db.sqlite")


# --- What the database tells ---
# Each test plants one wait and looks for it in its own kind. The kinds of real work can take longer on a busy host.


@pytest.mark.parametrize("whole", [False, True])
async def test_the_turn_the_lock_and_the_connection_are_told_apart(
    db: LocalStoreDB, db_file: Path, told: list[Part], whole: bool
) -> None:
    backend = sqlite_backend(db)

    async def insert(session: Session) -> None:
        await session.execute("INSERT INTO t VALUES (1)")

    async def write(name: str) -> None:
        if whole:
            await db.run_write(name, insert)
            return
        async with db.backend.transaction(name) as session:
            await insert(session)

    async with anyio.create_task_group() as tg, db.backend.transaction("first"):
        tg.start_soon(write, "second")
        await anyio.sleep(0.1)
    second = next(part for part in told if part.name == "second")
    assert second.spent[Kind.WRITE_QUEUE] >= 0.05
    assert second.error is None
    assert second.behind is not None
    assert next(part for part in told if part.name == "first").behind is None

    told.clear()
    with closing(sqlite3.connect(db_file, isolation_level=None)) as other:
        other.execute("BEGIN IMMEDIATE")
        async with anyio.create_task_group() as tg:
            tg.start_soon(write, "locked out")
            await anyio.sleep(0.4)
            other.execute("COMMIT")
    (locked_out,) = told
    # The pauses between two tries are in it.
    assert locked_out.spent[Kind.WRITE_LOCK] >= 0.35

    told.clear()
    async with anyio.create_task_group() as tg:
        places = [await backend.slots.acquire() for _ in range(backend.slots.size)]
        tg.start_soon(lambda: db.fetchall("SELECT x FROM t"))
        await anyio.sleep(0.1)
        for place in places:
            backend.slots.release(place)
    (reader,) = told
    assert reader.spent[Kind.CONNECTION] >= 0.05
    assert not reader.spent.get(Kind.WRITE_QUEUE)

    told.clear()
    async with db.connection() as session:
        await session.fetchall("SELECT x FROM t")
        await anyio.sleep(0.1)
    assert told[0].spent[Kind.CALLER] >= 0.05


async def test_the_time_of_a_whole_write_is_sqlites(db: LocalStoreDB, db_file: Path, told: list[Part]) -> None:
    """Also after a wait for the lock, and the parts add up to the whole."""

    async def slow(session: Session) -> None:
        await session.execute("INSERT INTO t VALUES (1)")
        time.sleep(0.2)  # noqa: ASYNC251 -- in the thread of the connection

    async def run() -> None:
        await db.run_write("slow", slow)

    with closing(sqlite3.connect(db_file, isolation_level=None)) as other:
        other.execute("BEGIN IMMEDIATE")
        async with anyio.create_task_group() as tg:
            tg.start_soon(run)
            await anyio.sleep(0.4)
            other.execute("COMMIT")
    (part,) = told
    assert part.spent[Kind.WRITE_LOCK] >= 0.35
    assert part.spent[Kind.SQLITE] >= 0.2
    assert sum(part.spent.values()) == pytest.approx(part.seconds, abs=0.02)


async def test_a_write_that_never_gets_the_lock_is_told(
    db: LocalStoreDB, db_file: Path, told: list[Part], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(sqlite_db, "_POOL_BUSY_S", 0.3)
    with closing(sqlite3.connect(db_file, isolation_level=None)) as other:
        other.execute("BEGIN IMMEDIATE")
        with pytest.raises(DatabaseBusy):
            async with db.backend.transaction("w"):
                pass
    (part,) = told
    assert (part.name, part.error) == ("w", "DatabaseBusy")
    assert part.spent[Kind.WRITE_LOCK] >= 0.2


@pytest.mark.parametrize("wait", ["turn", "connection", "statement"])
async def test_a_caller_that_leaves_is_told_and_takes_no_place(db: LocalStoreDB, told: list[Part], wait: str) -> None:
    backend = sqlite_backend(db)
    slow = "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n LIMIT 100000000) SELECT count(*) FROM n"
    places = []
    if wait == "turn":
        places = [(backend.writers, await backend.writers.acquire())]
    elif wait == "connection":
        places = [(backend.slots, await backend.slots.acquire()) for _ in range(backend.slots.size)]

    async def use() -> None:
        with anyio.move_on_after(0.15):
            if wait == "turn":
                async with db.backend.transaction("w"):
                    pass
            else:
                await db.fetchall(slow)

    # A task of its own: this one has the places.
    async with anyio.create_task_group() as tg:
        tg.start_soon(use)
    for slots, place in places:
        slots.release(place)

    (part,) = told
    assert part.error == "CancelledError"
    kinds = {"turn": Kind.WRITE_QUEUE, "connection": Kind.CONNECTION, "statement": Kind.SQLITE}
    assert part.spent[kinds[wait]] >= 0.1
    assert part.name != "unknown"
    assert (backend.slots.in_use, backend.writers.in_use) == (0, 0)
    async with db.backend.transaction("after"):
        pass


async def test_an_observer_that_raises_harms_no_write(db: LocalStoreDB) -> None:
    def broken(part: Part) -> None:
        raise RuntimeError(part.name)

    observe(broken)
    try:
        with capture_logs() as logs:
            for _ in range(2):
                async with db.backend.transaction("w") as session:
                    await session.execute("INSERT INTO t VALUES (1)")
            assert await db.fetchall("SELECT count(*) FROM t") == [(2,)]
    finally:
        observe(None)
    assert [line["event"] for line in logs] == ["part_not_observed"]


async def test_who_waits_for_a_read_of_another_is_told(told: list[Part]) -> None:
    async def read(keys: list[int]) -> dict[int, int]:
        await anyio.sleep(0.05)
        return {key: key for key in keys}

    reads = CoalescedReads(read)
    async with anyio.create_task_group() as tg:
        for key in range(3):
            tg.start_soon(reads.get, key)
    # The second waits for the first and then reads, the third waits for both.
    assert [set(part.spent) for part in told] == [{Kind.SHARED_READ}] * 2
    assert sorted(round(part.seconds, 2) for part in told)[1] >= 0.1


# --- The limiters ---


async def test_a_wait_for_a_thread_and_the_time_in_it(told: list[Part]) -> None:
    limiter = ThreadLimiter(1)
    async with anyio.create_task_group() as tg:
        for _ in range(2):
            tg.start_soon(lambda: anyio.to_thread.run_sync(time.sleep, 0.05, limiter=limiter))
    waits = [part for part in told if Kind.WORKER_THREAD in part.spent]
    works = [part for part in told if Kind.IN_THREAD in part.spent]
    assert [part.seconds >= 0.04 for part in waits] == [True]
    assert [part.seconds >= 0.04 for part in works] == [True, True]
    assert {part.name for part in works} == {"thread builtin_function_or_method"}
    assert not limiter._since


async def test_a_cancelled_wait_for_a_place_is_told_and_keeps_none(told: list[Part]) -> None:
    limiter = TimedLimiter(1, Kind.IMPORT_SLOT)
    async with limiter, anyio.create_task_group() as tg:

        async def ask() -> None:
            with anyio.move_on_after(0.03):
                await limiter.acquire()

        tg.start_soon(ask)
    assert [(part.name, part.error) for part in told] == [("import slot", "CancelledError")]
    assert (limiter.borrowed_tokens, limiter.statistics().tasks_waiting) == (0, 0)


async def test_a_timed_body_is_one_wait_well_or_not(told: list[Part]) -> None:
    with timed("store answer", Kind.STORE_ANSWER):
        await anyio.sleep(0.03)
    with pytest.raises(OSError, match="gone"), timed("store answer", Kind.STORE_ANSWER):
        raise OSError("gone")
    assert [(part.name, set(part.spent), part.error) for part in told] == [
        ("store answer", {Kind.STORE_ANSWER}, None),
        ("store answer", {Kind.STORE_ANSWER}, "OSError"),
    ]
    # uvloop counts whole milliseconds, so a sleep can end one early.
    assert told[0].seconds >= 0.02


async def test_the_pool_of_this_loop_is_timed() -> None:
    """An anyio that keeps its default limiter elsewhere would turn this off, and nothing else would show it."""
    before = anyio.to_thread.current_default_thread_limiter().total_tokens
    time_the_worker_threads()
    limiter = anyio.to_thread.current_default_thread_limiter()
    assert isinstance(limiter, ThreadLimiter)
    assert limiter.total_tokens == before
    time_the_worker_threads()
    assert anyio.to_thread.current_default_thread_limiter() is limiter


# --- Where a part goes ---


async def test_a_slow_operation_shows_its_waits(traced: Traced) -> None:
    op = traced.tracing.op("EnsurePath", WHO)

    async def later() -> None:
        tell(_part(0.05, Kind.CONNECTION, "child"))

    with op.parts():
        async with anyio.create_task_group() as tg:
            tg.start_soon(later)
        tell(_part(0.001, Kind.CONNECTION, "short"))
        # A timer of uvloop fires up to 1 ms early.
        await anyio.sleep(SLOW + 0.01)
    op.ended()

    spans = {span.name: span for span in traced.spans()}
    assert set(spans) == {"EnsurePath", "db child"}
    attributes = spans["EnsurePath"].attributes or {}
    assert attributes["pynixd.parts.connection_ms"] == 51
    assert attributes["pynixd.parts.db_uses"] == 2
    parent = spans["db child"].parent
    assert parent is not None
    assert parent.span_id == spans["EnsurePath"].context.span_id  # type: ignore[union-attr]  # a finished span has one


async def test_a_fast_operation_makes_no_span(traced: Traced) -> None:
    op = traced.tracing.op("IsValidPath", WHO)
    with op.parts():
        tell(_part(0.05))
    op.ended()
    assert traced.spans() == []


async def test_a_span_shows_only_the_longest(traced: Traced) -> None:
    op = traced.tracing.op("BuildPaths", WHO, always=True)
    with op.parts():
        for n in range(operation_parts.MOST_SHOWN + 5):
            tell(_part(0.03 + n / 1000, name=str(n)))
    op.ended()
    children = [span.name for span in traced.spans() if span.name != "BuildPaths"]
    assert children == [f"db {n}" for n in range(5, operation_parts.MOST_SHOWN + 5)]


async def test_a_root_goal_and_its_operation_both_count(traced: Traced) -> None:
    del traced
    operation = Parts()
    goal = Parts(operation)
    with opened(goal):
        tell(_part(0.05))
    goal.end()
    with opened(goal):
        tell(_part(0.05))
    assert goal.sums()["pynixd.parts.sqlite_ms"] == 50
    assert operation.sums()["pynixd.parts.sqlite_ms"] == 100


async def test_a_task_that_outlives_its_operation_is_a_trace_of_its_own(traced: Traced) -> None:
    op = traced.tracing.op("BuildPaths", WHO, always=True)
    with op.parts():
        op.ended()
        tell(_part(SLOW, name="late"))
        tell(_part(SLOW / 2, name="late and fast"))
    spans = {span.name: span for span in traced.spans()}
    assert set(spans) == {"BuildPaths", "db late"}
    assert spans["db late"].parent is None
    assert "pynixd.parts.sqlite_ms" not in (spans["BuildPaths"].attributes or {})


def _uses(result: str) -> float:
    return float(metrics.DB_USES.labels(db="db.sqlite", use="counted", result=result)._value.get())


async def test_every_use_is_counted(traced: Traced) -> None:
    del traced
    before = [_uses(result) for result in ("ok", "failed", "cancelled")]
    for error in (None, "DatabaseBusy", "CancelledError"):
        tell(_part(0.001, name="counted")._replace(error=error))
    assert [_uses(result) for result in ("ok", "failed", "cancelled")] == [n + 1 for n in before]


async def test_no_part_of_the_database_has_a_value(db: LocalStoreDB, told: list[Part]) -> None:
    """A trace leaves the machine: the name of a use is a function, never the text of a statement."""
    await db.execute("INSERT INTO t VALUES (?)", (424242,))
    await db.fetchall("SELECT x FROM t WHERE x = 424242")
    assert len(told) == 2
    assert not any("424242" in repr(part) or "SELECT" in repr(part) for part in told)


async def test_a_root_goal_that_is_cancelled_takes_no_more(traced: Traced, monkeypatch: pytest.MonkeyPatch) -> None:
    """A shared import runs on in the context of the client that left."""
    left = anyio.Event()

    async def shared() -> None:
        await left.wait()
        tell(_part(SLOW, name="shared"))

    async with anyio.create_task_group() as others:

        async def forever(goal: object, stop: anyio.Event) -> None:
            del goal, stop
            others.start_soon(shared)
            await anyio.sleep_forever()

        monkeypatch.setattr(requests, "_the_result_unless_it_stops", forever)
        root = MagicMock(spec=requests.BuildPathsWithResultsGoal, client=None)
        root._goal_order.return_value = [0]
        root._build_slots.return_value = 1
        root.engine = MagicMock()
        with anyio.move_on_after(0.05):
            await requests.BuildPathsWithResultsGoal._run_the_root_goals(root, [MagicMock()])
        left.set()
    assert [span.name for span in traced.spans()] == ["db shared"]


async def test_work_in_a_thread_of_no_operation_is_no_trace(traced: Traced) -> None:
    tell(Part("thread f", 60.0, {Kind.IN_THREAD: 60.0}))
    assert traced.spans() == []
