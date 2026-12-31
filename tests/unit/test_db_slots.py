"""A long wait for a connection of the store database names who had the connections (nixidae/nixidae#2281).

On dynhetz `AddToStore` of a valid path waited for seconds behind reads that nobody could name.
"""

from __future__ import annotations

import asyncio
import sqlite3
import time
from contextlib import closing
from functools import partial
from pathlib import Path
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, cast

import anyio
import pytest
import structlog
from anyio.lowlevel import checkpoint
from prometheus_client import REGISTRY

from nix_daemon_protocol.derived_path import DerivedPath
from nix_daemon_protocol.ids import StoreId
from pynixd import metrics
from pynixd.config import LocalSocketStoreSpec
from pynixd.goals.engine import GoalEngine
from pynixd.serde import BuildMode, BuildPathsRequest
from pynixd.serde.auth import Role
from pynixd.state import collect
from pynixd.store.local_engine_store import LocalEngineStore
from pynixd_store import db_slots
from pynixd_store.database import DatabaseBusy, DatabaseError
from pynixd_store.db_slots import DatabaseSlots
from tests._conftest.engines import sqlite_store
from tests._conftest.sqlite import sqlite_backend

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

    from pynixd.context import PynixdContext
    from pynixd_store.local_store_db import LocalStoreDB

pytestmark = pytest.mark.anyio

SIZE = 2


@pytest.fixture
async def slots() -> DatabaseSlots:
    # In the event loop: anyio drops a semaphore's `fast_acquire` when no loop runs.
    return DatabaseSlots(Path("/db.sqlite"), SIZE)


@pytest.fixture
async def db(tmp_path: Path) -> AsyncIterator[LocalStoreDB]:
    store = sqlite_store(tmp_path)
    await store.backend.probe()
    yield store
    await store.close_db_pool()


@pytest.fixture
def every_wait_is_long(monkeypatch: pytest.MonkeyPatch) -> None:
    """Each episode has the one report of its end, however slow the machine is."""
    monkeypatch.setattr(db_slots, "LONG_WAIT_S", 0.0)
    monkeypatch.setattr(db_slots, "REPORT_EVERY_S", 3600.0)


class Reports:
    """Takes the log's place, to wait for the reports of one event and not poll for them."""

    def __init__(self, event: str) -> None:
        self.event = event
        self.lines: list[dict[str, Any]] = []
        self.two = anyio.Event()

    def warning(self, event: str, **fields: Any) -> None:
        if event != self.event:
            return
        self.lines.append(fields)
        if len(self.lines) == 2:
            self.two.set()


@pytest.fixture
def timer_reports(monkeypatch: pytest.MonkeyPatch) -> Reports:
    """The reports of an episode that does not end, which come after a moment."""
    return _soon(monkeypatch, "db_slots_waited_for")


@pytest.fixture
def held_reports(monkeypatch: pytest.MonkeyPatch) -> Reports:
    """Those of a slot that is held for long."""
    return _soon(monkeypatch, "db_slots_held")


def _soon(monkeypatch: pytest.MonkeyPatch, event: str) -> Reports:
    reports = Reports(event)
    monkeypatch.setattr(db_slots, "log", reports)
    monkeypatch.setattr(db_slots, "LONG_WAIT_S", 0.01)
    monkeypatch.setattr(db_slots, "REPORT_EVERY_S", 0.05)
    return reports


def _reports(logs: list[Any]) -> list[Any]:
    return [entry for entry in logs if entry["event"] == "db_slots_waited_for"]


def _users(report: Any) -> dict[str, int]:
    return {user["who"]: user["checkouts"] for user in report["users"]}


async def a_long_pass(slots: DatabaseSlots, done: anyio.Event) -> None:
    checkout = await slots.acquire()
    try:
        await done.wait()
    finally:
        slots.release(checkout)


async def a_short_read(slots: DatabaseSlots) -> None:
    checkout = await slots.acquire()
    try:
        await checkpoint()
    finally:
        slots.release(checkout)


async def _is_unused(slots: DatabaseSlots) -> bool:
    """Every slot is there to take, and nothing of an episode is left."""
    waits = slots.waits
    taken = [await slots.acquire() for _ in range(slots.size)]
    for checkout in taken:
        slots.release(checkout)
    left = (slots.in_use, slots.waiting, slots._episode, slots._next_report)
    return slots.waits == waits and left == (0, 0, None, None)


@pytest.mark.usefixtures("every_wait_is_long")
async def test_long_holders_that_began_before_the_wait_are_named(slots: DatabaseSlots) -> None:
    done = anyio.Event()
    with structlog.testing.capture_logs() as logs:
        async with anyio.create_task_group() as tg:
            for _ in range(SIZE):
                tg.start_soon(a_long_pass, slots, done)
            await anyio.wait_all_tasks_blocked()
            tg.start_soon(a_short_read, slots)
            tg.start_soon(a_short_read, slots)
            await anyio.wait_all_tasks_blocked()
            assert (slots.in_use, slots.waiting) == (SIZE, 2)
            assert slots.longest_wait_s() > 0
            # Longer than a short read holds its slot on a busy machine: the report puts the longest holder first.
            await anyio.sleep(0.2)
            done.set()

    [report] = _reports(logs)
    assert report["log_level"] == "warning"
    assert _users(report)["a_long_pass"] == SIZE
    assert report["users"][0]["who"] == "a_long_pass"
    assert (report["waits"], report["most_waiting"], report["over"]) == (2, 2, True)
    assert report["longest_waiter"] == "a_short_read"
    # Only the time in the episode counts, not what the holders had before it.
    assert report["held_s"] <= SIZE * report["episode_s"] + 0.02
    assert await _is_unused(slots)


@pytest.mark.usefixtures("every_wait_is_long")
async def test_a_burst_of_short_reads_is_counted(slots: DatabaseSlots) -> None:
    reads = 3000
    with structlog.testing.capture_logs() as logs:
        async with anyio.create_task_group() as tg:
            for _ in range(reads):
                tg.start_soon(a_short_read, slots)

    [report] = _reports(logs)
    # The last read to wait ends the episode when it gets its slot, so it is no user of it.
    assert reads - SIZE <= _users(report)["a_short_read"] <= reads
    assert (report["waits"], report["most_waiting"]) == (reads - SIZE, reads - SIZE)
    assert slots.waits == reads - SIZE
    assert slots.waited_s >= slots.waits * report["longest_wait_s"] / 10
    assert await _is_unused(slots)


async def test_holders_that_never_finish_are_named(slots: DatabaseSlots, timer_reports: Reports) -> None:
    """Nobody comes and nobody goes, so only the timer can say it."""
    done = anyio.Event()
    async with anyio.create_task_group() as tg:
        for _ in range(SIZE):
            tg.start_soon(a_long_pass, slots, done)
        await anyio.wait_all_tasks_blocked()
        tg.start_soon(a_short_read, slots)
        with anyio.fail_after(30):
            await timer_reports.two.wait()
        first, second = timer_reports.lines[:2]
        done.set()

    for report in (first, second):
        assert not report["over"]
        assert _users(report) == {"a_long_pass": SIZE}
        assert (report["waits"], report["most_waiting"]) == (1, 1)
    assert second["longest_wait_s"] > first["longest_wait_s"]
    assert await _is_unused(slots)


async def a_query_that_never_ends(db: LocalStoreDB) -> None:
    await db.fetchall("WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n) SELECT i FROM n WHERE i < 0")


async def test_a_query_that_runs_is_named(db: LocalStoreDB, timer_reports: Reports) -> None:
    """Its task waits for SQLite's thread, so no running frame leads to it."""
    slots = sqlite_backend(db).slots
    async with anyio.create_task_group() as tg:
        for _ in range(slots.size):
            tg.start_soon(a_query_that_never_ends, db)
        await anyio.wait_all_tasks_blocked()
        tg.start_soon(a_short_read, slots)
        with anyio.fail_after(30):
            await timer_reports.two.wait()
        tg.cancel_scope.cancel()
    assert _users(timer_reports.lines[1]) == {"a_query_that_never_ends": slots.size}
    assert await _is_unused(slots)


async def test_a_short_wait_is_not_logged(slots: DatabaseSlots) -> None:
    with structlog.testing.capture_logs() as logs:
        async with anyio.create_task_group() as tg:
            for _ in range(10):
                tg.start_soon(a_short_read, slots)
    assert not _reports(logs)
    assert slots.waits == 10 - SIZE
    assert await _is_unused(slots)


async def test_many_short_waits_are_logged_by_their_sum(slots: DatabaseSlots, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(db_slots, "LONG_WAITS_S", 0.0)
    with structlog.testing.capture_logs() as logs:
        async with anyio.create_task_group() as tg:
            for _ in range(10):
                tg.start_soon(a_short_read, slots)
    [report] = _reports(logs)
    assert report["waits"] == 10 - SIZE
    assert report["longest_wait_s"] < db_slots.LONG_WAIT_S


async def test_a_cancelled_waiter_and_a_cancelled_holder_leave_no_slot_taken(slots: DatabaseSlots) -> None:
    done = anyio.Event()
    async with anyio.create_task_group() as holders:
        for _ in range(SIZE):
            holders.start_soon(a_long_pass, slots, done)
        await anyio.wait_all_tasks_blocked()
        async with anyio.create_task_group() as waiters:
            waiters.start_soon(a_short_read, slots)
            await anyio.wait_all_tasks_blocked()
            waiters.cancel_scope.cancel()
        assert (slots.in_use, slots.waiting) == (SIZE, 0)
        holders.cancel_scope.cancel()
    assert await _is_unused(slots)


async def test_a_slot_that_is_held_for_long_is_named_though_nobody_waits(
    slots: DatabaseSlots, held_reports: Reports
) -> None:
    done = anyio.Event()
    async with anyio.create_task_group() as tg:
        tg.start_soon(a_long_pass, slots, done)
        with anyio.fail_after(30):
            await held_reports.two.wait()
        done.set()
    first, second = held_reports.lines[:2]
    assert (first["held"], first["slots"], first["waiting"]) == (1, SIZE, 0)
    ((one,), (two,)) = first["holders"], second["holders"]
    assert (one["who"], two["who"]) == ("a_long_pass", "a_long_pass")
    # The age counts from the call, and not from the last report.
    assert one["held_s"] >= 0.04
    assert two["held_s"] >= one["held_s"] + 0.04


async def test_a_short_use_beside_a_look_is_not_named(slots: DatabaseSlots, held_reports: Reports) -> None:
    """The timer of an older use finds a new one, and looks again when that one is old."""
    checkout = await slots.acquire()
    await anyio.sleep(0.03)
    slots.release(checkout)
    began = time.monotonic()
    checkout = await slots.acquire()
    with anyio.fail_after(30):
        while not held_reports.lines:  # noqa: ASYNC110 -- the log tells nobody of the first line
            await anyio.sleep(0.001)
    assert time.monotonic() - began >= 0.045
    slots.release(checkout)


async def test_a_second_holder_is_named_as_soon_as_it_is_old(slots: DatabaseSlots) -> None:
    """The report of the first one must not put off the next look by a whole interval."""
    first, second = await slots.acquire(), await slots.acquire()
    now = time.monotonic()
    first.since, second.since = now - db_slots.REPORT_EVERY_S, now - db_slots.REPORT_EVERY_S + 4.0
    assert slots._next_look is not None
    slots._next_look.cancel()
    with structlog.testing.capture_logs() as logs:
        slots._look_at_the_holders()
    assert [len(line["holders"]) for line in logs] == [1]
    assert slots._next_look.when() - asyncio.get_running_loop().time() <= 4.01
    for checkout in (first, second):
        slots.release(checkout)


async def test_a_look_ends_when_nobody_has_a_slot(slots: DatabaseSlots, held_reports: Reports) -> None:
    slots.release(await slots.acquire())
    with anyio.fail_after(30):
        while slots._next_look is not None:  # noqa: ASYNC110 -- a timer tells nobody
            await anyio.sleep(0.01)
    assert held_reports.lines == []


async def test_a_look_goes_on_after_a_log_that_fails(slots: DatabaseSlots, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(db_slots, "REPORT_EVERY_S", 0.02)
    tried = 0

    def refuse(*_args: Any, **_fields: Any) -> None:
        nonlocal tried
        tried += 1
        raise OSError("the log is full")

    monkeypatch.setattr(db_slots, "log", SimpleNamespace(warning=refuse))
    loop = asyncio.get_running_loop()
    before = loop.get_exception_handler()
    loop.set_exception_handler(lambda _loop, _context: None)
    checkout = await slots.acquire()
    try:
        with anyio.fail_after(30):
            while tried < 2:  # noqa: ASYNC110 -- a timer tells nobody
                await anyio.sleep(0.01)
    finally:
        slots.release(checkout)
        loop.set_exception_handler(before)
    assert await _is_unused(slots)


async def test_a_write_has_its_own_name(db: LocalStoreDB, held_reports: Reports) -> None:
    """Of the turn and of its connection, and with the function that wants it."""
    done = anyio.Event()

    async def a_client() -> None:
        async with db.transaction("the_write"):
            await done.wait()

    backend = sqlite_backend(db)
    async with anyio.create_task_group() as tg:
        tg.start_soon(a_client)
        with anyio.fail_after(30):
            await held_reports.two.wait()
        assert [who for who, _ in backend.writers.holders()] == ["the_write for " + a_client.__qualname__]
        assert [who for who, _ in backend.slots.holders()] == ["the_write for " + a_client.__qualname__]
        done.set()


async def test_the_close_answers_all_who_wait_at_once(slots: DatabaseSlots) -> None:
    """The holders are still at work, and one that waits is shielded, as the leader of a shared read is."""
    taken = [await slots.acquire() for _ in range(SIZE)]
    refused = 0

    async def wait(until: float | None, *, shield: bool) -> None:
        nonlocal refused
        with anyio.CancelScope(shield=shield), pytest.raises(DatabaseError, match="is closed") as caught:
            await slots.acquire(until)
        # A busy database is asked again.
        assert not isinstance(caught.value, DatabaseBusy)
        refused += 1

    with anyio.fail_after(30):
        async with anyio.create_task_group() as tg:
            for shield in (False, True):
                tg.start_soon(partial(wait, None, shield=shield))
                tg.start_soon(partial(wait, time.monotonic() + 3600, shield=shield))
            await anyio.wait_all_tasks_blocked()
            slots.close()
            slots.close()
    assert (refused, slots.waiting, slots.in_use) == (4, 0, SIZE)
    for checkout in taken:
        slots.release(checkout)
    with pytest.raises(DatabaseError, match="is closed"):
        await slots.acquire()
    assert (slots.in_use, slots._episode, slots._next_report) == (0, None, None)


async def test_a_cancellation_at_the_close_wins(slots: DatabaseSlots) -> None:
    """`Task.cancel()` comes once, so a caller that saw only the error would go on working."""
    taken = [await slots.acquire() for _ in range(SIZE)]
    task = asyncio.create_task(slots.acquire())  # noqa: TID251 -- only `asyncio` calls `Task.cancel()`
    await anyio.wait_all_tasks_blocked()
    slots.close()
    task.cancel()
    await asyncio.wait({task})
    assert task.cancelled()
    for checkout in taken:
        slots.release(checkout)
    assert (slots.in_use, slots.waiting) == (0, 0)


async def test_a_waiter_cancelled_as_it_gets_the_slot_leaves_none_taken(slots: DatabaseSlots) -> None:
    taken = [await slots.acquire() for _ in range(SIZE)]
    async with anyio.create_task_group() as waiters:
        waiters.start_soon(a_short_read, slots)
        await anyio.wait_all_tasks_blocked()
        # The slot is the waiter's from here, and the cancellation comes before it runs.
        slots.release(taken.pop())
        waiters.cancel_scope.cancel()
    slots.release(taken.pop())
    assert await _is_unused(slots)


@pytest.mark.usefixtures("every_wait_is_long")
async def test_a_report_that_fails_leaves_no_slot_taken(slots: DatabaseSlots, monkeypatch: pytest.MonkeyPatch) -> None:
    def refuse(*_args: Any, **_fields: Any) -> None:
        raise OSError("the log is full")

    monkeypatch.setattr(db_slots, "log", SimpleNamespace(warning=refuse))
    done = anyio.Event()
    async with anyio.create_task_group() as holders:
        for _ in range(SIZE):
            holders.start_soon(a_long_pass, slots, done)
        await anyio.wait_all_tasks_blocked()
        holders.start_soon(_refused, slots)
        await anyio.wait_all_tasks_blocked()
        done.set()
    assert await _is_unused(slots)


async def _refused(slots: DatabaseSlots) -> None:
    with pytest.raises(OSError, match="the log is full"):
        await a_short_read(slots)


@pytest.mark.usefixtures("every_wait_is_long")
async def test_a_goal_that_waits_is_named_through_the_whole_store(db: LocalStoreDB, tmp_path: Path) -> None:
    """The read goes from the goal through the store's operations and its engine to the pool, as in the daemon."""
    paths = [f"/nix/store/{n:032d}-valid" for n in range(50)]
    with closing(sqlite3.connect(tmp_path / "db.sqlite")) as conn, conn:
        conn.executemany(
            "INSERT INTO ValidPaths (path, hash, registrationTime, narSize) VALUES (?, 'sha256:0', 1, 1)",
            [(path,) for path in paths],
        )
    store = LocalEngineStore(LocalSocketStoreSpec(store_id=StoreId("local"), store_path=tmp_path))
    store.engine.db = db
    ctx = cast("PynixdContext", SimpleNamespace(local_store=store, scheduler=None, stores={}))
    request = BuildPathsRequest(derived_paths=[DerivedPath(path) for path in paths], build_mode=BuildMode.NORMAL)

    slots = sqlite_backend(db).slots

    async def build() -> None:
        await GoalEngine(ctx, Role.ADMIN).build_paths(request)

    taken = [await slots.acquire() for _ in range(slots.size)]
    with structlog.testing.capture_logs() as logs:
        async with anyio.create_task_group() as tg:
            tg.start_soon(build)
            await anyio.wait_all_tasks_blocked()
            # One read for all the goals waits, not one for each.
            assert slots.waiting == 1
            for checkout in taken:
                slots.release(checkout)

    [report] = _reports(logs)
    assert report["longest_waiter"] == "NixTables._valid for EnsureDerivedPathGoal._ensure_opaque"


async def test_the_pool_counts_a_real_read(db: LocalStoreDB) -> None:
    slots = sqlite_backend(db).slots
    async with db.connection() as session:
        assert slots.in_use == 1
        assert await session.fetchone("SELECT 1") is not None
    assert await _is_unused(slots)


async def test_the_state_names_the_holders_and_needs_no_slot(db: LocalStoreDB, tmp_path: Path) -> None:
    store = LocalEngineStore(LocalSocketStoreSpec(store_id=StoreId("local"), store_path=tmp_path))
    store.engine.db = db
    ctx = cast("PynixdContext", SimpleNamespace(stores={store.store_id: store}))
    backend = sqlite_backend(db)
    done = anyio.Event()

    async def a_client() -> None:
        async with db.transaction("the_write"):
            await done.wait()

    async with anyio.create_task_group() as tg:
        tg.start_soon(a_client)
        await anyio.wait_all_tasks_blocked()
        while not backend.slots.in_use:
            await anyio.sleep(0.01)
        for _ in range(backend.slots.size - 1):
            tg.start_soon(a_long_pass, backend.slots, done)
        tg.start_soon(a_short_read, backend.slots)
        while not backend.slots.waiting:
            await anyio.sleep(0.01)
        rows = collect(ctx, ["database"]).database
        done.set()
    assert rows is not None
    pool, write = rows
    assert (pool.store, pool.kind, pool.in_use, pool.waiting) == ("local", "pool", pool.slots, 1)
    assert [row.who for row in pool.holders[1:]] == ["a_long_pass"] * (pool.slots - 1)
    assert (write.kind, write.slots, write.in_use, write.waiting) == ("write", 1, 1, 0)
    assert [row.who for row in write.holders] == ["the_write for " + a_client.__qualname__]


@pytest.mark.parametrize("kind", ["pool", "write"])
async def test_the_metrics_show_the_slots_of_the_database(db: LocalStoreDB, kind: str) -> None:
    metrics.STORE_DATABASES.register("test-db-slots", db)

    def value(name: str) -> float | None:
        return REGISTRY.get_sample_value(f"pynixd_store_db_{name}", {"store_id": "test-db-slots", "kind": kind})

    slots = sqlite_backend(db).writers if kind == "write" else sqlite_backend(db).slots
    taken = [await slots.acquire() for _ in range(slots.size)]
    async with anyio.create_task_group() as tg:
        tg.start_soon(a_short_read, slots)
        await anyio.wait_all_tasks_blocked()
        assert (value("slots"), value("slots_in_use"), value("slot_waiters")) == (slots.size, slots.size, 1)
        assert (value("slot_wait_seconds_max") or 0) > 0
        for checkout in taken:
            slots.release(checkout)
    assert (value("slots_in_use"), value("slot_waiters"), value("slot_waits_total")) == (0, 0, 1)
    assert (value("slot_wait_seconds_total") or 0) > 0
    kind = "write" if kind == "pool" else "pool"
    assert value("slot_waits_total") == 0


async def test_a_free_connection_costs_no_turn_of_the_event_loop(db: LocalStoreDB) -> None:
    """A small fetch uses the pool four times, a build of one line sixteen, and each turn is as long as the loop is busy."""
    backend = sqlite_backend(db)
    async with backend.acquire_conn():
        """The pool has one connection, open and with its pragmas set."""
    turns = 0

    async def count() -> None:
        nonlocal turns
        while True:
            await checkpoint()
            turns += 1

    async with anyio.create_task_group() as tg:
        tg.start_soon(count)
        await checkpoint()
        before = turns
        async with backend.acquire_conn():
            pass
        assert turns == before
        tg.cancel_scope.cancel()
