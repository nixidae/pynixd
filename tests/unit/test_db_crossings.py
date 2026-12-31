"""One line a minute says where the time of the database's calls goes. nixidae/nixidae#2364."""

from __future__ import annotations

import os
import sqlite3
import subprocess
import sys
import time
from contextlib import closing
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any

import anyio
import pytest
from structlog.testing import capture_logs

from pynixd.filters import scheduler_focus
from pynixd_store import crossings, thread_clock
from pynixd_store.local_store_db import LocalStoreDB

if TYPE_CHECKING:
    from collections.abc import Callable
    from pathlib import Path

    from pynixd_store.crossings import Use
    from pynixd_store.database import Session


def _db(tmp_path: Path) -> LocalStoreDB:
    path = tmp_path / "db.sqlite"
    with closing(sqlite3.connect(path)) as conn, conn:
        conn.execute("CREATE TABLE t (x INTEGER)")
    return LocalStoreDB(db_path=path, store_path=tmp_path, read_only=False, drv_hash_interval=60.0)


async def test_a_minute_gives_one_line_by_kind(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    db = _db(tmp_path)
    with capture_logs() as logs:
        async with db.backend.transaction("register_valid_paths") as session:
            await session.execute("INSERT INTO t VALUES (1)")
            time.sleep(0.03)  # noqa: ASYNC251 -- the event loop is busy, which only the last part may show
        await db.fetchall("SELECT x FROM t")
        assert logs == []

        monkeypatch.setattr(crossings, "REPORT_EVERY_S", 0.0)
        await db.fetchall("SELECT x FROM t")
    await db.close_db_pool()

    (line,) = logs
    assert (line["event"], line["uses"]) == ("db_crossings", 3)
    kinds = {kind["kind"]: kind for kind in line["kinds"]}
    write = kinds.pop("register_valid_paths")
    # BEGIN with its pragmas, the insert and COMMIT are one call each. The pragma of a new connection is two, with the close
    # of its cursor.
    assert (write["uses"], write["calls"]) == (1, 5)
    parts = sum(write[f"{part}_ms"][2] for part in ("to_thread", "sqlite", "back", "lock"))
    assert write["held_ms"][2] - parts >= 29
    assert write["locked_ms"][2] >= 30
    assert 0 < write["commit_ms"][2] <= write["sqlite_ms"][2]
    ((_, read),) = kinds.items()
    assert read["uses"] == 2


async def test_a_whole_write_is_one_call(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    db = _db(tmp_path)
    # The connection is made here, with its pragmas.
    async with db.backend.transaction("first"):
        pass

    async def write(session: Session) -> None:
        for _ in range(5):
            await session.execute("INSERT INTO t VALUES (1)")
        time.sleep(0.03)  # noqa: ASYNC251 -- in the thread of the connection

    monkeypatch.setattr(crossings, "REPORT_EVERY_S", 0.0)
    with capture_logs() as logs:
        await db.run_write("register_valid_paths", write)
    await db.close_db_pool()

    (line,) = logs
    (kind,) = [kind for kind in line["kinds"] if kind["kind"] == "register_valid_paths"]
    assert (kind["uses"], kind["calls"]) == (1, 1)
    assert kind["locked_ms"][2] >= 30
    assert kind["sqlite_ms"][2] >= 30
    assert 0 < kind["commit_ms"][2] < kind["locked_ms"][2] - 29
    parts = sum(kind[f"{part}_ms"][2] for part in ("to_thread", "sqlite", "back", "lock"))
    assert parts <= kind["held_ms"][2] + 0.1


async def _one_write(db: LocalStoreDB, monkeypatch: pytest.MonkeyPatch, body: Callable[[], None]) -> dict[str, Any]:
    """The line of one write that has the lock while *body* runs."""

    async def write(session: Session) -> None:
        await session.execute("INSERT INTO t VALUES (1)")
        body()

    async with db.backend.transaction("first"):
        pass
    monkeypatch.setattr(crossings, "REPORT_EVERY_S", 0.0)
    with capture_logs() as logs:
        await db.run_write("register_valid_paths", write)
    monkeypatch.setattr(crossings, "REPORT_EVERY_S", 60.0)
    # Beside lines of others: a machine under load gets warnings here.
    (kind,) = [kind for line in logs for kind in line.get("kinds", []) if kind["kind"] == "register_valid_paths"]
    return dict(kind)


def _compute() -> None:
    until = time.thread_time() + 0.05
    while time.thread_time() < until:
        pass


async def test_work_under_the_lock_is_told_from_a_wait(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    db = _db(tmp_path)
    waits = await _one_write(db, monkeypatch, lambda: time.sleep(0.05))
    works = await _one_write(db, monkeypatch, _compute)
    await db.close_db_pool()
    assert waits["locked_ms"][2] >= 50
    assert waits["cpu_ms"][2] < 25
    assert 50 <= works["cpu_ms"][2] <= works["locked_ms"][2]


@pytest.mark.skipif(not sys.platform.startswith("linux"), reason="only Linux says it")
async def test_a_wait_for_a_processor_is_told(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    db = _db(tmp_path)
    cpu = min(os.sched_getaffinity(0))

    def beside_another() -> None:
        # The thread of the connection shares one processor with a program that never waits.
        before = os.sched_getaffinity(0)
        os.sched_setaffinity(0, {cpu})
        other = subprocess.Popen([sys.executable, "-c", "while True: pass"])  # noqa: ASYNC220 -- in the thread of the connection
        try:
            _compute()
            time.sleep(0.1)
            _compute()
        finally:
            other.kill()
            other.wait()
            os.sched_setaffinity(0, before)

    line = await _one_write(db, monkeypatch, beside_another)
    await db.close_db_pool()
    assert line["runnable_ms"][2] >= 5


async def test_the_uses_that_read_from_disk_are_counted(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    # A test's directory can be in memory, so the kernel's answer is planted.
    db = _db(tmp_path)
    # With the lock in hand, before COMMIT, and after it.
    blocks = iter((100, 108, 132, 132, 132, 132))
    monkeypatch.setattr(thread_clock, "blocks_read", lambda: next(blocks))
    reads = await _one_write(db, monkeypatch, lambda: None)
    assert (reads["from_disk"], reads["read_kib"]) == (1, [4, 12])
    reads_nothing = await _one_write(db, monkeypatch, lambda: None)
    assert (reads_nothing["from_disk"], reads_nothing["read_kib"]) == (0, [0, 0])
    await db.close_db_pool()


async def test_a_write_that_fails_before_its_commit_has_read_nothing_in_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    db = _db(tmp_path)
    blocks = iter((100, 108))
    monkeypatch.setattr(thread_clock, "blocks_read", lambda: next(blocks))
    used: list[Use] = []
    monkeypatch.setattr(crossings.Crossings, "add", lambda _self, _kind, use, *_, **__: used.append(use))

    async def write(session: Session) -> None:
        del session
        raise ValueError("refused")

    with pytest.raises(ValueError, match="refused"):
        await db.run_write("register_valid_paths", write)
    await db.close_db_pool()
    (use,) = [use for use in used if use.blocks]
    assert (use.blocks, use.commit_blocks) == (8, 0)


async def test_the_way_back_is_told_from_sqlite(tmp_path: Path) -> None:
    db = _db(tmp_path)
    async with db.connection() as session, anyio.create_task_group() as group:

        async def keep_the_loop_busy() -> None:
            time.sleep(0.05)  # noqa: ASYNC251 -- the subject

        group.start_soon(keep_the_loop_busy)
        await session.fetchall("SELECT x FROM t")
        spent = session._conn.spent  # type: ignore[attr-defined]  # zuban: the session of this engine
        assert spent.back_s >= 0.04
        assert spent.sqlite_s < 0.04
    await db.close_db_pool()


async def test_the_wait_for_the_write_lock_is_told_from_sqlite(tmp_path: Path) -> None:
    db = _db(tmp_path)
    with closing(sqlite3.connect(tmp_path / "db.sqlite", isolation_level=None, check_same_thread=False)) as other:
        other.execute("PRAGMA journal_mode = WAL")
        other.execute("BEGIN IMMEDIATE")
        async with anyio.create_task_group() as group:

            async def free_it() -> None:
                await anyio.sleep(0.1)
                other.execute("COMMIT")

            group.start_soon(free_it)
            async with db.backend.transaction("test") as session:
                spent = session._conn.spent  # type: ignore[attr-defined]  # zuban: the session of this engine
                assert spent.lock_s >= 0.08
                assert spent.sqlite_s < 0.02, "BEGIN and the pragma of a new connection are all that ran"
                await session.execute("INSERT INTO t VALUES (1)")
    assert spent.locked_s > 0
    await db.close_db_pool()


def test_the_line_passes_the_filter_of_the_deployment() -> None:
    line = {"event": "db_crossings", "level": "info"}
    assert scheduler_focus.filter(SimpleNamespace(name="pynixd_store.crossings"), "info", line) is line
