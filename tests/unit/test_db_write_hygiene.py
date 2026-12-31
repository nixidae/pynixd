"""Failed checkouts return clean, and flushes pop only flushed seeds.

On 2026-10-06 every pynixd write to the store database failed for
four hours with `database is locked` while fresh connections wrote
fine: pooled connections carry their state across checkouts, and a
checkout that failed mid-write held the file lock until restart.
A connection now returns to the pool only from a clean checkout with no
transaction open; any other is closed. The first tests pin that.

The flush used to drain its queues up front and merge seeds back on
failure — any exit that skipped the merge (cancellation above all)
lost references silently. It now snapshots the queues and subtracts
only committed work, one transaction per chunk; the other tests pin
both halves.
"""

from __future__ import annotations

import asyncio
import sqlite3
from contextlib import closing
from typing import TYPE_CHECKING, Any

import aiosqlite
import anyio
import pytest
from structlog.testing import capture_logs

from pynixd_store import drv_hash, local_store_db
from pynixd_store.background import Background
from pynixd_store.database import DatabaseError
from pynixd_store.db_migrations import PATH_ACCESS_TABLE, apply_migrations
from pynixd_store.local_store_db import LocalStoreDB
from tests._conftest.sqlite import sqlite_backend

if TYPE_CHECKING:
    from pathlib import Path


@pytest.mark.anyio
async def test_failed_checkout_returns_clean(tmp_path: Path) -> None:
    """A write without commit does not survive its checkout."""
    db_path = tmp_path / "db.sqlite"
    # The pool opens `mode=rw`, which never creates: the file must exist.
    db_path.touch()
    db = LocalStoreDB(
        db_path=db_path,
        store_path=tmp_path,
        read_only=False,
        reference_flush_interval=60.0,
    )
    try:
        async with sqlite_backend(db).acquire_conn() as conn:
            await conn.execute("CREATE TABLE t (x INTEGER)")
            await conn.commit()
            await conn.execute("INSERT INTO t VALUES (1)")
            # No commit: a failure between write and commit. (The CREATE
            # commits on its own — sqlite autocommits DDL outside a
            # transaction — so the assertion below reads rows, not tables.)
        async with sqlite_backend(db).acquire_conn() as second:
            cursor = await second.execute("SELECT COUNT(*) FROM t")
            row = await cursor.fetchone()
            assert row is not None
            assert row[0] == 0
            await second.execute("INSERT INTO t VALUES (2)")
            await second.commit()
    finally:
        await db.close_db_pool()


def _pool(tmp_path: Path) -> LocalStoreDB:
    db_path = tmp_path / "db.sqlite"
    with closing(sqlite3.connect(db_path)) as conn, conn:
        conn.execute("CREATE TABLE t (x INTEGER)")
    return LocalStoreDB(db_path=db_path, store_path=tmp_path, read_only=False, reference_flush_interval=60.0)


@pytest.mark.anyio
async def test_a_clean_checkout_with_an_open_transaction_is_closed(tmp_path: Path) -> None:
    db = _pool(tmp_path)
    try:
        async with sqlite_backend(db).acquire_conn() as conn:
            await conn.execute("INSERT INTO t VALUES (1)")
        assert conn not in sqlite_backend(db)._idle_conns
        assert conn not in sqlite_backend(db)._all_conns
        # Closed, so the write lock is free: a plain connection writes at once.
        with closing(sqlite3.connect(tmp_path / "db.sqlite", timeout=0)) as other, other:
            other.execute("INSERT INTO t VALUES (2)")
    finally:
        await db.close_db_pool()


@pytest.mark.anyio
async def test_a_failed_checkout_never_returns_to_the_pool(tmp_path: Path) -> None:
    """Even with no transaction open: its state after an exception is unknown."""
    db = _pool(tmp_path)
    try:
        with pytest.raises(RuntimeError, match="boom"):
            async with sqlite_backend(db).acquire_conn() as conn:
                await (await conn.execute("SELECT 1")).fetchall()
                raise RuntimeError("boom")
        assert conn not in sqlite_backend(db)._idle_conns
        assert conn not in sqlite_backend(db)._all_conns
    finally:
        await db.close_db_pool()


@pytest.mark.anyio
async def test_a_clean_idle_checkout_is_reused(tmp_path: Path) -> None:
    db = _pool(tmp_path)
    try:
        async with sqlite_backend(db).acquire_conn() as first:
            await first.execute("INSERT INTO t VALUES (1)")
            await first.commit()
        async with sqlite_backend(db).acquire_conn() as second:
            assert second is first
    finally:
        await db.close_db_pool()


@pytest.mark.anyio
async def test_a_cancelled_checkout_never_returns_to_the_pool(tmp_path: Path) -> None:
    """Cancelled mid-write: the transaction dies with the connection."""
    db = _pool(tmp_path)
    try:
        with anyio.move_on_after(0.1):
            async with sqlite_backend(db).acquire_conn() as conn:
                await conn.execute("INSERT INTO t VALUES (1)")
                await anyio.sleep_forever()
        assert conn not in sqlite_backend(db)._all_conns
        with closing(sqlite3.connect(tmp_path / "db.sqlite", timeout=0)) as other, other:
            other.execute("INSERT INTO t VALUES (2)")
            assert other.execute("SELECT x FROM t").fetchall() == [(2,)]
    finally:
        await db.close_db_pool()


@pytest.mark.anyio
async def test_a_pool_closed_under_a_transaction_raises_database_error(tmp_path: Path) -> None:
    """The store closed while the placement trace wrote; the rollback's `ValueError` crashed the trace's task group."""
    db = _pool(tmp_path)
    with pytest.raises(DatabaseError, match=r"no active connection|closed database"):
        async with db.backend.transaction("test") as session:
            await db.close_db_pool()
            await session.execute("INSERT INTO t VALUES (1)")


@pytest.mark.anyio
async def test_a_failed_rollback_keeps_the_error_of_the_block(tmp_path: Path) -> None:
    db = _pool(tmp_path)
    with pytest.raises(RuntimeError, match="boom"):
        async with db.backend.transaction("test"):
            await db.close_db_pool()
            raise RuntimeError("boom")


@pytest.mark.anyio
async def test_the_wal_checkpoint_truncates_the_file(tmp_path: Path) -> None:
    """Nix leaves its WAL at its largest size; the checkpoint takes it back to zero."""
    db = _pool(tmp_path)
    wal = tmp_path / "db.sqlite-wal"
    # The writer stays open, the way Nix's daemon keeps its connection:
    # SQLite deletes a WAL when its last connection closes.
    with closing(sqlite3.connect(tmp_path / "db.sqlite")) as writer:
        writer.execute("PRAGMA journal_mode=WAL")
        with writer:
            writer.executemany("INSERT INTO t VALUES (?)", [(n,) for n in range(20_000)])
        assert wal.stat().st_size > 0
        try:
            assert await db.checkpoint_wal()
        finally:
            await db.close_db_pool()
        assert wal.stat().st_size == 0
        assert writer.execute("SELECT count(*) FROM t").fetchone()[0] == 20_000


HELLO = "/nix/store/00000000000000000000000000000001-hello"
LIBC = "/nix/store/00000000000000000000000000000002-libc"


def _store_with_a_closure(tmp_path: Path) -> Path:
    """A store database where `hello` references `libc`, migrated."""
    db_path = tmp_path / "db.sqlite"
    db_path.touch()
    with closing(sqlite3.connect(db_path)) as conn, conn:
        conn.execute(
            "CREATE TABLE ValidPaths ("
            "id INTEGER PRIMARY KEY, path TEXT UNIQUE NOT NULL, "
            "deriver TEXT, registrationTime INTEGER)",
        )
        conn.execute("CREATE TABLE Refs (referrer INTEGER, reference INTEGER)")
        conn.execute("INSERT INTO ValidPaths (id, path, registrationTime) VALUES (1, ?, 0)", (HELLO,))
        conn.execute("INSERT INTO ValidPaths (id, path, registrationTime) VALUES (2, ?, 0)", (LIBC,))
        conn.execute("INSERT INTO Refs (referrer, reference) VALUES (1, 2)")
    return db_path


async def _flushing_db(tmp_path: Path) -> LocalStoreDB:
    """A `LocalStoreDB` whose schema is usable, for `flush_references`."""
    db_path = _store_with_a_closure(tmp_path)
    db = LocalStoreDB(
        db_path=db_path,
        store_path=tmp_path,
        read_only=False,
        reference_flush_interval=60.0,
    )
    db.schema = await apply_migrations(db_path, read_only=False)
    assert db.schema.usable
    return db


async def _touched(db: LocalStoreDB) -> set[str]:
    return {str(row[0]) for row in await db.fetchall(f"SELECT path FROM {PATH_ACCESS_TABLE}")}


@pytest.mark.anyio
async def test_flush_subtracts_flushed_seeds(tmp_path: Path) -> None:
    """Success empties the queues and touches the seed closure."""
    db = await _flushing_db(tmp_path)
    try:
        db.pending_references = {HELLO}
        await db.flush_references()

        assert db.pending_references == set()
        assert await _touched(db) == {HELLO, LIBC}
    finally:
        await db.close_db_pool()


@pytest.mark.anyio
async def test_a_flush_reads_its_rows_before_it_takes_the_lock(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A read from disk under the write lock kept every other writer out for up to 10 s on dynhetz."""
    monkeypatch.setattr(local_store_db, "_TOUCH_CHUNK", 1)
    db = await _flushing_db(tmp_path)
    statements: list[str] = []
    try:
        async with sqlite_backend(db).acquire_conn() as conn:
            await conn.set_trace_callback(statements.append)
        async with db.backend.transaction("opens its connection"):
            pass
        writer = sqlite_backend(db)._write_conn
        assert writer is not None
        await writer.set_trace_callback(statements.append)
        db.pending_references = {HELLO}
        await db.flush_references()
        assert await _touched(db) == {HELLO, LIBC}
    finally:
        await db.close_db_pool()

    kinds = {"SELECT v.path": "read", "BEGIN": "lock", "INSERT": "touch", "COMMIT": "free"}
    seen = [kind for text in statements for start, kind in kinds.items() if text.lstrip().startswith(start)]
    # One read for both transactions: only with every row at hand can the flush write them in the table's order.
    assert seen == ["read", *["lock", "touch", "free"] * 2]


@pytest.mark.anyio
async def test_failed_flush_keeps_seeds_queued(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Three failed attempts lose nothing: nothing was ever popped."""
    db = await _flushing_db(tmp_path)
    try:

        async def boom(*args: Any, **kwargs: Any) -> set[str]:
            raise aiosqlite.Error("database is locked")

        monkeypatch.setattr(db, "_expand_closure", boom)
        db.pending_references = {HELLO}
        await db.flush_references()

        assert db.pending_references == {HELLO}
        assert await _touched(db) == set()
    finally:
        await db.close_db_pool()


@pytest.mark.anyio
@pytest.mark.parametrize("stepped", [True, False], ids=["loop-running", "loop-never-stepped"])
async def test_close_stops_the_flush_loop_and_flushes_the_rest(tmp_path: Path, stepped: bool) -> None:
    """The loop runs in its owner's task group. nixidae/nixidae#1143."""
    db = await _flushing_db(tmp_path)
    background = Background("test")
    async with background.running():
        db.start(background)
        assert db.flush_scope is not None
        if stepped:
            await anyio.sleep(0)
        db.pending_references = {HELLO}
        with anyio.fail_after(5):
            await db.close()
        assert db.pending_references == set()
        assert db.flush_scope is None


def _another_process_has_the_lock(tmp_path: Path) -> sqlite3.Connection:
    other = sqlite3.connect(tmp_path / "db.sqlite", isolation_level=None)
    other.execute("PRAGMA journal_mode = WAL")
    other.execute("BEGIN IMMEDIATE")
    return other


@pytest.mark.anyio
async def test_a_stop_behind_a_foreign_lock_has_one_limit(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Three tries with 30 s each, and the table of hashes with 30 s more, outlived the patience of systemd."""
    monkeypatch.setattr(local_store_db, "_LAST_WRITES_S", 0.3)
    db = await _flushing_db(tmp_path)
    # Longer than the 50 ms by which a write gives up early, as in production.
    db.flush_retry_seconds = 0.1
    drv_hash.HASHES.put(HELLO, ("out", "00" * 32))
    drv_hash.DEFERRED.put(HELLO, False)
    other = _another_process_has_the_lock(tmp_path)
    db.pending_references = {HELLO}
    db.drv_hashes.note([HELLO])
    with capture_logs() as logs, anyio.fail_after(60):
        await db.close()
    # One try of each, and each names who has the lock. The limit of the whole did not cut them.
    assert [line["writer"] for line in logs if line["event"] == "db_write_lock_timeout"] == [
        "LocalStoreDB.flush_references",
        "DrvHashTable.write",
    ]
    assert "db_last_flush_cut" not in {line["event"] for line in logs}
    assert not db.active
    other.close()


@pytest.mark.anyio
async def test_a_stop_behind_readers_that_never_end_is_cut(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(local_store_db, "_LAST_FLUSH_S", 0.1)
    db = await _flushing_db(tmp_path)
    slots = sqlite_backend(db).slots
    for _ in range(slots.size):
        await slots.acquire()
    db.pending_references = {HELLO}
    with capture_logs() as logs, anyio.fail_after(60):
        await db.close()
    (cut,) = [line for line in logs if line["event"] == "db_last_flush_cut"]
    assert cut["references"] == 1
    assert not db.active


@pytest.mark.anyio
async def test_a_stop_cancelled_behind_the_checkpoint_closes_the_database(tmp_path: Path) -> None:
    """A second signal at a stop. The thread of a connection that stays open keeps the process alive for ever."""
    db = await _flushing_db(tmp_path)
    await db.fetchall("SELECT 1")
    backend = sqlite_backend(db)
    assert backend._all_conns
    db._checkpoint_ended = anyio.Event()
    task = asyncio.create_task(db.close())  # noqa: TID251 -- only `asyncio` calls `Task.cancel()`
    await anyio.wait_all_tasks_blocked()
    assert not task.done()
    task.cancel()
    with anyio.fail_after(30):
        await asyncio.wait({task})
    assert task.cancelled()
    assert (db.active, backend._all_conns) == (False, [])


@pytest.mark.anyio
async def test_a_stop_cancelled_as_a_connection_closes_leaves_no_database(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The pool closes all its connections, and then raises the cancellation that came meanwhile."""
    db = await _flushing_db(tmp_path)
    backend = sqlite_backend(db)
    real = backend.close

    async def cancelled() -> None:
        await real()
        raise asyncio.CancelledError  # noqa: TID251 -- as `SqliteBackend.close` raises it

    monkeypatch.setattr(backend, "close", cancelled)
    with pytest.raises(asyncio.CancelledError):  # noqa: TID251 -- see above
        await db.close()
    assert not db.active


@pytest.mark.anyio
@pytest.mark.parametrize("how", ["scope", "task"])
async def test_a_cancelled_stop_closes_the_database(tmp_path: Path, how: str) -> None:
    db = await _flushing_db(tmp_path)
    slots = sqlite_backend(db).slots
    taken = [await slots.acquire() for _ in range(slots.size)]
    db.pending_references = {HELLO}
    scope = anyio.CancelScope()

    async def stop() -> None:
        with scope:
            await db.close()

    task = asyncio.create_task(stop())  # noqa: TID251 -- only `asyncio` calls `Task.cancel()`
    while not slots.waiting:
        await anyio.sleep(0)
    if how == "task":
        task.cancel()
    else:
        scope.cancel()
        await anyio.sleep(0.05)
        assert not task.done(), "the last flush goes on"
        for checkout in taken:
            slots.release(checkout)
    await asyncio.wait({task})
    assert not db.active
    assert (task.cancelled(), db.pending_references) == ((True, {HELLO}) if how == "task" else (False, set()))
