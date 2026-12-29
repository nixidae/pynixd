"""The session API of the store database, on PostgreSQL (`pynixd_store/postgres_db.py`).

The statements here are this file's own, over one table of its own; `test_postgres_statements.py`
and the tests of each statement group run `sql.POSTGRES`.
"""

from __future__ import annotations

import tempfile
from typing import TYPE_CHECKING

import anyio
import psycopg
import pytest

from pynixd_store.database import Backend, DatabaseError
from pynixd_store.local_store_db import LocalStoreDB
from pynixd_store.postgres_db import PostgresBackend, PostgresDatabase
from pynixd_store.sql import POSTGRES
from pynixd_store.store_layout import StoreLayout

if TYPE_CHECKING:
    from collections.abc import AsyncIterator
    from pathlib import Path

    from pynixd_store.database import Session

HELLO = "/nix/store/00000000000000000000000000000000-hello"
LIBC = "/nix/store/11111111111111111111111111111111-libc"

IS_VALID = "SELECT 1 FROM ValidPaths WHERE path = %s"
INSERT = "INSERT INTO ValidPaths (path, narSize) VALUES (%s, %s) RETURNING id"


@pytest.fixture
def valid_paths(postgres_conninfo: str) -> str:
    """A database with one table of the store's, and its conninfo."""
    with psycopg.connect(postgres_conninfo, autocommit=True) as conn:
        conn.execute('CREATE TABLE ValidPaths (id BIGSERIAL PRIMARY KEY, path TEXT COLLATE "C" UNIQUE, narSize BIGINT)')
    return postgres_conninfo


@pytest.fixture
async def backend(valid_paths: str) -> AsyncIterator[PostgresBackend]:
    backend = PostgresBackend(valid_paths, POSTGRES)
    await backend.open()
    try:
        yield backend
    finally:
        await backend.close()


def _idle_in_transaction(conninfo: str) -> int:
    with psycopg.connect(conninfo, autocommit=True) as conn:
        row = conn.execute(
            "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database()"
            " AND state IN ('idle in transaction', 'idle in transaction (aborted)')"
        ).fetchone()
    assert row is not None
    return int(row[0])


async def test_a_written_path_reads_back(backend: PostgresBackend) -> None:
    async with backend.connection() as session, session.transaction():
        row_id = await session.insert(INSERT, (HELLO, 1 << 40))
    async with backend.connection() as session:
        assert await session.fetchone(IS_VALID, (HELLO,)) == (1,)
        assert await session.fetchone(IS_VALID, (LIBC,)) is None
        assert await session.fetchall("SELECT id, narSize FROM ValidPaths") == [(row_id, 1 << 40)]


async def test_a_failed_block_rolls_back(backend: PostgresBackend) -> None:
    with pytest.raises(RuntimeError, match="stop"):
        async with backend.connection() as session, session.transaction():
            await session.insert(INSERT, (HELLO, 1))
            raise RuntimeError("stop")
    async with backend.connection() as session:
        assert await session.fetchone(IS_VALID, (HELLO,)) is None


async def test_a_refused_statement_is_a_database_error(backend: PostgresBackend) -> None:
    async with backend.connection() as session, session.transaction():
        await session.insert(INSERT, (HELLO, 1))
    with pytest.raises(DatabaseError, match="duplicate key"):
        async with backend.connection() as session, session.transaction():
            await session.insert(INSERT, (HELLO, 1))
    async with backend.connection() as session:
        assert await session.execute("UPDATE ValidPaths SET narSize = 2") == 1


async def test_a_read_leaves_no_transaction_open(backend: PostgresBackend, postgres_conninfo: str) -> None:
    async with backend.connection() as session:
        await session.fetchone(IS_VALID, (HELLO,))
        assert _idle_in_transaction(postgres_conninfo) == 0


async def test_a_snapshot_reads_one_state_and_holds_temporary_tables(
    backend: PostgresBackend, postgres_conninfo: str
) -> None:
    async with backend.database().snapshot() as snapshot:
        await snapshot.execute("CREATE TEMP TABLE seen (path TEXT)")
        assert await snapshot.fetchone(IS_VALID, (HELLO,)) is None
        with psycopg.connect(postgres_conninfo, autocommit=True) as other:
            other.execute(INSERT, (HELLO, 1))
        assert await snapshot.fetchone(IS_VALID, (HELLO,)) is None
    async with backend.connection() as session:
        assert await session.fetchone(IS_VALID, (HELLO,)) == (1,)


async def test_a_pooled_connection_comes_back_without_temporary_tables(valid_paths: str) -> None:
    """#1401: a block cancelled before its DROP returned the connection with the table, and the next CREATE failed."""
    backend = PostgresBackend(valid_paths, POSTGRES, max_conns=1)
    await backend.open()
    try:
        async with backend.connection() as session:
            await session.execute("CREATE TEMP TABLE _left (id BIGINT)")
        async with backend.connection() as session:
            await session.execute("CREATE TEMP TABLE _left (id BIGINT)")
    finally:
        await backend.close()


def test_a_thread_session_writes_only_when_asked(valid_paths: str) -> None:
    database = PostgresDatabase(valid_paths, POSTGRES)
    with pytest.raises(DatabaseError, match="read-only transaction"), database.sync_session() as session:
        session.execute(INSERT, (HELLO, 1))
    with database.sync_session(write=True) as session, session.transaction():
        session.executemany(INSERT, [(HELLO, 1), (LIBC, 2)])
    with database.sync_session() as session:
        assert session.fetchall("SELECT path FROM ValidPaths ORDER BY path") == [(HELLO,), (LIBC,)]


async def _held_up(conninfo: str) -> None:
    """Until a statement of another connection waits for a lock."""
    async with await psycopg.AsyncConnection.connect(conninfo, autocommit=True) as conn:
        with anyio.fail_after(30):
            while (await (await conn.execute("SELECT 1 FROM pg_locks WHERE NOT granted")).fetchone()) is None:
                await anyio.sleep(0.01)  # The server tells nobody.


@pytest.mark.parametrize("point", ["statement", "commit"])
async def test_a_whole_write_is_over_when_its_cancelled_caller_goes_on(
    backend: PostgresBackend, valid_paths: str, point: str
) -> None:
    """A cancellation cuts a statement, and nothing is there. A COMMIT ends first: the caller would remove the files of its row."""
    ran: list[int] = []
    with psycopg.connect(valid_paths) as other:
        if point == "statement":
            other.execute("LOCK TABLE ValidPaths IN EXCLUSIVE MODE")
        else:
            other.execute(
                "CREATE FUNCTION wait() RETURNS trigger LANGUAGE plpgsql AS"
                " $$ BEGIN PERFORM pg_advisory_xact_lock(7); RETURN NULL; END $$"
            )
            other.execute(
                "CREATE CONSTRAINT TRIGGER waits AFTER INSERT ON ValidPaths DEFERRABLE INITIALLY DEFERRED"
                " FOR EACH ROW EXECUTE FUNCTION wait()"
            )
            other.commit()
            other.execute("SELECT pg_advisory_xact_lock(7)")
        done = anyio.Event()

        async def caller() -> None:
            try:
                await backend.run_write(
                    "write", lambda session: session.insert(INSERT, (HELLO, 1)), committed=lambda _: ran.append(1)
                )
            finally:
                done.set()

        async with anyio.create_task_group() as tg:
            tg.start_soon(caller)
            await _held_up(valid_paths)
            tg.cancel_scope.cancel()
            with anyio.CancelScope(shield=True), anyio.fail_after(30):
                try:
                    if point == "statement":
                        await done.wait()
                    else:
                        await anyio.sleep(0.1)
                        assert not done.is_set()
                        assert ran == []
                finally:
                    other.rollback()
    landed = point == "commit"
    assert ran == [1] * landed
    async with backend.connection() as session:
        assert (await session.fetchone(IS_VALID, (HELLO,)) is not None) == landed


async def test_a_whole_write_that_fails_leaves_nothing(backend: PostgresBackend) -> None:
    ran: list[int] = []

    async def write(session: Session) -> None:
        await session.insert(INSERT, (HELLO, 1))
        raise RuntimeError("stop")

    with pytest.raises(RuntimeError, match="stop"):
        await backend.run_write("write", write, committed=lambda _: ran.append(1))
    assert ran == []
    async with backend.connection() as session:
        assert await session.fetchone(IS_VALID, (HELLO,)) is None


async def test_a_closed_pool_is_a_database_error(backend: PostgresBackend) -> None:
    await backend.close()
    with pytest.raises(DatabaseError):
        async with backend.connection() as session:
            await session.fetchone(IS_VALID, (HELLO,))


async def test_the_engine_answers_as_a_backend(postgres_conninfo: str) -> None:
    backend: Backend = PostgresBackend(postgres_conninfo, POSTGRES)
    try:
        await backend.probe()
        assert (await backend.migrate()).usable
        assert backend.sync_reader() is None
        assert await backend.checkpoint_wal() is False
        async with backend.connection() as session:
            assert await session.fetchone("SELECT count(*) FROM ValidPaths") == (0,)
    finally:
        await backend.close()


async def test_a_store_opens_on_the_server(postgres_conninfo: str, tmp_path: Path) -> None:
    db = await LocalStoreDB.open_backend(PostgresBackend(postgres_conninfo, POSTGRES), StoreLayout.chroot(tmp_path))
    try:
        assert (db.active, db.schema.usable, db.db_path) == (True, True, None)
        assert db.sql is POSTGRES
        assert db.sync_reader() is None
        assert not await db.nix.is_valid_path(HELLO)
    finally:
        await db.close()


async def test_a_store_on_an_unreachable_server_does_not_open(tmp_path: Path) -> None:
    """A store on a server has no daemon to fall back to, so the open raises."""
    with tempfile.TemporaryDirectory(prefix="pynixd-pg-") as nowhere:
        backend = PostgresBackend(psycopg.conninfo.make_conninfo(host=nowhere, dbname="x"), POSTGRES, open_seconds=1.0)
        with pytest.raises(DatabaseError):
            await LocalStoreDB.open_backend(backend, StoreLayout.chroot(tmp_path))


async def test_a_refused_migration_closes_the_pool(postgres_conninfo: str, tmp_path: Path) -> None:
    """The pool is open when the migration fails, and the open closes it: its workers are asyncio tasks of their own."""
    with psycopg.connect(postgres_conninfo, autocommit=True) as conn:
        conn.execute("CREATE VIEW ValidPaths AS SELECT 1 AS id")
    backend = PostgresBackend(postgres_conninfo, POSTGRES)
    with pytest.raises(DatabaseError, match=r"(?i)validpaths"):
        await LocalStoreDB.open_backend(backend, StoreLayout.chroot(tmp_path))
    assert backend._pool.closed  # noqa: SLF001 -- the pool's own state; no public call reads it


async def test_an_unreachable_server_fails_the_open() -> None:
    with tempfile.TemporaryDirectory(prefix="pynixd-pg-") as nowhere:
        backend = PostgresBackend(psycopg.conninfo.make_conninfo(host=nowhere, dbname="x"), POSTGRES, open_seconds=1.0)
        with pytest.raises(DatabaseError):
            await backend.open()
        await backend.close()
