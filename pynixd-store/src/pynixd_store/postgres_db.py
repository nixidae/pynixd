"""The PostgreSQL engine of the store database (nixidae/nixidae#1209): psycopg 3 and its pool.

A daemonless pynixd serves a store whose database is a PostgreSQL database, so that several pynixd
instances can serve one store.

Every connection is in autocommit mode. A plain read then holds no transaction, and no connection
waits idle in one; a write opens its own with ``BEGIN``. A statement's text always goes through
psycopg's placeholder parser, because the parameters default to ``()`` and not to ``None``: a literal
``%`` in a statement is ``%%``.
"""

from __future__ import annotations

from contextlib import asynccontextmanager, contextmanager
from typing import TYPE_CHECKING, Any, Final, Protocol

import anyio
import psycopg
import structlog
from psycopg_pool import AsyncConnectionPool

from . import postgres_schema
from .database import READS_AT_ONCE, DatabaseError, LeaseLost, Params, Row, run_committed
from .postgres_errors import translated
from .postgres_locks import PostgresSharedLocks

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Callable, Iterable, Iterator, Sequence

    from .database import Session, SyncSession, Write
    from .db_migrations import SchemaState
    from .sql import Statements

log = structlog.get_logger(__name__)

__all__ = ["Fence", "LeaseLost", "PostgresBackend", "PostgresDatabase", "translated"]

_POOL_CLOSE_SECONDS = 5.0

_FENCE_READ: Final = (
    "SELECT set_config('pynixd.epoch', epoch::text, true),"
    f" set_config('application_name', '{postgres_schema.WRITER_NAME}' || epoch, true)"
    f" FROM {postgres_schema.LEASE_TABLE} WHERE name = 'store' AND epoch = %s FOR KEY SHARE"
)
"""The lease, read once per write transaction. ``FOR KEY SHARE`` holds a take back until the transaction ends, and
lets a renew through. ``pynixd.epoch`` is what the fence trigger asserts. The name, for this transaction only, lets
a take end the transaction of a holder that froze inside it: PostgreSQL keeps its lock until the connection dies."""
_FENCE_UNCHECKED: Final = "SELECT set_config('pynixd.epoch', %s::text, true)"
"""A test's control (``LeaseSpec.fence_database``): the trigger's setting, and no lease read."""


class Fence(Protocol):
    """What a write transaction checks: the epoch this instance holds, or ``None`` when it holds none."""

    @property
    def epoch(self) -> int | None: ...

    @property
    def checks(self) -> bool:
        """``False`` only in a test's control: a transaction sets the epoch and reads no lease."""
        ...

    def lost(self, reason: str) -> None:
        """A write was refused. Many callers log a :exc:`DatabaseError` and go on, so the session tells the fence."""
        ...


@contextmanager
def _fenced(fence: Fence | None) -> Iterator[None]:
    """:func:`translated`, and a refusal of the fence reaches *fence* whatever the caller does with it."""
    try:
        with translated():
            yield
    except LeaseLost as exc:
        if fence is not None:
            fence.lost(str(exc))
        raise


def _fenced_epoch(fence: Fence) -> int:
    epoch = fence.epoch
    if epoch is None:
        raise LeaseLost("this instance holds no lease, and its store database takes writes under one")
    return epoch


class PostgresSession:
    """A :class:`Session` over one psycopg connection in autocommit mode."""

    def __init__(self, conn: psycopg.AsyncConnection, sql: Statements, fence: Fence | None = None) -> None:
        self._conn = conn
        self.sql = sql
        self._fence = fence

    async def fetchone(self, sql: str, params: Params = ()) -> Row | None:
        with _fenced(self._fence):
            cursor = await self._conn.execute(sql, params)
            row = await cursor.fetchone()
        return None if row is None else tuple(row)

    async def fetchall(self, sql: str, params: Params = ()) -> list[Row]:
        with _fenced(self._fence):
            cursor = await self._conn.execute(sql, params)
            return [tuple(row) for row in await cursor.fetchall()]

    async def fetchall_each(self, sql: str, each: Sequence[Params]) -> list[list[Row]]:
        return [await self.fetchall(sql, params) for params in each]

    async def execute(self, sql: str, params: Params = ()) -> int:
        with _fenced(self._fence):
            cursor = await self._conn.execute(sql, params)
            return cursor.rowcount

    async def executemany(self, sql: str, rows: Iterable[Params]) -> None:
        with _fenced(self._fence):
            async with self._conn.cursor() as cursor:
                await cursor.executemany(sql, rows)

    async def insert(self, sql: str, params: Params = ()) -> int:
        """*sql* ends in ``RETURNING id``: PostgreSQL has no last row id."""
        row = await self.fetchone(sql, params)
        if row is None:
            raise DatabaseError(f"the statement added no row: {sql.strip()}")
        return int(row[0])

    @asynccontextmanager
    async def transaction(self, name: str | None = None) -> AsyncIterator[None]:  # noqa: ARG002  no lock to name
        await self.execute("BEGIN")
        try:
            if self._fence is not None:
                epoch = _fenced_epoch(self._fence)
                if not self._fence.checks:
                    await self.fetchone(_FENCE_UNCHECKED, (epoch,))
                elif await self.fetchone(_FENCE_READ, (epoch,)) is None:
                    self._fence.lost(f"another instance took the lease of epoch {epoch}")
                    raise LeaseLost(f"another instance took the lease of epoch {epoch}")
            yield
            # A COMMIT that is cut can still land, after its caller went on.
            with anyio.CancelScope(shield=True):
                await self.execute("COMMIT")
        except BaseException:
            # A failed rollback must not replace the error that caused it.
            with anyio.CancelScope(shield=True):
                try:
                    await self.execute("ROLLBACK")
                except DatabaseError:
                    log.debug("db_rollback_failed", exc_info=True)
            raise


class PostgresSyncSession:
    """A :class:`SyncSession` over one synchronous psycopg connection in autocommit mode."""

    def __init__(self, conn: psycopg.Connection, sql: Statements, fence: Fence | None = None) -> None:
        self._conn = conn
        self.sql = sql
        self._fence = fence

    def fetchone(self, sql: str, params: Params = ()) -> Row | None:
        with _fenced(self._fence):
            row = self._conn.execute(sql, params).fetchone()
        return None if row is None else tuple(row)

    def fetchall(self, sql: str, params: Params = ()) -> list[Row]:
        with _fenced(self._fence):
            return [tuple(row) for row in self._conn.execute(sql, params).fetchall()]

    def execute(self, sql: str, params: Params = ()) -> int:
        with _fenced(self._fence):
            return self._conn.execute(sql, params).rowcount

    def executemany(self, sql: str, rows: Iterable[Params]) -> None:
        with _fenced(self._fence), self._conn.cursor() as cursor:
            cursor.executemany(sql, rows)

    @contextmanager
    def transaction(self, name: str | None = None) -> Iterator[None]:  # noqa: ARG002  no lock to name
        self.execute("BEGIN")
        try:
            if self._fence is not None:
                epoch = _fenced_epoch(self._fence)
                if not self._fence.checks:
                    self.fetchone(_FENCE_UNCHECKED, (epoch,))
                elif self.fetchone(_FENCE_READ, (epoch,)) is None:
                    self._fence.lost(f"another instance took the lease of epoch {epoch}")
                    raise LeaseLost(f"another instance took the lease of epoch {epoch}")
            yield
            self.execute("COMMIT")
        except BaseException:
            try:
                self.execute("ROLLBACK")
            except DatabaseError:
                log.debug("db_rollback_failed", exc_info=True)
            raise


class PostgresDatabase:
    """The :class:`Database` of one PostgreSQL database: connections of their own, outside the pool."""

    def __init__(self, conninfo: str, sql: Statements, fence: Fence | None = None) -> None:
        self.conninfo = conninfo
        self.sql = sql
        self._fence = fence

    @asynccontextmanager
    async def snapshot(self) -> AsyncIterator[Session]:
        """``REPEATABLE READ``, and not ``READ ONLY``: a read-only transaction refuses ``CREATE TEMP TABLE``."""
        with translated():
            conn = await psycopg.AsyncConnection.connect(self.conninfo, autocommit=True)
        try:
            session = PostgresSession(conn, self.sql)
            await session.execute("BEGIN ISOLATION LEVEL REPEATABLE READ")
            yield session
        finally:
            # Closing rolls the transaction back, and its temporary tables go with it.
            with anyio.CancelScope(shield=True):
                await conn.close()

    @contextmanager
    def sync_session(self, *, write: bool = False, answers_within_s: float | None = None) -> Iterator[SyncSession]:
        options = "" if write else "-c default_transaction_read_only=on"
        limits: dict[str, Any] = {}  # libpq's settings, each of its own type
        if answers_within_s is not None:
            options += f" -c statement_timeout={int(answers_within_s * 1000)}"
            limits = {
                "connect_timeout": max(2, int(answers_within_s)),
                "tcp_user_timeout": int(answers_within_s * 1000),
            }
        with translated():
            conn = psycopg.connect(self.conninfo, autocommit=True, options=options, **limits)
        try:
            yield PostgresSyncSession(conn, self.sql, self._fence)
        finally:
            conn.close()

    def confirm_writer(self) -> None:
        """An empty write transaction: its begin reads the lease, and a refusal reaches the fence."""
        if self._fence is not None:
            with self.sync_session(write=True) as session, session.transaction():
                pass


# `Any`: the pool's connections use psycopg's default tuple rows, typed `AsyncConnection[Any]` by psycopg_pool.
async def _discard_temporary_tables(conn: psycopg.AsyncConnection[Any]) -> None:
    """A block's own DROP does not run when it is cancelled, and the next CREATE on the connection fails (#1401)."""
    await conn.execute("DISCARD TEMP")


class PostgresBackend:
    """The engine half of :class:`LocalStoreDB` for a PostgreSQL database: a pool of autocommit connections.

    :meth:`open` fills the pool and fails when the server does not answer. A store whose database is
    PostgreSQL has no other database to fall back to, so it does not start.
    """

    def __init__(
        self,
        conninfo: str,
        sql: Statements,
        *,
        max_conns: int = 8,
        open_seconds: float = 30.0,
        fence: Fence | None = None,
    ) -> None:
        self.conninfo = conninfo
        self.sql = sql
        self.open_seconds = open_seconds
        self.fence = fence
        """The lease each write transaction checks; ``None`` for a database that one instance writes alone."""
        self.synchronous: str | None = None
        """Not read: PostgreSQL has no ``pragma synchronous``, and the server's own ``synchronous_commit`` stands."""
        # The pool runs its workers as asyncio tasks of its own (`psycopg_pool/pool_async.py`):
        # no task group of pynixd owns them, and `close` ends them.
        self._pool = AsyncConnectionPool(
            conninfo,
            min_size=1,
            max_size=max_conns,
            open=False,
            kwargs={"autocommit": True},
            name="pynixd-store",
            reset=_discard_temporary_tables,
        )
        self._shared_locks: PostgresSharedLocks | None = None

    @property
    def reads_at_once(self) -> int:
        return READS_AT_ONCE

    async def open(self) -> None:
        with translated():
            await self._pool.open(wait=True, timeout=self.open_seconds)

    async def close(self) -> None:
        with anyio.CancelScope(shield=True):
            try:
                if self._shared_locks is not None:
                    await self._shared_locks.close()
            finally:
                await self._pool.close(timeout=_POOL_CLOSE_SECONDS)

    async def sync_log(self) -> None:
        """The server put each commit on its disk before it answered."""

    def shared_locks(self) -> PostgresSharedLocks:
        """Session advisory locks on a connection of their own (:mod:`pynixd_store.postgres_locks`)."""
        if self._shared_locks is None:
            self._shared_locks = PostgresSharedLocks(self.conninfo)
        return self._shared_locks

    @asynccontextmanager
    async def connection(self) -> AsyncIterator[Session]:
        """One pooled connection. :meth:`putconn` rolls back what a block leaves open, and drops a broken connection.

        Not :meth:`pool.connection`: it returns the connection in an unshielded ``finally``, and a cancellation there loses
        the connection.
        """
        with translated():
            conn = await self._pool.getconn()
        try:
            yield PostgresSession(conn, self.sql, self.fence)
        finally:
            with anyio.CancelScope(shield=True), translated():
                await self._pool.putconn(conn)

    @asynccontextmanager
    async def transaction(self, name: str, until: float | None = None) -> AsyncIterator[Session]:  # noqa: ARG002  no queue
        async with self.connection() as session, session.transaction(name):
            yield session

    async def run_write[T](
        self, name: str, write: Write[T], until: float | None = None, committed: Callable[[T], None] | None = None
    ) -> T:
        del until  # No queue.
        async with self.connection() as session:
            async with session.transaction(name):
                answer = await write(session)
            # No `await` since the COMMIT: a cancellation would keep it from running.
            run_committed(name, committed, answer)
        return answer

    def database(self) -> PostgresDatabase:
        return PostgresDatabase(self.conninfo, self.sql, self.fence)

    def sync_reader(self) -> None:
        """None: a session's reads go through the pool. :class:`SyncReader` exists to skip SQLite's thread hop."""
        return

    async def probe(self) -> None:
        await self.open()

    async def migrate(self) -> SchemaState:
        async with self.connection() as session:
            return await postgres_schema.migrate(session)

    async def checkpoint_wal(self) -> bool:
        """False: the server checkpoints its own WAL."""
        return False
