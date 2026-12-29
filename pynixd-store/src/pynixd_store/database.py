"""What the store database offers its callers, whichever engine holds it.

:class:`LocalStoreDB` answers with these types, so no caller names a driver: a second
engine (PostgreSQL, nixidae/nixidae#1209) implements :class:`Session` and raises
:exc:`DatabaseError`, and nothing above it changes.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, Protocol

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping, Sequence
    from contextlib import AbstractAsyncContextManager, AbstractContextManager

    from .db_migrations import SchemaState
    from .shared_locks import SharedLocks
    from .sql import Statements
    from .sqlite_db import SyncReader

__all__ = ["Backend", "Database", "DatabaseBusy", "DatabaseError", "Params", "Row", "Session", "SyncSession"]


class DatabaseError(Exception):
    """The database refused a statement or a connection. The driver's own error is the :attr:`__cause__`."""


class DatabaseBusy(DatabaseError):
    """Another connection held SQLite's lock for longer than the busy timeout: the same statement can pass later."""


class LeaseLost(DatabaseError):
    """Another instance holds the lease now, or this one could not renew it before its local deadline."""


class SharedLockLost(DatabaseError):
    """The connection that held a shared path lock broke, so the body that held it was cancelled."""


type Row = tuple[Any, ...]  # Any: a column's type is the schema's, and each caller unpacks its own statement.
type Params = Sequence[object] | Mapping[str, object]


class Session(Protocol):
    """One connection, held for one block.

    A write belongs in :meth:`transaction`. A write outside one is not kept: the
    session is for reads, and for TEMP tables that die with it.
    """

    @property
    def sql(self) -> Statements:
        """The statements of this session's engine and database."""
        ...

    def transaction(self, name: str | None = None) -> AbstractAsyncContextManager[None]:
        """One write transaction on this connection: committed when the block ends, rolled back when it raises.

        For a session that no other writer waits behind. A write of the store takes :meth:`Backend.transaction`.
        *name* is what the log calls it when it holds SQLite's write lock for long; the calling function by default.
        """
        ...

    async def fetchone(self, sql: str, params: Params = ()) -> Row | None: ...

    async def fetchall(self, sql: str, params: Params = ()) -> list[Row]: ...

    async def execute(self, sql: str, params: Params = ()) -> int:
        """Run a statement that answers no rows; the number of rows it changed."""
        ...

    async def executemany(self, sql: str, rows: Iterable[Params]) -> None: ...

    async def insert(self, sql: str, params: Params = ()) -> int:
        """Run one ``INSERT``; the id of the row it added."""
        ...


class SyncSession(Protocol):
    """A :class:`Session` for a worker thread: one connection of its own, no pool, no event loop."""

    @property
    def sql(self) -> Statements: ...

    def transaction(self, name: str | None = None) -> AbstractContextManager[None]: ...

    def fetchone(self, sql: str, params: Params = ()) -> Row | None: ...

    def fetchall(self, sql: str, params: Params = ()) -> list[Row]: ...

    def execute(self, sql: str, params: Params = ()) -> int: ...

    def executemany(self, sql: str, rows: Iterable[Params]) -> None: ...


class Database(Protocol):
    """The sessions that do not come from the pool: a long read, and a thread's own connection."""

    @property
    def sql(self) -> Statements: ...

    def snapshot(self) -> AbstractAsyncContextManager[Session]:
        """One read transaction on a connection of its own, held for the block.

        Every statement reads the same snapshot, and only TEMP tables take writes.
        The collector's plan holds it for tens of seconds, which no pooled connection may.
        """
        ...

    def sync_session(
        self, *, write: bool = False, answers_within_s: float | None = None
    ) -> AbstractContextManager[SyncSession]:
        """A connection for a worker thread, closed when the block ends. A write needs *write*.

        With *answers_within_s*, PostgreSQL refuses a connection and a statement that take longer. A server process that is
        stopped sends no refusal (nixidae/nixidae#2400). SQLite waits 5 s for a lock and has no limit for the disk.
        """
        ...

    def confirm_writer(self) -> None:
        """Raise :exc:`DatabaseError` when this instance may not write: another took its lease. Takes no lock on SQLite."""
        ...


class Backend(Protocol):
    """The engine half of :class:`LocalStoreDB`: the connections of one database, and what only the engine knows."""

    synchronous: str | None
    """``pragma synchronous`` for a writing SQLite connection. An engine without the pragma ignores it."""

    @property
    def sql(self) -> Statements:
        """The statements of this database. :meth:`probe` may replace them."""
        ...

    def connection(self) -> AbstractAsyncContextManager[Session]: ...

    def transaction(self, name: str, until: float | None = None) -> AbstractAsyncContextManager[Session]:
        """One write transaction on a connection of the pool. *name* as in :meth:`Session.transaction`.

        SQLite admits one writer, so the writers of this process wait in one queue, with no connection in hand. The wait for
        the queue, a connection and the write lock ends at *until*, on the clock of :func:`time.monotonic`, in a
        :exc:`DatabaseBusy`; without it after the busy timeout. PostgreSQL queues its writers itself, and ignores *until*.
        """
        ...

    def database(self) -> Database: ...

    def sync_reader(self) -> SyncReader | None:
        """A synchronous reader for one client session, or ``None`` when the engine gives none."""
        ...

    async def probe(self) -> None:
        """Reach the database once. A database that refuses raises :exc:`DatabaseError`."""
        ...

    async def migrate(self) -> SchemaState:
        """Bring pynixd's tables to this pynixd's version, where the database allows it."""
        ...

    async def checkpoint_wal(self) -> bool:
        """``True`` when a checkpoint ran; ``False`` when the engine or the database has none to run."""
        ...

    async def sync_log(self) -> None:
        """Put every commit so far on the disk. SQLite's ``synchronous = NORMAL`` leaves the last ones to the kernel."""
        ...

    def shared_locks(self) -> SharedLocks | None:
        """The path locks every process on this database sees, made at the first call and closed with the backend.

        ``None`` when the engine has none here: a read-only database, or a platform without the lock it needs.
        """
        ...

    async def close(self) -> None: ...
