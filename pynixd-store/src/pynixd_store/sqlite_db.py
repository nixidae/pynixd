"""The SQLite engine of the store database: Nix's own ``db.sqlite``, with pynixd's tables beside Nix's.

:class:`SqliteBackend` is what :class:`LocalStoreDB` holds for this file: the pool, the open probe, the migrations, the WAL
checkpoint and the session reader. :class:`SqliteDatabase` gives the other sessions: the collector's long read, and a worker
thread's own connection.
"""

from __future__ import annotations

import asyncio
import functools
import os
import sqlite3
import time
from contextlib import asynccontextmanager, closing, contextmanager, suppress
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import TYPE_CHECKING, Any, Concatenate, Final, NamedTuple

import aiosqlite
import anyio
import anyio.to_thread
import structlog

from . import thread_clock
from .crossings import Crossings, Spent, Use
from .database import READS_AT_ONCE, DatabaseBusy, DatabaseError, Params, Row, run_committed
from .db_migrations import SchemaState, apply_migrations
from .db_slots import Checkout, DatabaseSlots, running_query
from .shared_locks import OFD_LOCKS, FileSharedLocks
from .sql import SQLITE, Statements, nix as nix_sql
from .uncut import until_done
from .wal_checkpoint import FALLBACK_PAGES, FORGET_INTERRUPT, NOOP_SINCE, WalCheckpointer
from .write_lock import caller, holding, report_timeout

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Awaitable, Callable, Coroutine, Iterable, Iterator, Sequence
    from contextlib import AbstractAsyncContextManager, AbstractContextManager

    from .database import Session, SyncSession, Write
    from .sql import NixSql

log = structlog.get_logger(__name__)

__all__ = [
    "SQLITE_DEFAULTS",
    "SqliteBackend",
    "SqliteConnections",
    "SqliteDatabase",
    "SyncReader",
    "database_uri",
    "translated",
]

# aiosqlite's own errors for a connection that is closed (`_conn` and `_execute` in `core.py`): the pool
# closed under the block, as the store does when it shuts down.
_AIOSQLITE_CLOSED = frozenset({"no active connection", "Connection closed"})

# This file is the Nix daemon's own database, so contention is normal, not failure: under heavy builders a wait of
# five seconds is too short.
_POOL_BUSY_S = 30.0
"""Also how long a write waits by default: for its turn and the write lock together."""
_READ_PATIENCE_S = 120.0
"""How long a read waits for a connection. Readers that never end then give it an error with their names."""
_BEGIN_BUSY_S = 0.25
"""One try to take the write lock. SQLite does not end the wait before, so a cancelled caller waits for it too."""
_BEGIN_PAUSE_S = 0.05
"""Between two tries: SQLite can refuse at once, without its busy timeout."""
_CHECKPOINT_BUSY_MS = 1000
# Nix's own interval (`openDB`, `local-store.cc:586`), not SQLite's 1000: the first write after a checkpoint starts the
# WAL again and syncs its header with the write lock held. On a loaded disk that held it for up to 0.4 s.
_AUTOCHECKPOINT_PAGES = 40_000
_SNAPSHOT_BUSY_MS = 30_000
# A thread's write waits behind the daemon's writers instead of failing at once: a reconcile that gives up leaves
# the roots stale for that interval.
_THREAD_BUSY_MS = 5_000


@contextmanager
def translated() -> Iterator[None]:
    try:
        yield
    except sqlite3.Error as exc:
        # An extended code, such as `SQLITE_BUSY_SNAPSHOT`, holds the primary one in its low byte. An error of the
        # module itself has no code.
        busy = getattr(exc, "sqlite_errorcode", 0) & 0xFF == sqlite3.SQLITE_BUSY
        raise (DatabaseBusy if busy else DatabaseError)(str(exc)) from exc
    except ValueError as exc:
        if str(exc) not in _AIOSQLITE_CLOSED:
            raise
        raise DatabaseError(str(exc)) from exc


def database_uri(db_path: Path, *, read_only: bool, immutable: bool = False) -> str:
    """The SQLite URI of *db_path*. *immutable* is storage that cannot change (:attr:`StoreLayout.immutable`).

    ``immutable=1`` takes no lock and reads no ``-wal`` or ``-shm``, so it needs no write permission, and a live
    writer's frames are invisible to it.
    """
    if immutable:
        return f"file:{db_path}?mode=ro&immutable=1"
    return f"file:{db_path}?mode={'ro' if read_only else 'rw'}"


class TimedConnection(aiosqlite.Connection):
    """An :mod:`aiosqlite` connection that adds up the three parts of each call since :meth:`begin`."""

    def __init__(self, connector: Callable[[], Any], iter_chunk_size: int = 64) -> None:
        super().__init__(connector, iter_chunk_size)
        self.spent = Spent()
        self.kind: str | None = None
        """The name of the write transaction of this use, or ``None`` for reads."""
        self._gone: asyncio.Future[None] | None = None
        """Set by the thread when the connection is closed, once :meth:`end` asked for it."""
        self._ended = 0.0
        """When the thread ended the last call."""
        self._took = 0.0
        """How long the last call was in the thread."""
        self._locked_at = 0.0
        self._wrote_s = 0.0
        """How long the last :meth:`whole` had the write lock."""
        self.write_over = False
        """The write of this use has ended, and no call of it is left in the thread. So the next write can have the
        connection, whatever happened to the caller."""

    def begin(self) -> None:
        self.spent = Spent()
        self.kind = None
        self.write_over = False

    @contextmanager
    def taking_lock(self) -> Iterator[None]:
        """The calls of the block ask for the write lock: their time in SQLite, and between them, is the wait for it."""
        spent, asked = self.spent, time.perf_counter()
        sqlite_s, ways_s = spent.sqlite_s, spent.to_thread_s + spent.back_s
        self._wrote_s = 0.0
        try:
            yield
            self._locked_at = self._ended
        finally:
            # Between two tries nothing runs in SQLite, so the wait is what the ways, and a whole write, leave of the time.
            spent.sqlite_s = sqlite_s + self._wrote_s
            ways_s = spent.to_thread_s + spent.back_s - ways_s
            spent.lock_s += time.perf_counter() - asked - ways_s - self._wrote_s

    def freed(self) -> None:
        """The last call was the COMMIT."""
        self.spent.locked_s += self._ended - self._locked_at
        self.spent.commit_s += self._took

    async def _execute(self, fn: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:  # noqa: ANN401 -- as aiosqlite
        started = ended = 0.0

        def timed() -> Any:  # noqa: ANN401 -- what *fn* answers
            nonlocal started, ended
            started = time.perf_counter()
            try:
                return fn(*args, **kwargs)
            finally:
                ended = time.perf_counter()

        spent, asked = self.spent, time.perf_counter()
        try:
            return await super()._execute(timed)  # type: ignore[no-untyped-call]  # aiosqlite gives it no types
        finally:
            # The thread of a cancelled call can write both at any time: the clock is read after them.
            done, began = ended, started
            now = time.perf_counter()
            spent.calls += 1
            if done:
                self._ended, self._took = done, done - began
                spent.to_thread_s += began - asked
                spent.sqlite_s += done - began
                spent.back_s += now - done
            elif began:
                # A cancelled caller is here before the thread is.
                spent.to_thread_s += began - asked
                spent.sqlite_s += now - began
            else:
                spent.to_thread_s += now - asked

    async def in_thread(self, call: Callable[[sqlite3.Connection], None]) -> None:
        """*call* on the thread of this connection, in one crossing."""
        await self._execute(call, self._conn)

    async def whole[T](self, write: _WholeWrite[T], busy_ms: int) -> BaseException | None:
        """*write* on the thread of this connection, in one crossing that no cancellation cuts short.

        Answers the cancellation that came in the meantime, for the caller to raise. *write* has the rest.
        """
        if self._gone is not None or not self._running or self._connection is None:
            # The thread may be past its last call, and would never answer.
            raise DatabaseError("Connection closed")
        done: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        asked = time.perf_counter()
        self._tx.put_nowait((done, functools.partial(write.run, self._connection, busy_ms=busy_ms)))
        cancelled = await until_done(done)
        spent = self.spent
        spent.calls += 1
        spent.to_thread_s += write.began - asked
        spent.back_s += time.perf_counter() - write.ended
        self._ended = write.ended
        if write.locked:
            self._wrote_s = write.ended - write.locked
            spent.locked_s += self._wrote_s
            spent.commit_s += write.ended - (write.committing or write.ended)
            spent.cpu_s += write.cpu_s
            spent.runnable_s += write.runnable_s
            spent.blocks += write.blocks
            spent.commit_blocks += write.commit_blocks
        return cancelled

    async def end(self, *, interrupt: bool) -> BaseException | None:
        """Close the connection, and then end its thread. The cancellation that came in the meantime, for the caller to raise.

        The close waits in the thread behind every other call, and no cancellation cuts the wait for it. So whoever ends a
        connection knows that no write of it lands later, whatever call was cut before.

        *interrupt* stops the statement that runs; without it the calls that wait are done first. A second caller waits for
        the same close.
        """
        if self._gone is not None:
            return await until_done(self._gone)
        if not self._running or self._connection is None:
            return None
        raw = self._connection
        if interrupt:
            with suppress(sqlite3.Error):
                raw.interrupt()
        loop = asyncio.get_running_loop()
        closed = self._gone = loop.create_future()
        cancelled = None
        if interrupt:
            # The thread and the loop hold the cursor of a cut call until the answer of the next one is here. An open cursor
            # keeps the connection interrupted (:data:`FORGET_INTERRUPT`).
            answered = loop.create_future()
            self._tx.put_nowait((answered, _nothing))
            cancelled = await until_done(answered)
        self._tx.put_nowait((closed, functools.partial(_close, raw, interrupted=interrupt)))
        cancelled = await until_done(closed) or cancelled
        if (error := closed.exception()) is not None:
            log.warning("db_close_failed", exc_info=error)
        # What is left is the thread, and `aiosqlite` tells it to end also when this wait is cut.
        with anyio.CancelScope(shield=True):
            try:
                await self.close()
            except anyio.get_cancelled_exc_class() as again:
                cancelled = again
            except (ValueError, sqlite3.Error) as error:
                log.warning("db_close_failed", exc_info=error)
        return cancelled


def _nothing() -> None:
    pass


def _close(raw: sqlite3.Connection, *, interrupted: bool) -> None:
    if interrupted:
        with suppress(sqlite3.Error):
            raw.execute(FORGET_INTERRUPT)
            # An open write keeps its own close from the WAL.
            raw.rollback()
    raw.close()


def holds_valid_paths(db_path: Path) -> bool:
    """Whether the ``db.sqlite`` at *db_path* exists and registers a path."""
    if not db_path.exists():
        return False
    with closing(sqlite3.connect(database_uri(db_path, read_only=True), uri=True)) as file:
        if file.execute("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'ValidPaths'").fetchone() is None:
            return False
        return file.execute(nix_sql.sqlite(provenance=False).any_valid_path).fetchone() is not None


class SqliteSession:
    """A :class:`Session` over one :mod:`aiosqlite` connection."""

    def __init__(self, conn: aiosqlite.Connection, sql: Statements, db_path: Path) -> None:
        self._conn = conn
        self._db_path = db_path
        self.sql = sql

    async def _in_thread[**P, T](
        self, call: Callable[Concatenate[SqliteSyncSession, P], T], *args: P.args, **kwargs: P.kwargs
    ) -> T:
        """*call* on the thread of the connection, in one crossing: its cursor, the rows and the close of the cursor."""
        with translated():
            session = SqliteSyncSession(self._conn._conn, self.sql, self._db_path)
            answer: T = await self._conn._execute(call, session, *args, **kwargs)  # type: ignore[no-untyped-call]  # aiosqlite gives it no types
        return answer

    async def fetchone(self, sql: str, params: Params = ()) -> Row | None:
        return await self._in_thread(SqliteSyncSession.fetchone, sql, params)

    async def fetchall(self, sql: str, params: Params = ()) -> list[Row]:
        return await self._in_thread(SqliteSyncSession.fetchall, sql, params)

    async def fetchall_each(self, sql: str, each: Sequence[Params]) -> list[list[Row]]:
        return await self._in_thread(SqliteSyncSession.fetchall_each, sql, each)

    async def execute(self, sql: str, params: Params = ()) -> int:
        return await self._in_thread(SqliteSyncSession.execute, sql, params)

    async def executemany(self, sql: str, rows: Iterable[Params]) -> None:
        await self._in_thread(SqliteSyncSession.executemany, sql, rows)

    async def insert(self, sql: str, params: Params = ()) -> int:
        return await self._in_thread(SqliteSyncSession.insert, sql, params)

    def transaction(self, name: str | None = None) -> AbstractAsyncContextManager[None]:
        return self.write(name or caller(), time.monotonic() + _POOL_BUSY_S)

    @asynccontextmanager
    async def write(self, name: str, until: float) -> AsyncIterator[None]:
        """:meth:`transaction`, which gives up the wait for the write lock at *until* (:func:`time.monotonic`)."""
        conn = self._conn
        if not isinstance(conn, TimedConnection):
            raise TypeError("only a connection of SqliteBackend writes")
        conn.kind = name
        with conn.taking_lock():
            await self._begin(conn, name, until)
        with holding(self._db_path, name) as hold:
            try:
                yield
                hold.committing = time.monotonic()
                with translated():
                    await conn.commit()
                conn.freed()
                conn.write_over = True
            except BaseException:
                # A failed rollback must not replace the error that caused it. The connection does
                # not go back to the pool, so the transaction dies with it.
                with anyio.CancelScope(shield=True):
                    try:
                        with translated():
                            # A cancelled statement can run on in the thread, with the rollback behind it.
                            await conn.interrupt()
                            await conn.rollback()
                    except DatabaseError:
                        log.debug("db_rollback_failed", exc_info=True)
                raise

    async def _begin(self, conn: TimedConnection, name: str, until: float) -> None:
        """Take the write lock with IMMEDIATE, in tries of :data:`_BEGIN_BUSY_S`.

        A deferred transaction that upgrades in WAL mode can fail with SQLITE_BUSY_SNAPSHOT without waiting. Nix's connection
        enforces the foreign keys of ``Refs`` (``openDB``), and a pooled one does not by default: :obj:`invalidate_path`
        relies on their cascade.
        """
        await self._with_lock(name, until, lambda ms: conn.in_thread(functools.partial(_begin_immediate, busy_ms=ms)))

    async def whole[T](self, name: str, write: Write[T], until: float) -> tuple[_WholeWrite[T], BaseException | None]:
        """:meth:`Backend.run_write` on this connection: the write that is over, and the cancellation that came meanwhile."""
        conn = self._conn
        if not isinstance(conn, TimedConnection):
            raise TypeError("only a connection of SqliteBackend writes")
        conn.kind = name

        async def attempt(busy_ms: int) -> tuple[_WholeWrite[T], BaseException | None]:
            whole = _WholeWrite(name, write, self.sql, self._db_path)
            cancelled = await conn.whole(whole, busy_ms)
            conn.write_over = whole.over
            if cancelled is None and isinstance(whole.error, _LockRefused):
                raise whole.error
            return whole, cancelled

        with conn.taking_lock():
            return await self._with_lock(name, until, attempt)

    async def _with_lock[T](self, name: str, until: float, attempt: Callable[[int], Awaitable[T]]) -> T:
        """Call *attempt* with a busy timeout in milliseconds until it gets the write lock, or :exc:`DatabaseBusy` at *until*."""
        asked = reported = time.monotonic()
        while True:
            left = max(until - time.monotonic(), 0.0)
            try:
                with translated():
                    return await attempt(int(min(left, _BEGIN_BUSY_S) * 1000))
            except _LockRefused as refused:
                now = time.monotonic()
                over = now + _BEGIN_PAUSE_S >= until
                if over or now - reported >= _POOL_BUSY_S:
                    reported = now
                    holder = await anyio.to_thread.run_sync(report_timeout, self._db_path, name, now - asked)
                    if over:
                        text = (
                            f"{name} waited {now - asked:.1f} s for the write lock of {self._db_path}: {holder} has it"
                        )
                        raise DatabaseBusy(text) from refused
            await anyio.sleep(_BEGIN_PAUSE_S)


class _LockRefused(DatabaseBusy):
    """``BEGIN`` did not get the write lock, so nothing has run."""


def _begin_immediate(conn: sqlite3.Connection, *, busy_ms: int) -> None:
    conn.execute("PRAGMA foreign_keys = 1")
    conn.execute(f"PRAGMA busy_timeout = {busy_ms}")
    try:
        with translated():
            conn.execute("BEGIN IMMEDIATE")
    except DatabaseBusy as busy:
        raise _LockRefused(str(busy)) from busy
    finally:
        # COMMIT waits for readers when there is no WAL.
        conn.execute(f"PRAGMA busy_timeout = {int(_POOL_BUSY_S * 1000)}")


@dataclass(slots=True)
class _WholeWrite[T]:
    """One write as one call to the thread of its connection. The times are of :func:`time.perf_counter`, or 0."""

    name: str
    write: Write[T]
    sql: Statements
    db_path: Path
    began: float = 0.0
    locked: float = 0.0
    committing: float = 0.0
    ended: float = 0.0
    cpu_s: float = 0.0
    runnable_s: float = 0.0
    blocks: int = 0
    commit_blocks: int = 0
    answer: list[T] = field(default_factory=list)
    """What the write returned, once its rows are there."""
    error: BaseException | None = None
    over: bool = False
    """Whether it committed, or its own rules refused it and it rolled back. Not after an error of the database."""

    def run(self, conn: sqlite3.Connection, *, busy_ms: int) -> None:
        self.began = time.perf_counter()
        # The first call of a thread opens its file: not with the write lock in hand.
        thread_clock.runnable_s()
        try:
            self._run(conn, busy_ms)
        except BaseException as error:
            # After the COMMIT the write is a success, whatever the report of it does.
            if not self.answer:
                self.error = error
        finally:
            self.ended = time.perf_counter()
            if self.locked:
                self.cpu_s += time.thread_time()
                read = thread_clock.blocks_read()
                self.blocks += read
                if self.committing:
                    self.commit_blocks += read
                self.runnable_s += thread_clock.runnable_s()

    def _run(self, conn: sqlite3.Connection, busy_ms: int) -> None:
        with translated():
            _begin_immediate(conn, busy_ms=busy_ms)
        self.locked = time.perf_counter()
        self.cpu_s, self.runnable_s = -time.thread_time(), -thread_clock.runnable_s()
        self.blocks = -thread_clock.blocks_read()
        with holding(self.db_path, self.name) as hold:
            try:
                answer = _run_through(self.name, self.write(_ThreadSession(conn, self.sql, self.db_path)))
                self.commit_blocks = -thread_clock.blocks_read()
                hold.committing, self.committing = time.monotonic(), time.perf_counter()
                with translated():
                    conn.commit()
                self.answer.append(answer)
                self.over = True
            except BaseException as error:
                # A failed rollback must not replace the error that caused it.
                try:
                    conn.rollback()
                    self.over = not isinstance(error, (DatabaseError, sqlite3.Error))
                except sqlite3.Error:
                    log.debug("db_rollback_failed", exc_info=True)
                raise

    def result(self) -> T:
        if self.error is not None:
            raise self.error
        return self.answer[0]


def _run_through[T](name: str, write: Coroutine[Any, Any, T]) -> T:
    """Run *write* to its end without an event loop. It can, because :class:`_ThreadSession` answers at once."""
    try:
        write.send(None)
    except StopIteration as ended:
        answer: T = ended.value
        return answer
    finally:
        write.close()
    raise RuntimeError(f"{name} waits for something other than its session, with the write lock in hand")


class SqliteSyncSession:
    """A :class:`SyncSession` over one :mod:`sqlite3` connection in autocommit mode."""

    def __init__(self, conn: sqlite3.Connection, sql: Statements, db_path: Path) -> None:
        self._conn = conn
        self._db_path = db_path
        self.sql = sql

    def fetchone(self, sql: str, params: Params = ()) -> Row | None:
        # The cursor closes here: an open statement holds a shared lock on the file.
        with translated(), closing(self._conn.execute(sql, params)) as cursor:
            row = cursor.fetchone()
        return None if row is None else tuple(row)

    def fetchall(self, sql: str, params: Params = ()) -> list[Row]:
        with translated():
            return [tuple(row) for row in self._conn.execute(sql, params).fetchall()]

    def fetchall_each(self, sql: str, each: Sequence[Params]) -> list[list[Row]]:
        return [self.fetchall(sql, params) for params in each]

    def execute(self, sql: str, params: Params = ()) -> int:
        with translated(), closing(self._conn.execute(sql, params)) as cursor:
            return cursor.rowcount

    def executemany(self, sql: str, rows: Iterable[Params]) -> None:
        with translated():
            self._conn.executemany(sql, rows)

    def insert(self, sql: str, params: Params = ()) -> int:
        with translated():
            row_id = self._conn.execute(sql, params).lastrowid
        if row_id is None:
            raise DatabaseError(f"the statement added no row: {sql.strip()}")
        return row_id

    def transaction(self, name: str | None = None) -> AbstractContextManager[None]:
        return self._transaction(name or caller())

    @contextmanager
    def _transaction(self, name: str) -> Iterator[None]:
        asked = time.monotonic()
        try:
            self.execute("BEGIN IMMEDIATE")
        except DatabaseBusy:
            report_timeout(self._db_path, name, time.monotonic() - asked)
            raise
        with holding(self._db_path, name) as hold:
            try:
                yield
                hold.committing = time.monotonic()
                self.execute("COMMIT")
            except BaseException:
                try:
                    self.execute("ROLLBACK")
                except DatabaseError:
                    log.debug("db_rollback_failed", exc_info=True)
                raise


class _ThreadSession:
    """A :class:`Session` for the thread of its connection: no statement of it suspends its caller."""

    def __init__(self, conn: sqlite3.Connection, sql: Statements, db_path: Path) -> None:
        self._session = SqliteSyncSession(conn, sql, db_path)
        self.sql = sql

    def transaction(self, name: str | None = None) -> AbstractAsyncContextManager[None]:
        raise DatabaseError(f"{name or caller()} begins a transaction inside a write, which is one")

    async def fetchone(self, sql: str, params: Params = ()) -> Row | None:
        return self._session.fetchone(sql, params)

    async def fetchall(self, sql: str, params: Params = ()) -> list[Row]:
        return self._session.fetchall(sql, params)

    async def fetchall_each(self, sql: str, each: Sequence[Params]) -> list[list[Row]]:
        return self._session.fetchall_each(sql, each)

    async def execute(self, sql: str, params: Params = ()) -> int:
        return self._session.execute(sql, params)

    async def executemany(self, sql: str, rows: Iterable[Params]) -> None:
        self._session.executemany(sql, rows)

    async def insert(self, sql: str, params: Params = ()) -> int:
        return self._session.insert(sql, params)


class SqliteDatabase:
    """The :class:`Database` of one ``db.sqlite``."""

    def __init__(
        self,
        db_path: Path,
        sql: Statements = SQLITE,
        *,
        immutable: bool = False,
        synchronous: str | None = None,
        checkpoint_pages: int = _AUTOCHECKPOINT_PAGES,
    ) -> None:
        self.db_path = db_path
        self.sql = sql
        self.immutable = immutable
        self.synchronous = synchronous
        self.checkpoint_pages = checkpoint_pages

    @asynccontextmanager
    async def snapshot(self) -> AsyncIterator[Session]:
        """``mode=ro``: TEMP tables take no lock Nix waits on, and a long read holds back only WAL checkpoints."""
        with translated():
            conn = await aiosqlite.connect(
                database_uri(self.db_path, read_only=True, immutable=self.immutable), uri=True, isolation_level=None
            )
        try:
            session = SqliteSession(conn, self.sql, self.db_path)
            await session.execute(f"PRAGMA busy_timeout = {_SNAPSHOT_BUSY_MS}")
            await session.execute("BEGIN")
            yield session
        finally:
            with anyio.CancelScope(shield=True):
                await conn.interrupt()
                await conn.close()

    @contextmanager
    def sync_session(
        self,
        *,
        write: bool = False,
        answers_within_s: float | None = None,  # noqa: ARG002 -- `_THREAD_BUSY_MS` is the limit of every one
    ) -> Iterator[SyncSession]:
        with translated():
            conn = sqlite3.connect(
                database_uri(self.db_path, read_only=not write, immutable=self.immutable),
                uri=True,
                isolation_level=None,
            )
        try:
            session = SqliteSyncSession(conn, self.sql, self.db_path)
            session.execute(f"PRAGMA busy_timeout = {_THREAD_BUSY_MS}")
            if write:
                for pragma in _writer_pragmas(self.synchronous, self.checkpoint_pages):
                    session.execute(pragma)
            yield session
        finally:
            conn.close()

    def confirm_writer(self) -> None:
        """Nothing to confirm: no lease guards the file."""


class SyncReader:
    """One synchronous read-only :mod:`sqlite3` connection for one client session.

    The point is to keep a ``SELECT`` off a thread hop. A read through the
    pool goes to :mod:`aiosqlite`, which runs every statement on a worker thread
    and wakes the event loop when it answers. Measured on this machine, that
    hop is 59 us for one ``SELECT 1 FROM ValidPaths WHERE path = ?``, while the
    same query on a synchronous connection is 3.2 us (18x). A build sends one
    ``IsValidPath`` for every derivation of its closure, so the hop is the cost
    that the fast path was meant to remove.

    **It belongs to a session, not to the store.** A build is a burst of
    reads, and SQLite serialises statements on one connection, so a shared
    connection would let one client's slow query wait behind another's. One
    connection for each client keeps that wait out of the other sessions, and
    it is what makes running the query on the event loop safe in the first
    place: the only work it can block is the client that asked for it.

    The connection is read-only, and it reads a store database that holds a
    rollback journal or a WAL. In WAL a reader never blocks the writer; in a
    rollback journal a running ``SELECT`` takes a shared lock that a writer
    waits behind. A single statement over an indexed ``path`` is short, and the
    write path of :mod:`pynixd` is on the same event loop, so the lock is held for
    as long as a Python call and not for a thread hop.
    """

    def __init__(self, db_path: Path, sql: NixSql = nix_sql.SQLITE, *, immutable: bool = False) -> None:
        self.db_path = db_path
        self.sql = sql
        self.immutable = immutable
        self._conn: sqlite3.Connection | None = None
        self._unavailable = False

    def _connection(self) -> sqlite3.Connection | None:
        if self._unavailable:
            return None
        if self._conn is None:
            try:
                conn = sqlite3.connect(database_uri(self.db_path, read_only=True, immutable=self.immutable), uri=True)
                # A read must never be what stops a store from working. The
                # write path of the store is Nix's, and pynixd waits behind it
                # here rather than failing the query.
                conn.execute("PRAGMA busy_timeout = 5000")
            except sqlite3.Error as exc:
                self._unavailable = True
                log.warning(
                    "sync_reader_unavailable",
                    db_path=str(self.db_path),
                    error=str(exc),
                    detail="reads of this store go back to the pooled aiosqlite connection",
                )
                return None
            self._conn = conn
        return self._conn

    def is_valid_path(self, path: str) -> bool | None:
        """Whether ``ValidPaths`` holds *path*, or ``None`` when no read happened.

        ``None`` says that this connection could not answer, and the caller
        must use the pooled connection instead. It is the same answer over
        every failure, because the fast path is an optimization and a store
        that a client may still build from must never be reported invalid.
        """
        conn = self._connection()
        if conn is None:
            return None
        try:
            cursor = conn.execute(self.sql.is_valid_path, (path,))
        except sqlite3.Error:
            log.debug("sync_reader_query_failed", exc_info=True)
            return None
        try:
            return cursor.fetchone() is not None
        finally:
            cursor.close()

    def query_path_info(self, path: str) -> tuple[tuple[Any, ...] | None, list[str]] | None:
        """The ``ValidPaths`` row and reference paths for *path*.

        One statement carries both: the info columns repeat on every row
        and the last column holds one reference, so a path with no
        references reads back as a single row with a null reference. ``None``
        when no read happened, and the caller must use the pooled connection
        instead -- the same contract as :meth:`is_valid_path`. A ``(None, [])`` pair
        means the read happened and the path is not valid, so the caller
        answers ``valid=False``.
        """
        conn = self._connection()
        if conn is None:
            return None
        try:
            cursor = conn.execute(self.sql.path_info_with_refs, (path,))
        except sqlite3.Error:
            log.debug("sync_reader_query_failed", exc_info=True)
            return None
        try:
            rows = cursor.fetchall()
        finally:
            cursor.close()
        if not rows:
            return (None, [])
        return (tuple(rows[0][:9]), [r[9] for r in rows if r[9] is not None])

    def close(self) -> None:
        if self._conn is not None:
            self._conn.close()
            self._conn = None


async def create_wal_database(db_path: Path) -> None:
    """Make the SQLite file *db_path* if it is missing, in WAL mode; a refusal raises :exc:`DatabaseError`.

    ``mode=rw``, which the pool opens with, does not make a missing file.
    """
    with translated():
        async with aiosqlite.connect(db_path) as conn:
            await conn.execute("PRAGMA journal_mode = WAL")


def _sync_file(path: Path) -> None:
    try:
        fd = os.open(path, os.O_RDONLY | os.O_CLOEXEC)
    except FileNotFoundError:
        return  # no WAL: each commit synced itself, or a checkpoint took it all
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


@dataclass(frozen=True, slots=True)
class SqliteConnections:
    """How many connections one ``db.sqlite`` gets, and how much of it each keeps in memory."""

    readers: int = 8
    reader_cache_mib: int | None = None
    """For each reader. ``None``: SQLite's own, 2,000 KiB."""
    writer_cache_mib: int | None = None


SQLITE_DEFAULTS: Final = SqliteConnections()


class _Turn(NamedTuple):
    """The turn of a write, which it has when it asks for a connection."""

    write: str
    waited_s: float
    behind: str | None
    """Who had the turn when it asked."""


class SqliteBackend:
    """The engine half of :class:`LocalStoreDB` for one ``db.sqlite``: its connection pool and everything that knows the file."""

    def __init__(
        self,
        db_path: Path,
        *,
        read_only: bool,
        immutable: bool = False,
        connections: SqliteConnections = SQLITE_DEFAULTS,
    ) -> None:
        self.db_path = db_path
        self.read_only = read_only or immutable
        #: The database of storage that cannot change (:attr:`StoreLayout.immutable`), read with no lock.
        self.immutable = immutable

        self.sql = SQLITE
        """The statements of this database. :meth:`probe` checks ``ValidPaths`` for ``provenance`` once, and picks Nix's set."""

        self.synchronous: str | None = None
        """``pragma synchronous`` for a writing connection: ``NORMAL``, or ``OFF`` without ``fsync-metadata``
        (``local-store.cc:536``). ``None`` until the engine reads its settings; SQLite's default stands until then."""
        self.checkpoint_pages = _AUTOCHECKPOINT_PAGES
        """How many pages the WAL holds before a checkpoint."""
        self._checkpointer: WalCheckpointer | None = None
        self._pragmas_of: dict[aiosqlite.Connection, tuple[str, ...]] = {}

        self._all_conns: list[TimedConnection] = []
        self._idle_conns: list[TimedConnection] = []
        self._write_conn: TimedConnection | None = None
        """The connection of the last write. No read gets it: SQLite empties the cache of a connection when another one
        commits, so only a connection that makes all writes still has the pages at the next one."""
        self.connections = connections
        self.slots = DatabaseSlots(db_path, connections.readers)
        """The places of the readers."""
        self.writers = DatabaseSlots(db_path, 1)
        """The queue of this process's writers. SQLite admits one, and has no queue: eight that asked it at once kept every
        connection from the readers, and the one that waited longest could wait on."""
        self._crossings = Crossings(db_path)
        self._shared_locks: FileSharedLocks | None = None

    @asynccontextmanager
    async def acquire_conn(
        self, until: float | None = None, turn: _Turn | None = None
    ) -> AsyncIterator[TimedConnection]:
        """A reader's connection from the pool, or :exc:`DatabaseBusy` at *until* (:meth:`DatabaseSlots.acquire`).

        Without *until*, after :data:`_READ_PATIENCE_S`.

        With its *turn*, the connection of the writes. It takes no place of a reader, so it waits for nothing.

        A connection goes back only from a clean exit with no
        transaction open, or after a write that is over. Every other connection is interrupted and closed:
        this file is Nix's own database, and a pooled connection that kept a
        transaction held its lock for four hours on 2026-10-06 (#697).
        """
        queue = self.slots if turn is None else self.writers
        checkout: Checkout | None = None
        asked = time.monotonic()
        if turn is None:
            try:
                checkout = await self.slots.acquire(asked + _READ_PATIENCE_S if until is None else until)
            except BaseException as error:
                use = Use.of(Spent(), queue_s=0.0, slot_s=time.monotonic() - asked, held_s=0.0)
                self._crossings.add(running_query(), use, error=error)
                raise
        got = time.monotonic()
        conn: TimedConnection | None = None
        clean = False
        failed: BaseException | None = None
        until_failed_s = 0.0

        def over(held_s: float, error: BaseException | None = None) -> None:
            spent = Spent() if conn is None else conn.spent
            waited_s, behind = (0.0, None) if turn is None else (turn.waited_s, turn.behind)
            use = Use.of(spent, queue_s=waited_s, slot_s=got - asked, held_s=held_s)
            if turn is not None:
                kind = turn.write
            else:
                kind = (conn and conn.kind) or (running_query() if checkout is None else checkout.asked_by().query)
            self._crossings.add(kind, use, spent.calls, behind=behind, error=error)

        try:
            queue.refuse_when_closed()
            conn = self._idle_conn(turn) or await self._connect(turn)
            conn.begin()
            # Nobody closes a connection that is made after :meth:`close`, and its thread keeps the process alive.
            queue.refuse_when_closed()
            await self._apply_writer_pragmas(conn)

            yield conn
            clean = True
            over(time.monotonic() - got)
        except BaseException as error:
            failed, until_failed_s = error, time.monotonic() - got
            raise
        finally:
            cancelled = None
            try:
                if conn is not None:
                    cancelled = await self._checkin(conn, turn, clean=clean)
            finally:
                if checkout is not None:
                    self.slots.release(checkout)
                if failed is not None and not clean:
                    over(until_failed_s, failed)
            if cancelled is not None:
                raise cancelled

    def _idle_conn(self, turn: _Turn | None) -> TimedConnection | None:
        if turn is None:
            return self._idle_conns.pop() if self._idle_conns else None
        conn, self._write_conn = self._write_conn, None
        return conn

    async def _connect(self, turn: _Turn | None) -> TimedConnection:
        uri = database_uri(self.db_path, read_only=self.read_only, immutable=self.immutable)
        sizes = self.connections
        cache_mib = sizes.reader_cache_mib if turn is None else sizes.writer_cache_mib
        conn = TimedConnection(functools.partial(_open, uri, cache_mib))
        await conn
        self._all_conns.append(conn)
        return conn

    async def _apply_writer_pragmas(self, conn: aiosqlite.Connection) -> None:
        """The pragmas are the connection's own, so each writing connection takes them once."""
        pragmas = _writer_pragmas(self.synchronous, self._writer_checkpoint_pages)
        if self.read_only or self._pragmas_of.get(conn) == pragmas:
            return
        for pragma in pragmas:
            async with conn.execute(pragma):
                pass
        self._pragmas_of[conn] = pragmas

    async def _checkin(self, conn: TimedConnection, turn: _Turn | None, *, clean: bool) -> BaseException | None:
        """Keep *conn* when it is provably idle; otherwise close it. The cancellation that came in the meantime, to raise.

        A checkout that raised or was cancelled may still have a statement
        running on the connection's thread, so it never returns to the
        pool, whatever ``in_transaction`` says. A clean checkout that left a
        transaction open is a caller bug: it is logged, and the connection
        closes too, which rolls the transaction back.

        A write says itself that it is over (:attr:`TimedConnection.write_over`): one whose caller was cancelled during the
        COMMIT is, and its connection has the cache that the next write needs.

        The interrupt stops a running statement at once, so the close that
        follows is quick. The close has no timeout on purpose: a connection
        given up on before it closed is the leak this exists to prevent.
        """
        ended = clean if turn is None else conn.write_over and not self.writers.closed
        try:
            # Only then: SQLite answers this after the statement that runs, and the event loop would wait for it.
            idle = ended and not conn.in_transaction
        except Exception:
            idle = False
        if idle:
            if turn is None:
                self._idle_conns.append(conn)
            else:
                self._write_conn = conn
            return None
        with suppress(ValueError):
            self._all_conns.remove(conn)
        self._pragmas_of.pop(conn, None)
        cancelled = await conn.end(interrupt=True)
        if ended:
            log.warning("db_checkin_open_transaction")
        return cancelled

    @asynccontextmanager
    async def connection(self) -> AsyncIterator[Session]:
        # The session translates its own statements; this covers the connect and the pool's own pragma.
        with translated():
            async with self.acquire_conn() as conn:
                yield SqliteSession(conn, self.sql, self.db_path)

    @asynccontextmanager
    async def transaction(self, name: str, until: float | None = None) -> AsyncIterator[Session]:
        until = time.monotonic() + _POOL_BUSY_S if until is None else until
        async with self._writer(name, until) as session, session.write(name, until):
            yield session

    async def run_write[T](
        self, name: str, write: Write[T], until: float | None = None, committed: Callable[[T], None] | None = None
    ) -> T:
        until = time.monotonic() + _POOL_BUSY_S if until is None else until
        async with self._writer(name, until) as session:
            whole, cancelled = await session.whole(name, write, until)
            # No `await` between the end of the write and this: a cancellation would keep it from running.
            if whole.error is None:
                run_committed(name, committed, whole.result())
            if cancelled is not None:
                if whole.error is not None:
                    log.debug("db_write_failed_after_cancel", writer=name, exc_info=whole.error)
                raise cancelled
            return whole.result()

    @asynccontextmanager
    async def _writer(self, name: str, until: float) -> AsyncIterator[SqliteSession]:
        """The turn of a writer, and the connection of the writes. The write lock is not taken yet."""
        asked = time.monotonic()
        task = asyncio.current_task()
        if self.writers.holds(task):
            raise DatabaseError(f"{name} begins a write inside a write to {self.db_path}, and would wait for itself")
        if self.slots.holds(task):
            raise DatabaseError(
                f"{name} begins a write inside a read of {self.db_path}, and would keep a reader's connection while it waits"
            )
        behind = next((who for who, _ in self.writers.holders()), None)
        try:
            place = await self.writers.acquire(until, name)
        except BaseException as error:
            use = Use.of(Spent(), queue_s=time.monotonic() - asked, slot_s=0.0, held_s=0.0)
            self._crossings.add(name, use, behind=behind, error=error)
            if not isinstance(error, DatabaseBusy):
                raise
            await anyio.to_thread.run_sync(report_timeout, self.db_path, name, time.monotonic() - asked)
            raise
        try:
            with translated():
                async with self.acquire_conn(turn=_Turn(name, time.monotonic() - asked, behind)) as conn:
                    yield SqliteSession(conn, self.sql, self.db_path)
        finally:
            self.writers.release(place)

    @property
    def reads_at_once(self) -> int:
        # Two connections stay for the others: the clients wait behind these reads.
        return min(max(self.connections.readers - 2, 1), READS_AT_ONCE)

    def database(self) -> SqliteDatabase:
        return SqliteDatabase(
            self.db_path,
            self.sql,
            immutable=self.immutable,
            synchronous=self.synchronous,
            checkpoint_pages=self._writer_checkpoint_pages,
        )

    def sync_reader(self) -> SyncReader:
        return SyncReader(self.db_path, self.sql.nix, immutable=self.immutable)

    async def probe(self) -> None:
        """Read the file once, and pick Nix's statements for its ``ValidPaths``. A database that refuses raises :exc:`DatabaseError`."""
        try:
            with translated():
                await self._probe()
        except OSError as exc:
            raise DatabaseError(str(exc)) from exc

    async def _probe(self) -> None:
        async with self.acquire_conn() as db:
            if not self.read_only:
                # The journal mode is Nix's to choose, and this used to set
                # WAL unconditionally. Nix picks it from `use-sqlite-wal`
                # (`settings.useSQLiteWAL ? "wal" : "truncate"`) and rewrites
                # the mode on every `LocalStore` open when it differs, so
                # forcing it here made the two flip the file back and forth.
                # The setting defaults to true, so nothing changes on a
                # normal machine; where it is false -- WSL1, or a store a
                # person put on a network filesystem -- it is false for a
                # reason and pynixd must not overrule it.
                async with db.execute("PRAGMA main.journal_mode") as cursor:
                    row = await cursor.fetchone()
                journal_mode = str(row[0]).lower() if row else "unknown"
                if journal_mode != "wal":
                    log.info(
                        "nix_db_journal_mode_not_wal",
                        db_path=self.db_path,
                        journal_mode=journal_mode,
                        detail="readers and writers of this database serialise; Nix chose the mode",
                    )
            # `async with`, and the row is read. A cursor that stops on
            # its first row holds a shared lock on the file until it is
            # closed, and this connection then goes back to the pool and
            # holds that lock for the life of the process. In a rollback
            # journal that blocks every writer, so `apply_migrations`
            # waited out its whole busy timeout and then reported the
            # database as locked. WAL hid it: a reader there does not
            # block a writer, and a Nix store is WAL unless
            # `use-sqlite-wal` is off.
            async with db.execute("SELECT 1 FROM ValidPaths LIMIT 1") as cursor:
                await cursor.fetchone()
            async with db.execute("SELECT name FROM pragma_table_info('ValidPaths')") as cursor:
                columns = {str(row[0]) for row in await cursor.fetchall()}
            self.sql = replace(SQLITE, nix=nix_sql.sqlite(provenance="provenance" in columns))

    async def migrate(self) -> SchemaState:
        return await apply_migrations(self.db_path, read_only=self.read_only, immutable=self.immutable)

    @property
    def _writer_checkpoint_pages(self) -> int:
        keeper = self._checkpointer
        return FALLBACK_PAGES if keeper is not None and keeper.works else self.checkpoint_pages

    async def checkpoint_loop(self) -> None:
        """Copy a full WAL for the writers (:class:`WalCheckpointer`), until the caller is cancelled."""
        if sqlite3.sqlite_version_info < NOOP_SINCE:
            log.info("db_checkpoint_loop_needs_newer_sqlite", version=sqlite3.sqlite_version)
            return
        self._checkpointer = WalCheckpointer(
            self.db_path, full_pages=self.checkpoint_pages, synchronous=self.synchronous, writers=self.writers
        )
        await self._checkpointer.run()

    async def checkpoint_wal(self) -> bool:
        """Checkpoint the whole WAL into the database and truncate it to zero.

        ``True`` when a checkpoint ran, busy or not; ``False`` when the database is read-only.

        SQLite reuses a WAL file from its start after a checkpoint but never
        shrinks it, and Nix sets no ``journal_size_limit``: on dynhetz the WAL
        stood at 1.8 GB beside a 1.6 GB database. A TRUNCATE checkpoint
        needs every reader on the newest snapshot and blocks new writers
        while it waits, so the wait is one second: a busy store skips this
        pass and the next one tries again. Its own connection, never a
        pooled one, so nothing it leaves can reach another caller.
        """
        if self.read_only:
            return False
        wal = Path(f"{self.db_path}-wal")
        before = await anyio.to_thread.run_sync(_size_or_none, wal)
        try:
            async with aiosqlite.connect(f"file:{self.db_path}?mode=rw", uri=True, isolation_level=None) as conn:
                await conn.execute(f"PRAGMA busy_timeout = {_CHECKPOINT_BUSY_MS}")
                if self.synchronous is not None:
                    await conn.execute(f"PRAGMA synchronous = {self.synchronous}")
                # TRUNCATE copies the WAL with the write lock held; PASSIVE copies it without, and leaves little to copy.
                async with conn.execute("PRAGMA wal_checkpoint(PASSIVE)") as cursor:
                    await cursor.fetchone()
                async with conn.execute("PRAGMA wal_checkpoint(TRUNCATE)") as cursor:
                    row = await cursor.fetchone()
        except aiosqlite.Error:
            log.warning("db_wal_checkpoint_failed", exc_info=True)
            return True
        if row is None:
            return True
        busy, frames, checkpointed = row
        log.info(
            "db_wal_checkpoint",
            busy=bool(busy),
            frames=frames,
            checkpointed=checkpointed,
            wal_bytes_before=before,
            wal_bytes_after=await anyio.to_thread.run_sync(_size_or_none, wal),
        )
        return True

    async def sync_log(self) -> None:
        # Takes no lock: SQLite's are on the database file and on `-shm`, so to open and close this one drops none.
        await anyio.to_thread.run_sync(_sync_file, Path(f"{self.db_path}-wal"))

    def shared_locks(self) -> FileSharedLocks | None:
        """OFD locks on ``bucket.locks`` beside the database file."""
        if self.read_only or not OFD_LOCKS:
            return None
        if self._shared_locks is None:
            self._shared_locks = FileSharedLocks(self.db_path.parent / "bucket.locks")
        return self._shared_locks

    async def close(self) -> None:
        # Who waits hears it now. Each running call ends first, and who has a connection gets :exc:`DatabaseError` for the
        # next one.
        self.writers.close()
        self.slots.close()
        try:
            if self._shared_locks is not None:
                await self._shared_locks.close()
        finally:
            await self._close_connections()

    async def _close_connections(self) -> None:
        conns = list(self._all_conns)
        self._all_conns.clear()
        self._idle_conns.clear()
        self._write_conn = None
        cancelled = None
        for conn in conns:
            cancelled = await conn.end(interrupt=False) or cancelled
        if cancelled is not None:
            raise cancelled


def _open(uri: str, cache_mib: int | None) -> sqlite3.Connection:
    conn = sqlite3.connect(uri, uri=True, timeout=_POOL_BUSY_S)
    if cache_mib is not None:
        # Here, not in a call of its own: when that one is cancelled, nobody knows the connection.
        try:
            conn.execute(f"PRAGMA cache_size = {-1024 * cache_mib}")
        except BaseException:
            conn.close()
            raise
    return conn


def _writer_pragmas(synchronous: str | None, checkpoint_pages: int) -> tuple[str, ...]:
    """What Nix sets on its own connection. SQLite's default, ``FULL``, syncs each commit with the write lock held."""
    pragmas = (f"PRAGMA wal_autocheckpoint = {checkpoint_pages}",)
    return pragmas if synchronous is None else (*pragmas, f"PRAGMA synchronous = {synchronous}")


def _size_or_none(path: Path) -> int | None:
    try:
        return path.stat().st_size
    except OSError:
        return None
