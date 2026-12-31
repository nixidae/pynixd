"""The catalog of a store that many machines write at once: a PostgreSQL database beside a bucket. ``docs/design/shared-pool-store.md``.

No lock is held between two calls. A session can break while a request of it is still under way, so a lock would promise too much. Each
step that must not be done twice is one transaction that finds the row of the add by the name of its object.
"""

from __future__ import annotations

from contextlib import asynccontextmanager
from dataclasses import dataclass, replace
from enum import Enum
from typing import TYPE_CHECKING, Self

import anyio
import psycopg
import structlog
from psycopg.conninfo import make_conninfo
from psycopg.pq import TransactionStatus

from . import postgres_schema, register, sql
from .bucket_id_tables import CatalogId
from .database import DatabaseError
from .postgres_db import PostgresSession
from .postgres_errors import translated
from .sql import shared_pool as statements
from .sql.shared_pool import DELETING

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Awaitable, Callable, Iterable, Sequence

    from .bucket_content import StoredFile
    from .database import Params, Row, Session
    from .register import Registration

log = structlog.get_logger(__name__)


class CatalogGone(DatabaseError):
    """The catalog did not answer, or its connection ended. What the call asked for is not done."""


class CommitUnknown(DatabaseError):
    """A COMMIT got no answer: what the call asked for may be done, now or later."""


@dataclass(frozen=True, slots=True)
class Limits:
    """How long each request to the catalog may take, in seconds. The server has its own, shorter ones: it knows what it was at."""

    connect: float = 60.0
    """The server may have to wake up."""
    answer: float = 15.0
    statement: float = 10.0
    lock: float = 5.0
    idle_in_transaction: float = 15.0

    def options(self) -> str:
        names = {
            "statement_timeout": self.statement,
            "lock_timeout": self.lock,
            "idle_in_transaction_session_timeout": self.idle_in_transaction,
        }
        return " ".join(f"-c {name}={int(seconds * 1000)}" for name, seconds in names.items())


def conninfo_of(**parts: str | int) -> str:
    """The connection string of libpq with *parts*, each escaped."""
    return make_conninfo("", **parts)


class Claimed(Enum):
    """What an add finds in place of a row of its own."""

    VALID = "valid"
    """The path is there."""
    BUSY = "busy"
    """Another machine adds the path."""


@dataclass(frozen=True, slots=True)
class Leftover:
    """The row of an add or a delete that stopped part way."""

    path: str
    url: str

    @property
    def name(self) -> str:
        """The object, also of a marked row."""
        return self.url.removeprefix(DELETING)


@dataclass(frozen=True, slots=True)
class CatalogRow:
    path: str
    name: str
    """The object, also of a marked row."""
    registered: int | None
    """When the path became valid; ``None`` when it is not."""


class _LimitedSession(PostgresSession):
    """A :class:`PostgresSession` whose every answer has a limit, and that tells an unknown COMMIT from a refusal."""

    def __init__(self, conn: psycopg.AsyncConnection, seconds: float) -> None:
        super().__init__(conn, sql.POSTGRES)
        self._seconds = seconds

    async def _in_time[T](self, call: Awaitable[T]) -> T:
        try:
            with anyio.fail_after(self._seconds):
                return await call
        except TimeoutError as error:
            raise CatalogGone(f"the catalog gave no answer in {self._seconds:g} s") from error

    async def fetchone(self, sql: str, params: Params = ()) -> Row | None:
        return await self._in_time(super().fetchone(sql, params))

    async def fetchall(self, sql: str, params: Params = ()) -> list[Row]:
        return await self._in_time(super().fetchall(sql, params))

    async def execute(self, sql: str, params: Params = ()) -> int:
        return await self._in_time(super().execute(sql, params))

    async def executemany(self, sql: str, rows: Iterable[Params]) -> None:
        # psycopg sends these in a pipeline, and one that is cancelled leaves the end of it to the garbage collector.
        with anyio.CancelScope(shield=True):
            await self._in_time(super().executemany(sql, rows))

    @asynccontextmanager
    async def transaction(self, name: str | None = None) -> AsyncIterator[None]:  # noqa: ARG002  no lock to name
        await self.execute("BEGIN")
        try:
            yield
        except BaseException:
            with anyio.CancelScope(shield=True):
                try:
                    await self.execute("ROLLBACK")
                except DatabaseError:
                    log.debug("db_rollback_failed", exc_info=True)
            raise
        # A cancelled COMMIT can still land, after its caller went on.
        with anyio.CancelScope(shield=True):
            try:
                with translated():
                    ended = (await self._in_time(self._conn.execute("COMMIT"))).statusmessage
            except DatabaseError as error:
                raise CommitUnknown(str(error)) from error
        if ended != "COMMIT":
            raise DatabaseError(f"the transaction ended with {ended}")


class SharedCatalog:
    """The rows of the shared store, on one connection that opens again when it broke.

    *conninfo* is asked for each connection, as a login can last a few minutes only. An add is young for *claim_seconds*.
    """

    def __init__(
        self, conninfo: Callable[[], Awaitable[str]], *, limits: Limits | None = None, claim_seconds: int = 900
    ) -> None:
        self._conninfo = conninfo
        self.limits = limits or Limits()
        self.claim_seconds = claim_seconds
        self._conn: psycopg.AsyncConnection | None = None
        # One statement at a time: a machine has four uploads, and each asks a few short questions.
        self._turn = anyio.Lock()

    async def __aenter__(self) -> Self:
        """Connect, and create the tables or bring them up to date."""
        try:
            async with self._session() as session:
                state = await postgres_schema.migrate(session)
            if not state.usable:
                raise DatabaseError(state.reason or "the tables are not usable")
        except BaseException:
            await self.close()
            raise
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.close()

    async def close(self) -> None:
        conn, self._conn = self._conn, None
        if conn is not None:
            with anyio.CancelScope(shield=True):
                await conn.close()

    async def _connect(self) -> psycopg.AsyncConnection:
        try:
            with anyio.fail_after(self.limits.connect), translated():
                return await psycopg.AsyncConnection.connect(
                    await self._conninfo(),
                    autocommit=True,
                    options=self.limits.options(),
                    keepalives=1,
                    keepalives_idle=10,
                    keepalives_interval=5,
                    keepalives_count=3,
                    # Keepalives stop while an answer is not confirmed.
                    tcp_user_timeout=int((self.limits.answer + 10) * 1000),
                )
        except (TimeoutError, DatabaseError) as error:
            raise CatalogGone(f"no connection to the catalog: {error or 'no answer'}") from error

    @asynccontextmanager
    async def _session(self) -> AsyncIterator[Session]:
        async with self._turn:
            conn = self._conn
            if conn is None:
                conn = self._conn = await self._connect()
            try:
                yield _LimitedSession(conn, self.limits.answer)
            except (CatalogGone, CommitUnknown):
                raise
            except DatabaseError as error:
                if conn.closed:
                    raise CatalogGone(str(error)) from error
                raise
            finally:
                if conn.closed or conn.info.transaction_status is not TransactionStatus.IDLE:
                    await self.close()

    @asynccontextmanager
    async def _transaction(self) -> AsyncIterator[Session]:
        async with self._session() as session, session.transaction():
            yield session

    async def now(self) -> int:
        """The time of the catalog, which every age here is measured by."""
        async with self._session() as session:
            row = await session.fetchone(statements.NOW_IS)
        if row is None:
            raise DatabaseError("the catalog has no time")
        return int(row[0])

    async def touch(self, paths: Iterable[str]) -> None:
        """Set the last use of the valid ones of *paths*, and of what the same derivations made, in one statement."""
        async with self._transaction() as session:
            await session.execute(statements.TOUCH, {"paths": list(paths)})

    async def stored(self, paths: Iterable[str]) -> set[str]:
        """Those of *paths* that are valid and have a row."""
        async with self._session() as session:
            return {str(row[0]) for row in await session.fetchall(statements.STORED, (list(paths),))}

    async def claim(self, path: str, rest: str, compression: str) -> str | Claimed | Leftover:
        """The name of the object for a new add of *path*, with a row that says so; or what stands in its way."""
        async with self._transaction() as session:
            for _ in range(2):
                row = await session.fetchone(statements.CLAIM, {"path": path, "rest": rest, "compression": compression})
                if row is not None:
                    return str(row[0])
                row = await session.fetchone(statements.LOOK, {"path": path, "old": self.claim_seconds})
                if row is not None:
                    url, valid, old = str(row[0]), bool(row[1]), bool(row[2])
                    if valid:
                        return Claimed.VALID
                    return Leftover(path, url) if old or url.startswith(DELETING) else Claimed.BUSY
        # The row went between two statements, twice.
        return Claimed.BUSY

    async def holds(self, path: str, name: str) -> bool:
        """Whether the row of *path* still has *name*."""
        async with self._session() as session:
            return await session.fetchone(statements.HOLDS, (path, name)) is not None

    async def register(self, name: str, file: StoredFile, registration: Registration) -> bool:
        """Make the path of *registration* valid, if its row still has *name*. ``False`` when it has not.

        :exc:`DatabaseError` when a reference is not valid. :exc:`CommitUnknown` says that the path may be valid.
        """
        path = registration.path
        async with self._transaction() as session:
            row = await session.fetchone(statements.FINISH, (file.file_hash, file.file_size, path, name))
            if row is None:
                return False
            # The age of the path starts here, not with the time it had on the machine.
            await register.register_valid_paths(session, [replace(registration, registration_time=int(row[0]))])
        return True

    async def take(self, path: str, name: str | None = None, *, unused_since: int | None = None) -> str | None:
        """Take *path* out of the store and mark its row; the name of its object, for the clean-up, or ``None``: it stays.

        With *name* it takes what an add left: only a path that is not valid, whose row still has this name. Without, a valid one that no
        other path refers to, and that nobody used since *unused_since*.
        """
        async with self._transaction() as session:
            # Always in this order: a registration takes the row first too.
            row = await session.fetchone(statements.LOCK_ROW, (path,))
            if row is None or (name is not None and str(row[0]) != name):
                return None
            url = str(row[0])
            valid = await session.fetchone(statements.LOCK_PATH, (path,))
            if name is not None:
                if valid is not None:
                    return None
            elif valid is None:
                return None
            else:
                used = await session.fetchone(statements.LOCK_USE, (valid[0],))
                last = max(int(valid[1]), 0 if used is None else int(used[0]))
                if unused_since is not None and last >= unused_since:
                    return None
                # A statement of its own: it sees what was committed while the locks were waited for.
                if {str(found[0]) for found in await session.fetchall(session.sql.nix.referrers, (path,))} - {path}:
                    return None
                await register.invalidate_path(session, path)
            await session.execute(statements.MARK, (path, url))
        return url

    async def forget(self, path: str, name: str) -> None:
        """The row of *path* with *name*, marked or not, unless the path is valid."""
        async with self._transaction() as session:
            await session.execute(statements.FORGET, {"path": path, "url": name})

    async def leftovers(self) -> list[Leftover]:
        async with self._session() as session:
            rows = await session.fetchall(statements.UNFINISHED, {"old": self.claim_seconds})
        return [Leftover(str(path), str(url)) for path, url in rows]

    async def rows(self) -> list[CatalogRow]:
        async with self._session() as session:
            rows = await session.fetchall(statements.ROWS)
        return [
            CatalogRow(str(path), str(url).removeprefix(DELETING), None if registered is None else int(registered))
            for path, url, registered in rows
        ]

    async def has_row_below(self, prefix: str) -> bool:
        """Whether a path that starts with *prefix* has a row."""
        async with self._session() as session:
            return await session.fetchone(statements.ROW_OF_PREFIX, (prefix,)) is not None

    async def with_referrers(self, paths: Sequence[str]) -> list[str]:
        """*paths* and all that refers to them, each before what it refers to."""
        async with self._session() as session:
            found = [
                str(row[0]) for row in await session.fetchall(session.sql.path_access.referrer_closure, (list(paths),))
            ]
            return [str(row[0]) for row in await session.fetchall(statements.NEWEST_FIRST, (found,))]

    async def size(self) -> int:
        """The bytes that the valid paths take in the bucket."""
        async with self._session() as session:
            row = await session.fetchone(statements.SIZE)
        return 0 if row is None else int(row[0])

    async def least_used(self, before: int) -> list[tuple[str, int]]:
        """Each path that nobody used since *before* with the size of its object, the longest unused first."""
        async with self._session() as session:
            return [(str(path), int(size)) for path, size in await session.fetchall(statements.LEAST_USED, (before,))]

    @asynccontextmanager
    async def collecting(self) -> AsyncIterator[bool]:
        """Whether this machine is the only one that collects. It only saves work: the server drops the lock with the connection, and
        each delete is right without it."""
        async with self._session() as session:
            row = await session.fetchone(statements.TRY_COLLECTION)
        if row is None or not row[0]:
            yield False
            return
        try:
            yield True
        finally:
            conn = self._conn
            with anyio.CancelScope(shield=True):
                # A new connection has no lock to give up.
                if conn is not None:
                    try:
                        async with self._session() as session:
                            await session.fetchone(statements.END_COLLECTION)
                    except DatabaseError as error:
                        log.debug("pool_store_collection_lock_left", error=str(error))

    async def bucket_id(self) -> CatalogId | None:
        async with self._session() as session:
            return await _bucket_id(session)

    async def propose_bucket_id(self, bucket_id: str) -> CatalogId:
        """The id that the catalog holds after this: *bucket_id*, unless another machine was first."""
        async with self._transaction() as session:
            await session.execute(session.sql.bucket_id.intend, {"bucket_id": bucket_id})
            found = await _bucket_id(session)
        if found is None:
            raise DatabaseError("the catalog has no id after its insert")
        return found

    async def bucket_id_written(self, bucket_id: str) -> None:
        async with self._transaction() as session:
            row = await session.fetchone(statements.NOW_IS)
            at = 0 if row is None else int(row[0])
            await session.execute(session.sql.bucket_id.written, {"bucket_id": bucket_id, "at": at})


async def _bucket_id(session: Session) -> CatalogId | None:
    row = await session.fetchone(session.sql.bucket_id.find)
    return None if row is None else CatalogId(bucket_id=str(row[0]), written=row[1] is not None)
