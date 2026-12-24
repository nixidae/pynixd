"""Shared path locks on PostgreSQL: session advisory locks on one connection per process (docs/design/bucket-path-locks.md).

The server ends the session of a process that dies, and frees its locks. A release sends a ``NOTIFY``, which a
connection of its own ``LISTEN``\\ s for, so a waiter tries again at once; a session that dies sends none, so a
waiter also tries again every :data:`RETRY_SECONDS`.
"""

from __future__ import annotations

import contextlib
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, Final

import anyio
import psycopg
import structlog

from .database import DatabaseError, SharedLockLost
from .postgres_errors import translated

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

    from .background import Background

log = structlog.get_logger(__name__)

CHANNEL: Final = "pynixd_path_locks"
RETRY_SECONDS: Final = 5.0
"""How long a waiter waits for a ``NOTIFY`` before it tries again."""
PING_SECONDS: Final = 5.0
"""How often each connection that holds a lock is asked whether it still answers."""
ANSWER_SECONDS: Final = 10.0
"""How long a statement on the lock connection may take before the connection counts as lost."""
CONNECT_SECONDS: Final = 10
"""libpq's ``connect_timeout``: a connect holds the lock connection's turn, and shielded releases wait behind it."""
RECONNECT_SECONDS: Final = 1.0

_TRY: Final = "SELECT pg_try_advisory_lock(hashtextextended(%s, 0))"
_RELEASE: Final = f"SELECT pg_advisory_unlock(hashtextextended(%s, 0)), pg_notify('{CHANNEL}', '')"
_ALIVE: Final = "SELECT true"


class PostgresSharedLocks:
    """A :class:`~pynixd_store.shared_locks.SharedLocks` of one PostgreSQL database.

    Two connections outside the pool, as the lease has: one holds the locks, and :meth:`start`'s listener wakes the
    waiters from the other. A second loop asks each connection that holds a lock whether it answers, apart from the
    listener, which may fail to connect. A lost lock connection cancels every body that holds a lock on it, which
    then raises :exc:`SharedLockLost`: its locks are gone with the session, and another process may hold them now.
    """

    def __init__(self, conninfo: str) -> None:
        self.conninfo = conninfo
        self._conn: psycopg.AsyncConnection | None = None
        self._use = anyio.Lock()
        self._wake = anyio.Event()
        self._holders: dict[anyio.CancelScope, psycopg.AsyncConnection] = {}
        self._keys: dict[str, psycopg.AsyncConnection] = {}
        self._closed = False

    def _woken(self) -> None:
        self._wake.set()
        self._wake = anyio.Event()

    async def _connect(self) -> psycopg.AsyncConnection:
        with translated():
            return await psycopg.AsyncConnection.connect(
                self.conninfo, autocommit=True, connect_timeout=CONNECT_SECONDS
            )

    async def _lose(self, conn: psycopg.AsyncConnection, why: str) -> None:
        """Cancel the bodies that hold a lock on *conn*, and close it. The next statement opens a new one."""
        if self._conn is conn:
            self._conn = None
        lost = [scope for scope, held_on in self._holders.items() if held_on is conn]
        if lost:
            log.warning("shared_locks_connection_lost", reason=why, holders=len(lost))
        for scope in lost:
            scope.cancel()
        with anyio.CancelScope(shield=True), anyio.move_on_after(ANSWER_SECONDS):
            await conn.close()

    async def _run(self, conn: psycopg.AsyncConnection, sql: str, key: str | None) -> bool:
        """*sql* on *conn*, read to its answer even when the caller is cancelled meanwhile. A failure loses *conn*.

        Not cancellable: a cancelled statement left the connection busy, so the next one failed and lost every holder
        of the process; and a try that the server had granted kept its lock, with nobody to release it.
        """
        answered = False
        row = None
        with anyio.CancelScope(shield=True):
            try:
                with anyio.move_on_after(ANSWER_SECONDS), translated():
                    cursor = await conn.execute(sql, () if key is None else (key,))
                    row = await cursor.fetchone()
                    answered = True
            except DatabaseError as ex:
                await self._lose(conn, repr(ex))
                raise
            if not answered:
                await self._lose(conn, f"no answer in {ANSWER_SECONDS} s")
                raise DatabaseError(f"the shared lock connection gave no answer in {ANSWER_SECONDS} s")
        return bool(row and row[0])

    async def _ask(self, sql: str, key: str) -> tuple[bool, psycopg.AsyncConnection]:
        """*sql* on the lock connection, which opens when there is none.

        A connection the server ended while it was idle fails its next statement, so that statement runs once more on
        a new connection: a restart of the server fails no add.
        """
        async with self._use:
            for _ in range(2):
                if self._closed:
                    raise DatabaseError("the shared path locks are closed")
                conn = self._conn
                if conn is not None and conn.closed:
                    await self._lose(conn, "closed")
                    conn = None
                fresh = conn is None
                if conn is None:
                    conn = self._conn = await self._connect()
                try:
                    return await self._run(conn, sql, key), conn
                except DatabaseError:
                    if fresh:
                        raise
        raise DatabaseError("the shared lock connection failed twice")

    async def _ask_on(self, conn: psycopg.AsyncConnection, sql: str, key: str | None) -> bool:
        """*sql* on *conn* alone. ``False`` when *conn* is no longer the lock connection: its locks are gone."""
        async with self._use:
            if conn is not self._conn or conn.closed:
                await self._lose(conn, "replaced")
                return False
            return await self._run(conn, sql, key)

    @asynccontextmanager
    async def hold(self, key: str) -> AsyncIterator[None]:
        while True:
            # Taken before the try: a release between the try and the wait sets this event.
            wake = self._wake
            taken, conn = await self._ask(_TRY, key)
            # No await from here to the `try` below: a cancelled caller still releases what the server granted.
            if taken:
                break
            with anyio.move_on_after(RETRY_SECONDS):
                await wake.wait()
        scope = anyio.CancelScope()
        self._holders[scope] = conn
        self._keys[key] = conn
        try:
            with scope:
                yield
        finally:
            del self._holders[scope]
            del self._keys[key]
            with anyio.CancelScope(shield=True), contextlib.suppress(DatabaseError):
                await self._ask_on(conn, _RELEASE, key)
        # Also when the body ended in a shielded part after the cancel: it ran without the lock.
        if scope.cancel_called:
            raise SharedLockLost(f"the connection that held the shared lock of {key} broke")

    async def holds(self, key: str) -> bool:
        conn = self._keys.get(key)
        if conn is None:
            return False
        try:
            return await self._ask_on(conn, _ALIVE, None)
        except DatabaseError:
            return False

    def start(self, background: Background) -> None:
        background.spawn(self._listen)
        background.spawn(self._watch)

    async def _listen(self) -> None:
        """Wake the waiters at each ``NOTIFY``."""
        while not self._closed:
            try:
                listener = await self._connect()
            except DatabaseError:
                log.warning("shared_locks_listen_connect_failed", exc_info=True)
                await anyio.sleep(RECONNECT_SECONDS)
                continue
            try:
                with translated():
                    await listener.execute(f"LISTEN {CHANNEL}")
                # A release before the LISTEN sent a NOTIFY nobody heard.
                self._woken()
                with translated():
                    async with contextlib.aclosing(listener.notifies()) as notifies:
                        async for _ in notifies:
                            self._woken()
            except DatabaseError:
                log.warning("shared_locks_listen_lost", exc_info=True)
            finally:
                with anyio.CancelScope(shield=True), anyio.move_on_after(ANSWER_SECONDS):
                    await listener.close()
            await anyio.sleep(RECONNECT_SECONDS)

    async def _watch(self) -> None:
        """Ask each connection that holds a lock whether it answers."""
        while not self._closed:
            await anyio.sleep(PING_SECONDS)
            for conn in set(self._holders.values()):
                with contextlib.suppress(DatabaseError):
                    await self._ask_on(conn, _ALIVE, None)

    async def close(self) -> None:
        self._closed = True
        async with self._use:
            conn, self._conn = self._conn, None
        if conn is not None:
            with anyio.CancelScope(shield=True), anyio.move_on_after(ANSWER_SECONDS):
                await conn.close()
