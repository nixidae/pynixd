"""A SQLite file of pynixd's own for its instance records, where the local store has no database of pynixd's.

A relay's store database is its Nix daemon's, and pynixd does not write it. The records go here instead,
with the same tables and the same migrations as a store database (:mod:`db_migrations`); the store's tables stay
empty. nixidae/nixidae#1855.
"""

from __future__ import annotations

from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, Any

import anyio
import structlog

from .database import DatabaseError
from .sqlite_db import SqliteBackend, create_wal_database
from .write_lock import caller

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Callable, Coroutine, Sequence
    from contextlib import AbstractAsyncContextManager
    from pathlib import Path

    from .database import Params, Row, Session, Write
    from .db_migrations import SchemaState
    from .sql import Statements

log = structlog.get_logger(__name__)


class InstanceDB:
    """The instance records' own file: a :class:`RecordsDB`."""

    def __init__(self, backend: SqliteBackend, schema: SchemaState) -> None:
        self._backend = backend
        self._schema = schema

    @classmethod
    async def open(cls, path: Path) -> InstanceDB | None:
        """Make *path* and its directory if they are missing, and migrate it; ``None``, with a warning, when it fails."""
        try:
            await anyio.Path(path.parent).mkdir(parents=True, exist_ok=True)
            # WAL, so a hand-over's successor reads while its predecessor still writes.
            await create_wal_database(path)
        except (OSError, DatabaseError) as error:
            log.warning("instance_db_unavailable", path=str(path), error=str(error))
            return None
        backend = SqliteBackend(path, read_only=False)
        schema = await backend.migrate()
        if not schema.usable:
            log.warning("instance_db_tables_unusable", path=str(path), version=schema.version, reason=schema.reason)
        log.info("instance_db_active", path=str(path), pynixd_schema_version=schema.version)
        return cls(backend, schema)

    @property
    def active(self) -> bool:
        return True

    @property
    def read_only(self) -> bool:
        return False

    @property
    def schema(self) -> SchemaState:
        return self._schema

    @property
    def sql(self) -> Statements:
        return self._backend.sql

    @property
    def reads_at_once(self) -> int:
        return self._backend.reads_at_once

    @asynccontextmanager
    async def connection(self) -> AsyncIterator[Session]:
        async with self._backend.connection() as session:
            yield session

    def transaction(self, name: str | None = None) -> AbstractAsyncContextManager[Session]:
        return self._backend.transaction(name or caller())

    async def run_write[T](
        self, name: str, write: Write[T], until: float | None = None, committed: Callable[[T], None] | None = None
    ) -> T:
        """:meth:`Backend.run_write`."""
        return await self._backend.run_write(name, write, until, committed)

    def execute(
        self, sql: str, params: Params = (), *, name: str | None = None, until: float | None = None
    ) -> Coroutine[Any, Any, int]:
        """Run one statement in a transaction of its own; the number of rows it changed.

        *name* is what the logs call the write, by default the caller's function. *until* as in :meth:`Backend.run_write`.
        """
        return self.run_write(name or caller(), lambda session: session.execute(sql, params), until)

    def executemany(
        self, sql: str, rows: Sequence[Params], *, name: str | None = None, until: float | None = None
    ) -> Coroutine[Any, Any, None]:
        """:meth:`execute` with each of *rows*, all in one transaction."""
        return self.run_write(name or caller(), lambda session: session.executemany(sql, rows), until)

    async def fetchall(self, sql: str, params: Params = ()) -> list[Row]:
        async with self.connection() as session:
            return await session.fetchall(sql, params)

    async def close(self) -> None:
        await self._backend.close()
