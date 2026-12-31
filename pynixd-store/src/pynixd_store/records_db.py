"""What pynixd's instance records read of a database: :class:`InstanceState` and its tables.

A store database (:class:`LocalStoreDB`) is one. So is :class:`InstanceDB`, the file a relay keeps them in: a relay's store
database is its daemon's, which pynixd does not write.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Protocol

if TYPE_CHECKING:
    from collections.abc import Callable
    from contextlib import AbstractAsyncContextManager

    from .database import Params, Row, Session, Write
    from .db_migrations import SchemaState
    from .sql import Statements


class RecordsDB(Protocol):
    @property
    def active(self) -> bool: ...

    @property
    def read_only(self) -> bool: ...

    @property
    def schema(self) -> SchemaState: ...

    @property
    def sql(self) -> Statements: ...

    @property
    def reads_at_once(self) -> int: ...

    def connection(self) -> AbstractAsyncContextManager[Session]: ...

    def transaction(self, name: str | None = None) -> AbstractAsyncContextManager[Session]: ...

    async def run_write[T](
        self, name: str, write: Write[T], until: float | None = None, committed: Callable[[T], None] | None = None
    ) -> T: ...

    async def fetchall(self, sql: str, params: Params = ()) -> list[Row]: ...
