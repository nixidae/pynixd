"""psycopg's errors as the store database's own, for every module that speaks to PostgreSQL."""

from __future__ import annotations

from contextlib import contextmanager
from typing import TYPE_CHECKING

import psycopg

from . import postgres_schema
from .database import DatabaseError, LeaseLost

if TYPE_CHECKING:
    from collections.abc import Iterator


@contextmanager
def translated() -> Iterator[None]:
    """psycopg's errors as :exc:`DatabaseError`; the pool's own (:exc:`PoolTimeout`, :exc:`PoolClosed`) are psycopg's too.

    The fence trigger's refusal is :exc:`LeaseLost`.
    """
    try:
        yield
    except psycopg.Error as exc:
        if exc.sqlstate == postgres_schema.LEASE_LOST_SQLSTATE:
            raise LeaseLost(str(exc)) from exc
        raise DatabaseError(str(exc)) from exc
