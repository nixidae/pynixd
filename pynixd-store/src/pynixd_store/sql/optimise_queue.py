"""The statements over ``PynixdOptimiseQueue``: the valid paths the deferred optimise pass has still to link."""

from __future__ import annotations

from dataclasses import dataclass

from ..db_migrations import OPTIMISE_QUEUE_TABLE as T


@dataclass(frozen=True, slots=True)
class OptimiseQueueSql:
    enqueue: str
    """``path``, ``at``, one row each (:meth:`executemany`): a path already queued keeps its row."""
    pending: str
    """``limit``: the queued paths, oldest first."""
    done: str
    """``path``, one row each (:meth:`executemany`)."""


SQLITE = OptimiseQueueSql(
    enqueue=f"INSERT INTO {T} (path, queuedAt) VALUES (:path, :at) ON CONFLICT (path) DO NOTHING",
    pending=f"SELECT path FROM {T} ORDER BY queuedAt, path LIMIT :limit",
    done=f"DELETE FROM {T} WHERE path = :path",
)

POSTGRES = OptimiseQueueSql(
    enqueue=f"INSERT INTO {T} (path, queuedAt) VALUES (%(path)s, %(at)s) ON CONFLICT (path) DO NOTHING",
    pending=f"SELECT path FROM {T} ORDER BY queuedAt, path LIMIT %(limit)s",
    done=f"DELETE FROM {T} WHERE path = %(path)s",
)
