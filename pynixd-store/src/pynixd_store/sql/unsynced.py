"""The statements over ``PynixdUnsynced``: the valid paths whose files may not be on the disk yet."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Final

from ..db_migrations import UNSYNCED_TABLE as T

BARRIER: Final = 0
"""The ``seq`` and the ``id`` of the row that stops each step. Those of a path start at 1."""


@dataclass(frozen=True, slots=True)
class UnsyncedSql:
    add: str
    """``path``, one row each (:meth:`executemany`): a new row for each time a valid path's files were written."""
    newest: str
    """The largest ``seq``, ``NULL`` for an empty table."""
    paths: str
    """Each valid path with a row, the newest first. A row of a path that is gone, or the barrier, names nothing."""
    paths_since: str
    """``since``: as ``paths``, and each path with that ``registrationTime`` or a later one. It reads all of them."""
    count: str
    blocked: str
    """One row while the barrier is there."""
    synced: str
    """``seq``, ``limit``: delete the oldest rows up to ``seq``; none while the barrier is there."""
    block: str
    """Add the barrier, unless one is there."""
    unblock: str


_NEWEST = f"SELECT max(seq) FROM {T} WHERE seq <> {BARRIER}"
_PATHS = f"SELECT v.path FROM {T} t JOIN ValidPaths v ON v.id = t.id GROUP BY v.id, v.path ORDER BY v.id DESC"
_PATHS_SINCE = (
    f"SELECT path FROM ValidPaths WHERE id IN (SELECT id FROM {T}) OR registrationTime >= {{since}} ORDER BY id DESC"
)
_COUNT = f"SELECT count(*) FROM {T} WHERE seq <> {BARRIER}"
_BLOCKED = f"SELECT 1 FROM {T} WHERE seq = {BARRIER}"
_BLOCK = f"INSERT INTO {T} (seq, id) VALUES ({BARRIER}, {BARRIER}) ON CONFLICT (seq) DO NOTHING"
_UNBLOCK = f"DELETE FROM {T} WHERE seq = {BARRIER}"

SQLITE = UnsyncedSql(
    add=f"INSERT INTO {T} (id) SELECT id FROM ValidPaths WHERE path = :path",
    newest=_NEWEST,
    paths=_PATHS,
    paths_since=_PATHS_SINCE.format(since=":since"),
    count=_COUNT,
    blocked=_BLOCKED,
    synced=(
        f"DELETE FROM {T} WHERE seq IN (SELECT seq FROM {T} WHERE seq <= :seq ORDER BY seq LIMIT :limit)"
        f" AND NOT EXISTS ({_BLOCKED})"
    ),
    block=_BLOCK,
    unblock=_UNBLOCK,
)

POSTGRES = UnsyncedSql(
    add=f"INSERT INTO {T} (id) SELECT id FROM ValidPaths WHERE path = %(path)s",
    newest=_NEWEST,
    paths=_PATHS,
    paths_since=_PATHS_SINCE.format(since="%(since)s"),
    count=_COUNT,
    blocked=_BLOCKED,
    synced=(
        f"DELETE FROM {T} WHERE seq IN (SELECT seq FROM {T} WHERE seq <= %(seq)s ORDER BY seq LIMIT %(limit)s)"
        f" AND NOT EXISTS ({_BLOCKED})"
    ),
    block=_BLOCK,
    unblock=_UNBLOCK,
)
