"""The statements over ``PynixdBucketId``: the id of the bucket a catalog wrote. nixidae/nixidae#1923."""

from __future__ import annotations

from dataclasses import dataclass

from ..db_migrations import BUCKET_ID_TABLE as T


@dataclass(frozen=True, slots=True)
class BucketIdSql:
    find: str
    """``(bucketId, writtenAt)`` of the one row."""
    intend: str
    """``bucket_id``: the row, unless one is there: the first process to propose an id decides it."""
    written: str
    """``bucket_id``, ``at``: the object holds the row's id now."""


SQLITE = BucketIdSql(
    find=f"SELECT bucketId, writtenAt FROM {T} WHERE id = 1",
    intend=f"INSERT INTO {T} (id, bucketId) VALUES (1, :bucket_id) ON CONFLICT (id) DO NOTHING",
    written=f"UPDATE {T} SET writtenAt = :at WHERE id = 1 AND bucketId = :bucket_id AND writtenAt IS NULL",
)

POSTGRES = BucketIdSql(
    find=f"SELECT bucketId, writtenAt FROM {T} WHERE id = 1",
    intend=f"INSERT INTO {T} (id, bucketId) VALUES (1, %(bucket_id)s) ON CONFLICT (id) DO NOTHING",
    written=f"UPDATE {T} SET writtenAt = %(at)s WHERE id = 1 AND bucketId = %(bucket_id)s AND writtenAt IS NULL",
)
