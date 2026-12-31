"""The statements of a catalog that many machines write at once, over the bucket they share. ``docs/design/shared-pool-store.md``.

For PostgreSQL alone. A row of ``PynixdBucketNar`` is the claim of one add here: it is only inserted, and its ``url`` names an object that no
other add uses: ``nar/<start>-<random>-<NAR hash>.nar.zst``, with the start by the clock of the database.
"""

from __future__ import annotations

from typing import Final

from ..db_migrations import BUCKET_NAR_TABLE as T, PATH_ACCESS_TABLE as A
from .path_access import POSTGRES_SEEN

DELETING: Final = "deleting:"
"""In front of the ``url`` of a row that a delete marked. No step of an add matches such a row."""

NOW: Final = "floor(extract(epoch FROM clock_timestamp()))::bigint"

# `nar/1798720299-ab12-0f3k.nar.zst` and `deleting:nar/1798720299-ab12-0f3k.nar.zst` give 1798720299, `nar/0f3k.nar.zst` gives NULL.
_AGE: Final = f"{NOW} - substring(b.url FROM '^(?:{DELETING})?nar/([0-9]+)-')::bigint"

NOW_IS: Final = f"SELECT {NOW}"

TOUCH: Final = f"""
INSERT INTO {A} (pathId, lastReferencedAt)
SELECT p.id, floor(extract(epoch FROM statement_timestamp()))::bigint FROM (
  SELECT id FROM ValidPaths
  WHERE path = ANY(%(paths)s) OR deriver IN (SELECT deriver FROM ValidPaths WHERE path = ANY(%(paths)s) AND deriver <> '')
  ORDER BY id FOR KEY SHARE
) p
ON CONFLICT (pathId) DO UPDATE SET lastReferencedAt = excluded.lastReferencedAt
"""
"""``paths``: the last use of the valid ones, and of the other outputs of their derivations, as a machine that lacks one of them builds all.
One time for all: ``clock_timestamp`` is another one for each row. The lock waits for a delete and then leaves its path out. Without it, a path that goes
during the statement makes the foreign key refuse all of them, and with a collection of many paths each try again meets the next one."""

CLAIM: Final = f"""
INSERT INTO {T} (path, url, compression)
VALUES (%(path)s, 'nar/' || {NOW} || '-' || %(rest)s, %(compression)s)
ON CONFLICT (path) DO NOTHING RETURNING url
"""
"""``path``, ``rest``, ``compression``: the row of a new add and its ``url``, or no row when there is one already."""

LOOK: Final = f"""
SELECT b.url, v.id IS NOT NULL, coalesce({_AGE}, %(old)s) >= %(old)s
FROM {T} b LEFT JOIN ValidPaths v ON v.path = b.path WHERE b.path = %(path)s
"""
"""``path``, ``old``: ``(url, valid, whether the add began at least old seconds ago)``."""

STORED: Final = f"SELECT v.path FROM ValidPaths v JOIN {T} b ON b.path = v.path WHERE v.path = ANY(%s)"

HOLDS: Final = f"SELECT 1 FROM {T} WHERE path = %s AND url = %s"

FINISH: Final = f"UPDATE {T} SET fileHash = %s, fileSize = %s WHERE path = %s AND url = %s RETURNING {NOW}"
"""``file_hash``, ``file_size``, ``path``, ``url``: the file of the row with this name, and the time. No row: the add lost it."""

LOCK_ROW: Final = f"SELECT url FROM {T} WHERE path = %s FOR UPDATE"
LOCK_PATH: Final = "SELECT id, registrationTime FROM ValidPaths WHERE path = %s FOR UPDATE"
"""A new reference to the path takes ``FOR KEY SHARE`` on this row, so it waits, and then fails when the path went."""
LOCK_USE: Final = f"SELECT lastReferencedAt FROM {A} WHERE pathId = %s FOR UPDATE"
"""A touch of the path waits for this."""

MARK: Final = f"UPDATE {T} SET url = '{DELETING}' || url WHERE path = %s AND url = %s"

FORGET: Final = f"""
DELETE FROM {T} b WHERE b.path = %(path)s AND b.url IN (%(url)s, '{DELETING}' || %(url)s)
AND NOT EXISTS (SELECT 1 FROM ValidPaths v WHERE v.path = b.path)
"""

UNFINISHED: Final = f"""
SELECT b.path, b.url FROM {T} b
WHERE NOT EXISTS (SELECT 1 FROM ValidPaths v WHERE v.path = b.path)
AND (starts_with(b.url, '{DELETING}') OR coalesce({_AGE}, %(old)s) >= %(old)s)
ORDER BY random()
"""
"""``old``: ``(path, url)`` of each row that a delete marked, or whose add began at least *old* seconds ago and did not end. In no order: some
that fail each time would else end each sweep before it comes to the others."""

ROWS: Final = f"SELECT b.path, b.url, v.registrationTime FROM {T} b LEFT JOIN ValidPaths v ON v.path = b.path"
"""``(path, url, registrationTime)`` of each row; ``NULL`` for a path that is not valid."""

ROW_OF_PREFIX: Final = f"SELECT 1 FROM {T} WHERE starts_with(path, %s) LIMIT 1"

SIZE: Final = f"SELECT coalesce(sum(b.fileSize), 0)::bigint FROM {T} b JOIN ValidPaths v ON v.path = b.path"
"""The bytes that the valid paths take in the bucket."""

LEAST_USED: Final = f"""
SELECT v.path, coalesce(b.fileSize, 0) FROM ValidPaths v JOIN {T} b ON b.path = v.path LEFT JOIN {A} a ON a.pathId = v.id
WHERE {POSTGRES_SEEN} < %s ORDER BY {POSTGRES_SEEN}, v.id DESC
"""
"""``(path, file size)`` of what nobody used since a time, the longest unused first. The paths of one touch have one time, and there what
refers to a path comes before it: it was registered after it."""

_COLLECTION_KEY: Final = 0x706F6F6C6763  # "poolgc"
TRY_COLLECTION: Final = f"SELECT pg_try_advisory_lock({_COLLECTION_KEY})"
END_COLLECTION: Final = f"SELECT pg_advisory_unlock({_COLLECTION_KEY})"

NEWEST_FIRST: Final = "SELECT path FROM ValidPaths WHERE path = ANY(%s) ORDER BY id DESC"
"""What refers to a path was registered after it, so it comes before it here."""
