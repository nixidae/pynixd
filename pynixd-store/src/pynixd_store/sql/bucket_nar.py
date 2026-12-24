"""The statements over ``PynixdBucketNar``: where the NAR of each path of a bucket store is. nixidae/nixidae#1845."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Final

from ..db_migrations import BUCKET_NAR_TABLE as T

OBJECT_BLOCK: Final = 4096
"""What an object's size rounds up to in :attr:`BucketNarSql.usage`. Ceph RGW checks a quota against sizes rounded this way."""


@dataclass(frozen=True, slots=True)
class BucketNarSql:
    intend: str
    """``path``, ``url``, ``compression``: the row before the NAR goes up, with no file; a second add starts again."""
    stored: str
    """``path``, ``url``, ``compression``, ``file_hash``, ``file_size``: the object and file the bucket holds now."""
    find: str
    """``path``: ``(url, compression, fileHash, fileSize)``."""
    stored_at: str
    """``url``: ``(compression, fileHash, fileSize)`` of a row whose file is in the bucket."""
    sharers: str
    """``url``, ``path``: how many rows of other paths name the object."""
    forget: str
    """``path``: the row goes."""
    unfinished: str
    """``(path, url)`` of each row whose path is not valid, by path."""
    usage: str
    """``(objects, bytes)`` of every stored NAR object, each counted once, and of a narinfo per row."""
    holders: str
    """A path set: ``(path, url, fileSize, rows)`` of each stored row in it; ``rows`` is how many paths name the object."""
    used_logs: str
    """A set of ``.drv`` paths: each one that is valid, or that a valid path has as its deriver."""


SQLITE = BucketNarSql(
    intend=f"""
INSERT INTO {T} (path, url, compression) VALUES (:path, :url, :compression)
ON CONFLICT (path) DO UPDATE SET url = excluded.url, compression = excluded.compression, fileHash = NULL,
fileSize = NULL
""",
    stored=f"""
UPDATE {T} SET url = :url, compression = :compression, fileHash = :file_hash, fileSize = :file_size
WHERE path = :path
""",
    find=f"SELECT url, compression, fileHash, fileSize FROM {T} WHERE path = :path",
    stored_at=f"SELECT compression, fileHash, fileSize FROM {T} WHERE url = :url AND fileHash IS NOT NULL LIMIT 1",
    sharers=f"SELECT count(*) FROM {T} WHERE url = :url AND path != :path",
    forget=f"DELETE FROM {T} WHERE path = :path",
    unfinished=f"""
SELECT b.path, b.url FROM {T} b WHERE NOT EXISTS (SELECT 1 FROM ValidPaths v WHERE v.path = b.path) ORDER BY b.path
""",
    usage=f"""
SELECT count(*) + coalesce(sum(n.paths), 0),
       coalesce(sum((n.size + {OBJECT_BLOCK - 1}) / {OBJECT_BLOCK}), 0) * {OBJECT_BLOCK}
       + coalesce(sum(n.paths), 0) * {OBJECT_BLOCK}
FROM (SELECT max(fileSize) AS size, count(*) AS paths FROM {T} WHERE fileSize IS NOT NULL GROUP BY url) n
""",
    holders=f"""
SELECT b.path, b.url, b.fileSize, (SELECT count(*) FROM {T} o WHERE o.url = b.url) FROM {T} b
WHERE b.fileSize IS NOT NULL AND b.path IN (SELECT value FROM json_each(:paths))
""",
    # One scan for the set: `deriver` has no index.
    used_logs="""
SELECT path FROM ValidPaths WHERE path IN (SELECT value FROM json_each(:drvs))
UNION SELECT deriver FROM ValidPaths WHERE deriver IN (SELECT value FROM json_each(:drvs))
""",
)

POSTGRES = BucketNarSql(
    intend=f"""
INSERT INTO {T} (path, url, compression) VALUES (%(path)s, %(url)s, %(compression)s)
ON CONFLICT (path) DO UPDATE SET url = excluded.url, compression = excluded.compression, fileHash = NULL,
fileSize = NULL
""",
    stored=f"""
UPDATE {T} SET url = %(url)s, compression = %(compression)s, fileHash = %(file_hash)s, fileSize = %(file_size)s
WHERE path = %(path)s
""",
    find=f"SELECT url, compression, fileHash, fileSize FROM {T} WHERE path = %(path)s",
    stored_at=f"SELECT compression, fileHash, fileSize FROM {T} WHERE url = %(url)s AND fileHash IS NOT NULL LIMIT 1",
    sharers=f"SELECT count(*) FROM {T} WHERE url = %(url)s AND path != %(path)s",
    forget=f"DELETE FROM {T} WHERE path = %(path)s",
    unfinished=f"""
SELECT b.path, b.url FROM {T} b WHERE NOT EXISTS (SELECT 1 FROM ValidPaths v WHERE v.path = b.path) ORDER BY b.path
""",
    usage=f"""
SELECT count(*) + coalesce(sum(n.paths), 0),
       coalesce(sum((n.size + {OBJECT_BLOCK - 1}) / {OBJECT_BLOCK}), 0) * {OBJECT_BLOCK}
       + coalesce(sum(n.paths), 0) * {OBJECT_BLOCK}
FROM (SELECT max(fileSize) AS size, count(*) AS paths FROM {T} WHERE fileSize IS NOT NULL GROUP BY url) n
""",
    holders=f"""
SELECT b.path, b.url, b.fileSize, (SELECT count(*) FROM {T} o WHERE o.url = b.url) FROM {T} b
WHERE b.fileSize IS NOT NULL AND b.path IN (SELECT unnest(%(paths)s::text[]))
""",
    used_logs="""
SELECT path FROM ValidPaths WHERE path IN (SELECT unnest(%(drvs)s::text[]))
UNION SELECT deriver FROM ValidPaths WHERE deriver IN (SELECT unnest(%(drvs)s::text[]))
""",
)
