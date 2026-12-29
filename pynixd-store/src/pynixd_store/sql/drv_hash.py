"""The statements over ``PynixdDrvHash``: the proved hashes of derivations. docs/design/derivation-hash-table.md."""

from __future__ import annotations

from dataclasses import dataclass

from ..db_migrations import DRV_HASH_TABLE as T


@dataclass(frozen=True, slots=True)
class DrvHashSql:
    missing: str
    """``version``, ``paths``: the id and the path of each valid one with no row of that version, by id."""
    write: str
    """``id``, ``version``, ``deferred``, ``hash``, ``outputs``, one row each (:meth:`executemany`); none for an id that is gone."""
    find: str
    """``version``, ``paths``: the path, ``deferred``, ``hash`` and ``outputs`` of each valid one with a row of that version."""
    prune_candidates: str | None
    """The next rows of paths that are gone, by id; ``None`` where a foreign key drops the row with its path."""
    prune: str | None


_COLUMNS = "drvId, version, deferred, hash, outputs"
_REPLACE = (
    "ON CONFLICT (drvId) DO UPDATE SET version = excluded.version, deferred = excluded.deferred,"
    " hash = excluded.hash, outputs = excluded.outputs"
)
_GONE = f"NOT EXISTS (SELECT 1 FROM ValidPaths v WHERE v.id = {T}.drvId)"

SQLITE = DrvHashSql(
    missing=f"""
SELECT v.id, v.path FROM ValidPaths v
LEFT JOIN {T} h ON h.drvId = v.id AND h.version = :version
WHERE v.path IN (SELECT value FROM json_each(:paths)) AND h.drvId IS NULL
ORDER BY v.id
""",
    write=f"""
INSERT INTO {T} ({_COLUMNS})
SELECT id, :version, :deferred, :hash, :outputs FROM ValidPaths WHERE id = :id
{_REPLACE}
""",
    find=f"""
SELECT v.path, h.deferred, h.hash, h.outputs FROM ValidPaths v
JOIN {T} h ON h.drvId = v.id AND h.version = :version
WHERE v.path IN (SELECT value FROM json_each(:paths))
""",
    prune_candidates=f"SELECT drvId FROM {T} WHERE drvId > ? AND {_GONE} ORDER BY drvId LIMIT ?",
    prune=f"DELETE FROM {T} WHERE drvId IN (SELECT value FROM json_each(?)) AND {_GONE}",
)

POSTGRES = DrvHashSql(
    missing=f"""
SELECT v.id, v.path FROM ValidPaths v
LEFT JOIN {T} h ON h.drvId = v.id AND h.version = %(version)s
WHERE v.path = ANY(%(paths)s) AND h.drvId IS NULL
ORDER BY v.id
""",
    # `FOR KEY SHARE`: a path that is deleted between this read and the check of the foreign key would refuse the
    # whole transaction.
    write=f"""
INSERT INTO {T} ({_COLUMNS})
SELECT id, %(version)s, %(deferred)s, %(hash)s, %(outputs)s FROM ValidPaths WHERE id = %(id)s FOR KEY SHARE
{_REPLACE}
""",
    find=f"""
SELECT v.path, h.deferred, h.hash, h.outputs FROM ValidPaths v
JOIN {T} h ON h.drvId = v.id AND h.version = %(version)s
WHERE v.path = ANY(%(paths)s)
""",
    prune_candidates=None,
    prune=None,
)
