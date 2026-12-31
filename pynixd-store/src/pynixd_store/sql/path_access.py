"""The statements over ``PynixdPathAccess``: when traffic last named a path, and the closures that date it."""

from __future__ import annotations

from dataclasses import dataclass

from ..db_migrations import PATH_ACCESS_TABLE

SQLITE_SEEN = "max(COALESCE(a.lastReferencedAt, v.registrationTime), COALESCE(v.registrationTime, a.lastReferencedAt))"
"""When ``ValidPaths v`` was last used, by ``PynixdPathAccess a``: never before it was registered.

The access row outlives the path. A path that comes back after a collection has the date from before it, and by that date
the next pass deletes it first: 13,673 paths on dynhetz had one."""

POSTGRES_SEEN = "GREATEST(a.lastReferencedAt, v.registrationTime)"
""":data:`SQLITE_SEEN` on PostgreSQL, whose ``GREATEST`` skips a ``NULL``."""


@dataclass(frozen=True, slots=True)
class PathAccessSql:
    outdated: str
    """The valid paths among these with no access time in the last given seconds: those :attr:`touch` has to write. Each
    with the place of its row in the table, or ``NULL`` where it has none.

    It also reads the pages that :attr:`touch` changes, before that takes the write lock: a read under the lock keeps
    every other writer out. 1000 paths that were not in memory held it for 5.8 s on dynhetz's disk, and 1.5 s after
    this. A time in the future, from a clock that was wrong, is outdated too."""
    touch: str
    """The touched paths, and only them: a round of ``PathUse`` expands each used path
    over its closure first, so this writes the union. Unmarked paths
    resolve their age from ``registrationTime``, so nothing needs the
    closure's testimony twice."""
    runtime_closure: str
    """The runtime closure of a seed set: the seeds and everything reachable
    through references, never crossing a derivation boundary. A ``.drv``
    file's references are its build inputs, so walking through one would
    refresh a build closure from a mere observation -- the pushed
    derivations stay heads. Store derivation paths always end in ``.drv``,
    so the suffix is the boundary. The parameter is a JSON array of store
    paths. Issue #65."""
    build_closure: str
    """The build closure of a seed set: the seeds and everything reachable
    through references, derivations included. The scheduler seeds this
    with the derivation it decided to build plus the inputs the request
    names, so the walk covers the whole build closure whether or not the
    store has registered every layer. Same array parameter. Issue #65."""
    referrer_closure: str
    """The referrers of each seed, transitively, seeds included: the mirror of
    :attr:`runtime_closure` walking ``Refs`` the other way. A delete set travels
    with its referrers (``gc.cc:653``), so the planner closes its set under
    this."""
    weights: str
    unreferenced_since: str
    prune_candidates: str | None
    """The next rows, in path order, of paths the store does not hold. It reads each row's own page too, not only the
    index, so :attr:`prune` finds both in the page cache and holds the write lock for less time. ``None`` where a
    foreign key drops the row with its path."""
    prune: str | None
    """Delete the rows of these paths. It checks each again: a path can become valid after :attr:`prune_candidates`."""


_SQLITE_REFERRERS_OF_SEEDS = """
    WITH RECURSIVE closure(id) AS (
        SELECT id FROM ValidPaths WHERE path IN (SELECT value FROM json_each(?))
        UNION
        SELECT r.referrer
        FROM closure c JOIN Refs r ON c.id = r.reference
    )
    SELECT id FROM closure
"""

SQLITE = PathAccessSql(
    outdated=f"""
SELECT v.path, a.rowid FROM ValidPaths v
LEFT JOIN {PATH_ACCESS_TABLE} a ON a.path = v.path
WHERE v.path IN (SELECT value FROM json_each(?))
AND COALESCE(a.lastReferencedAt NOT BETWEEN unixepoch() - ? AND unixepoch(), 1)
""",
    touch=f"""
INSERT INTO {PATH_ACCESS_TABLE} (path, lastReferencedAt)
SELECT path, unixepoch() FROM ValidPaths WHERE path IN (SELECT value FROM json_each(?))
ON CONFLICT (path) DO UPDATE SET lastReferencedAt = excluded.lastReferencedAt
""",
    runtime_closure="""
    WITH RECURSIVE closure(id) AS (
        SELECT id FROM ValidPaths WHERE path IN (SELECT value FROM json_each(?))
        UNION
        SELECT r.reference FROM closure c
        JOIN Refs r ON c.id = r.referrer
        JOIN ValidPaths cvp ON cvp.id = c.id
        WHERE cvp.path NOT LIKE '%.drv'
    )
    SELECT path FROM ValidPaths WHERE id IN (SELECT id FROM closure)
""",
    build_closure="""
    WITH RECURSIVE closure(id) AS (
        SELECT id FROM ValidPaths WHERE path IN (SELECT value FROM json_each(?))
        UNION
        SELECT r.reference FROM closure c JOIN Refs r ON c.id = r.referrer
    )
    SELECT path FROM ValidPaths WHERE id IN (SELECT id FROM closure)
""",
    referrer_closure=f"""
SELECT path FROM ValidPaths WHERE id IN ({_SQLITE_REFERRERS_OF_SEEDS})
""",
    weights=f"""
SELECT v.path, v.narSize, {SQLITE_SEEN} FROM ValidPaths v
LEFT JOIN {PATH_ACCESS_TABLE} a ON a.path = v.path
WHERE v.path IN (SELECT value FROM json_each(?))
""",
    unreferenced_since=f"""
SELECT v.path FROM ValidPaths v
LEFT JOIN {PATH_ACCESS_TABLE} a ON a.path = v.path
WHERE {SQLITE_SEEN} < ?
""",
    prune_candidates=f"""
SELECT a.path, a.lastReferencedAt FROM {PATH_ACCESS_TABLE} a
WHERE a.path > ? AND NOT EXISTS (SELECT 1 FROM ValidPaths v WHERE v.path = a.path)
ORDER BY a.path LIMIT ?
""",
    prune=f"""
DELETE FROM {PATH_ACCESS_TABLE}
WHERE path IN (SELECT value FROM json_each(?))
AND NOT EXISTS (SELECT 1 FROM ValidPaths v WHERE v.path = {PATH_ACCESS_TABLE}.path)
""",
)


_POSTGRES_REFERRERS_OF_SEEDS = """
    WITH RECURSIVE closure(id) AS (
        SELECT id FROM ValidPaths WHERE path = ANY(%s)
        UNION
        SELECT r.referrer
        FROM closure c JOIN Refs r ON c.id = r.reference
    )
    SELECT id FROM closure
"""

POSTGRES = PathAccessSql(
    outdated=f"""
SELECT v.path, a.pathId FROM ValidPaths v
LEFT JOIN {PATH_ACCESS_TABLE} a ON a.pathId = v.id
WHERE v.path = ANY(%s)
AND COALESCE(
    a.lastReferencedAt NOT BETWEEN extract(epoch FROM now())::bigint - %s::bigint AND extract(epoch FROM now())::bigint,
    true
)
""",
    # `ORDER BY`: the upsert locks its rows in this order, so two instances that touch one chunk do not deadlock.
    touch=f"""
INSERT INTO {PATH_ACCESS_TABLE} (pathId, lastReferencedAt)
SELECT id, extract(epoch FROM now())::bigint FROM ValidPaths
WHERE path = ANY(%s)
ORDER BY id
ON CONFLICT (pathId) DO UPDATE SET lastReferencedAt = excluded.lastReferencedAt
""",
    runtime_closure="""
    WITH RECURSIVE closure(id) AS (
        SELECT id FROM ValidPaths WHERE path = ANY(%s)
        UNION
        SELECT r.reference FROM closure c
        JOIN Refs r ON c.id = r.referrer
        JOIN ValidPaths cvp ON cvp.id = c.id
        WHERE cvp.path NOT LIKE '%%.drv'
    )
    SELECT path FROM ValidPaths WHERE id IN (SELECT id FROM closure)
""",
    build_closure="""
    WITH RECURSIVE closure(id) AS (
        SELECT id FROM ValidPaths WHERE path = ANY(%s)
        UNION
        SELECT r.reference FROM closure c JOIN Refs r ON c.id = r.referrer
    )
    SELECT path FROM ValidPaths WHERE id IN (SELECT id FROM closure)
""",
    referrer_closure=f"""
SELECT path FROM ValidPaths WHERE id IN ({_POSTGRES_REFERRERS_OF_SEEDS})
""",
    weights=f"""
SELECT v.path, v.narSize, {POSTGRES_SEEN} FROM ValidPaths v
LEFT JOIN {PATH_ACCESS_TABLE} a ON a.pathId = v.id
WHERE v.path = ANY(%s)
""",
    unreferenced_since=f"""
SELECT v.path FROM ValidPaths v
LEFT JOIN {PATH_ACCESS_TABLE} a ON a.pathId = v.id
WHERE {POSTGRES_SEEN} < %s
""",
    prune_candidates=None,
    prune=None,
)
