"""The statements over ``PynixdLink``: the ``.links`` entry of each inode. nixidae/nixidae#1937."""

from __future__ import annotations

from dataclasses import dataclass

from ..db_migrations import LINK_TABLE as T


@dataclass(frozen=True, slots=True)
class LinksSql:
    record: str
    """``inode``, ``digest``, one row each (:meth:`executemany`): a new inode takes the row of the old one."""
    unrecorded: str
    """``inodes`` (:meth:`Codec.integers`): each that has no row."""
    named: str
    """``inodes`` (:meth:`Codec.integers`): ``(inode, digest)`` of each that has a row."""
    forget: str
    """``inode``, ``digest``, one row each (:meth:`executemany`): only a row that still names that digest goes."""
    count: str
    """The number of rows."""


SQLITE = LinksSql(
    record=f"""
INSERT INTO {T} (inode, digest) VALUES (:inode, :digest)
ON CONFLICT (inode) DO UPDATE SET digest = excluded.digest WHERE digest != excluded.digest
""",
    unrecorded=f"SELECT value FROM json_each(:inodes) WHERE NOT EXISTS (SELECT 1 FROM {T} WHERE inode = value)",
    named=f"SELECT inode, digest FROM {T} WHERE inode IN (SELECT value FROM json_each(:inodes))",
    forget=f"DELETE FROM {T} WHERE inode = :inode AND digest = :digest",
    count=f"SELECT count(*) FROM {T}",
)

POSTGRES = LinksSql(
    record=f"""
INSERT INTO {T} (inode, digest) VALUES (%(inode)s, %(digest)s)
ON CONFLICT (inode) DO UPDATE SET digest = excluded.digest WHERE {T}.digest != excluded.digest
""",
    unrecorded=(
        "SELECT listed.inode FROM unnest(%(inodes)s::bigint[]) AS listed (inode) "
        f"WHERE NOT EXISTS (SELECT 1 FROM {T} WHERE {T}.inode = listed.inode)"
    ),
    named=f"SELECT inode, digest FROM {T} WHERE inode = ANY(%(inodes)s)",
    forget=f"DELETE FROM {T} WHERE inode = %(inode)s AND digest = %(digest)s",
    count=f"SELECT count(*) FROM {T}",
)
