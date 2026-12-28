"""The statements over ``PynixdBuilderPlatform``: what each dialling builder registered. docs/design/builder-platforms.md."""

from __future__ import annotations

from dataclasses import dataclass

from ..db_migrations import BUILDER_PLATFORM_TABLE as T


@dataclass(frozen=True, slots=True)
class BuilderPlatformSql:
    record: str
    """``store``, ``system``, ``features``, ``node``, ``seen``: one row per system; a second registration replaces it."""
    seen: str
    """``store``, ``seen``: the builder is still connected."""
    recent: str
    """``since``: ``(store, system, features, node)`` of each row seen at or after ``since`` that names a node,
    the oldest first."""
    forget: str
    """``before``: delete the rows last seen before ``before``."""


SQLITE = BuilderPlatformSql(
    record=f"""
INSERT INTO {T} (storeId, system, features, node, seenMs) VALUES (:store, :system, :features, :node, :seen)
ON CONFLICT (storeId, system) DO UPDATE SET features = excluded.features, node = excluded.node, seenMs = excluded.seenMs
""",
    seen=f"UPDATE {T} SET seenMs = :seen WHERE storeId = :store",
    recent=(
        f"SELECT storeId, system, features, node FROM {T} WHERE seenMs >= :since AND node IS NOT NULL"
        " ORDER BY seenMs, storeId"
    ),
    forget=f"DELETE FROM {T} WHERE seenMs < :before",
)

POSTGRES = BuilderPlatformSql(
    record=f"""
INSERT INTO {T} (storeId, system, features, node, seenMs)
VALUES (%(store)s, %(system)s, %(features)s, %(node)s, %(seen)s)
ON CONFLICT (storeId, system) DO UPDATE SET features = excluded.features, node = excluded.node, seenMs = excluded.seenMs
""",
    seen=f"UPDATE {T} SET seenMs = %(seen)s WHERE storeId = %(store)s",
    recent=(
        f"SELECT storeId, system, features, node FROM {T} WHERE seenMs >= %(since)s AND node IS NOT NULL"
        " ORDER BY seenMs, storeId"
    ),
    forget=f"DELETE FROM {T} WHERE seenMs < %(before)s",
)
