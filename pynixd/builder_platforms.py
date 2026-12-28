"""The platforms of dialling builders, kept in the instance's records across a restart or a takeover.

docs/design/builder-platforms.md. A failed write is logged and costs only the seed of a later start: the builder
itself keeps working. Records of another schema version are neither read nor written.
"""

from __future__ import annotations

import time
from typing import TYPE_CHECKING, Final

import anyio
import structlog

from nix_daemon_protocol.ids import StoreId
from pynixd_store.database import DatabaseError

if TYPE_CHECKING:
    from collections.abc import Mapping, Set

    from pynixd_store.instance_state import InstanceState

    from .scheduler import Scheduler

log = structlog.get_logger(__name__)

SEEN_EVERY: Final = 3600.0
"""Seconds between two marks that a connected builder is still there: well under any useful ``remember_platforms``."""


def _now_ms() -> int:
    return int(time.time() * 1000)


async def remember(
    records: InstanceState | None, store_id: str, matrix: Mapping[str, Set[str]], node: str | None = None
) -> None:
    """Record *matrix*, the systems and features *store_id* registered from *node*."""
    if records is None or not records.writable or not matrix:
        return
    try:
        await records.builder_platforms.record(store_id, matrix, _now_ms(), node)
    except DatabaseError:
        log.warning("builder_platforms_not_recorded", store_id=store_id, exc_info=True)


async def keep_seen(records: InstanceState | None, store_id: str) -> None:
    """Mark *store_id* as seen every :data:`SEEN_EVERY` seconds while it stays connected; the caller cancels it."""
    if records is None or not records.writable:
        return
    while True:
        await anyio.sleep(SEEN_EVERY)
        try:
            await records.builder_platforms.seen(store_id, _now_ms())
        except DatabaseError:
            log.warning("builder_platforms_not_seen", store_id=store_id, exc_info=True)


async def seed(records: InstanceState | None, scheduler: Scheduler, remember_seconds: float) -> None:
    """Forget the rows older than *remember_seconds*, and give the scheduler each builder's platforms of the rest."""
    if records is None or not records.writable or remember_seconds <= 0:
        return
    since = _now_ms() - int(remember_seconds * 1000)
    try:
        await records.builder_platforms.forget(since)
        builders = await records.builder_platforms.recent(since)
    except DatabaseError:
        log.warning("builder_platforms_not_seeded", exc_info=True)
        return
    if builders:
        systems = sorted({system for builder in builders.values() for system in builder.matrix})
        log.info("builder_platforms_seeded", builders=len(builders), systems=systems)
    for store_id, builder in builders.items():
        scheduler.remember_builder(StoreId(store_id), builder.matrix, builder.node)
