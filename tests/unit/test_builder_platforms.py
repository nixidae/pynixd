"""The platforms of dialling builders outlive a restart or a takeover: docs/design/builder-platforms.md."""

from __future__ import annotations

import time
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, cast

from pynixd import builder_platforms

if TYPE_CHECKING:
    from pynixd_store.local_store_db import LocalStoreDB

DAY_MS = 86400 * 1000


async def test_a_second_registration_replaces_its_systems_rows(store_db: LocalStoreDB) -> None:
    tables = store_db.builder_platforms
    await tables.record("builder", {"x86_64-linux": {"kvm", "remote"}, "i686-linux": set()}, 100)
    await tables.record("builder", {"x86_64-linux": {"remote"}}, 200)
    assert await tables.recent(0) == {"x86_64-linux": {"remote"}, "i686-linux": set()}


async def test_two_builders_of_one_system_add_up(store_db: LocalStoreDB) -> None:
    tables = store_db.builder_platforms
    await tables.record("a", {"x86_64-linux": {"kvm"}}, 100)
    await tables.record("b", {"x86_64-linux": {"big-parallel"}}, 100)
    assert await tables.recent(0) == {"x86_64-linux": {"kvm", "big-parallel"}}


async def test_seen_keeps_a_builder_past_the_cut(store_db: LocalStoreDB) -> None:
    tables = store_db.builder_platforms
    await tables.record("kept", {"x86_64-linux": {"remote"}}, 100)
    await tables.record("gone", {"aarch64-linux": set()}, 100)
    await tables.seen("kept", 500)
    await tables.forget(300)
    assert await tables.recent(0) == {"x86_64-linux": {"remote"}}


class _Scheduler:
    def __init__(self) -> None:
        self.matrix: dict[str, set[str]] = {}

    def add_dynamic_features(self, matrix: dict[str, set[str]]) -> None:
        for system, features in matrix.items():
            self.matrix.setdefault(system, set()).update(features)


async def test_a_start_seeds_the_recent_platforms_and_forgets_the_old(store_db: LocalStoreDB) -> None:
    now = int(time.time() * 1000)
    await store_db.builder_platforms.record("fresh", {"x86_64-linux": {"remote"}}, now - DAY_MS)
    await store_db.builder_platforms.record("stale", {"aarch64-linux": set()}, now - 8 * DAY_MS)
    scheduler = _Scheduler()

    await builder_platforms.seed(store_db, cast("Any", scheduler), 7 * 86400.0)

    assert scheduler.matrix == {"x86_64-linux": {"remote"}}
    assert await store_db.builder_platforms.recent(0) == {"x86_64-linux": {"remote"}}


async def test_remember_zero_seeds_nothing(store_db: LocalStoreDB) -> None:
    """The control: a new holder with nothing seeded fails a build for a builder that has not dialled yet."""
    await store_db.builder_platforms.record("fresh", {"x86_64-linux": {"remote"}}, int(time.time() * 1000))
    scheduler = _Scheduler()

    await builder_platforms.seed(store_db, cast("Any", scheduler), 0)

    assert scheduler.matrix == {}


async def test_no_database_records_and_seeds_nothing() -> None:
    scheduler = SimpleNamespace(add_dynamic_features=lambda _: (_ for _ in ()).throw(AssertionError("seeded")))
    await builder_platforms.remember(None, "builder", {"x86_64-linux": set()})
    await builder_platforms.seed(None, cast("Any", scheduler), 86400.0)
