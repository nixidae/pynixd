"""The platforms of dialling builders outlive a restart or a takeover: docs/design/builder-platforms.md."""

from __future__ import annotations

import sqlite3
import time
from contextlib import asynccontextmanager, closing
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, cast

import pytest

from pynixd import builder_platforms
from pynixd_store.db_migrations import SCHEMA_TABLE, TARGET_VERSION
from pynixd_store.instance_db import InstanceDB
from pynixd_store.instance_state import InstanceState

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Mapping, Set
    from pathlib import Path

    from pynixd_store.local_store_db import LocalStoreDB

DAY_MS = 86400 * 1000


@pytest.fixture
def records(store_db: LocalStoreDB) -> InstanceState:
    return InstanceState(store_db)


async def test_a_second_registration_replaces_its_systems_rows(records: InstanceState) -> None:
    tables = records.builder_platforms
    await tables.record("builder", {"x86_64-linux": {"kvm", "remote"}, "i686-linux": set()}, 100)
    await tables.record("builder", {"x86_64-linux": {"remote"}}, 200)
    assert await tables.recent(0) == {"builder": {"x86_64-linux": {"remote"}, "i686-linux": set()}}


async def test_two_builders_of_one_system_stay_apart(records: InstanceState) -> None:
    """Neither builder has both features, so neither may take a build that needs both."""
    tables = records.builder_platforms
    await tables.record("a", {"x86_64-linux": {"kvm"}}, 100)
    await tables.record("b", {"x86_64-linux": {"big-parallel"}}, 100)
    assert await tables.recent(0) == {"a": {"x86_64-linux": {"kvm"}}, "b": {"x86_64-linux": {"big-parallel"}}}


async def test_seen_keeps_a_builder_past_the_cut(records: InstanceState) -> None:
    tables = records.builder_platforms
    await tables.record("kept", {"x86_64-linux": {"remote"}}, 100)
    await tables.record("gone", {"aarch64-linux": set()}, 100)
    await tables.seen("kept", 500)
    await tables.forget(300)
    assert await tables.recent(0) == {"kept": {"x86_64-linux": {"remote"}}}


class _Scheduler:
    def __init__(self) -> None:
        self.builders: dict[str, Mapping[str, Set[str]]] = {}

    def remember_builder(self, store_id: str, matrix: Mapping[str, Set[str]]) -> None:
        self.builders[store_id] = matrix


async def _seeded(
    records: InstanceState | None, remember_seconds: float = 7 * 86400.0
) -> dict[str, Mapping[str, Set[str]]]:
    scheduler = _Scheduler()
    await builder_platforms.seed(records, cast("Any", scheduler), remember_seconds)
    return scheduler.builders


async def _seeds_the_recent_and_forgets_the_old(records: InstanceState) -> None:
    now = int(time.time() * 1000)
    await records.builder_platforms.record("fresh", {"x86_64-linux": {"remote"}}, now - DAY_MS)
    await records.builder_platforms.record("stale", {"aarch64-linux": set()}, now - 8 * DAY_MS)

    assert await _seeded(records) == {"fresh": {"x86_64-linux": {"remote"}}}
    assert await records.builder_platforms.recent(0) == {"fresh": {"x86_64-linux": {"remote"}}}


async def test_a_start_seeds_the_recent_platforms_and_forgets_the_old(records: InstanceState) -> None:
    await _seeds_the_recent_and_forgets_the_old(records)


async def test_remember_zero_seeds_nothing(records: InstanceState) -> None:
    """The control: a new holder with nothing seeded fails a build for a builder that has not dialled yet."""
    await records.builder_platforms.record("fresh", {"x86_64-linux": {"remote"}}, int(time.time() * 1000))
    assert await _seeded(records, 0) == {}


@asynccontextmanager
async def _relay_records(path: Path) -> AsyncIterator[InstanceState]:
    db = await InstanceDB.open(path)
    assert db is not None
    try:
        yield InstanceState(db)
    finally:
        await db.close()


async def test_a_relays_own_file_has_the_same_rules(tmp_path: Path) -> None:
    async with _relay_records(tmp_path / "instance.sqlite") as records:
        await _seeds_the_recent_and_forgets_the_old(records)


async def test_a_relays_next_process_knows_the_builder(tmp_path: Path) -> None:
    path = tmp_path / "instance.sqlite"
    async with _relay_records(path) as old, _relay_records(path) as new:
        await builder_platforms.remember(old, "builder", {"x86_64-linux": {"remote"}})
        assert await _seeded(new) == {"builder": {"x86_64-linux": {"remote"}}}


async def test_records_of_a_newer_pynixd_are_left_alone(tmp_path: Path) -> None:
    path = tmp_path / "instance.sqlite"
    async with _relay_records(path) as records:
        await builder_platforms.remember(records, "builder", {"x86_64-linux": {"remote"}})
    with closing(sqlite3.connect(path)) as conn, conn:
        conn.execute(f"UPDATE {SCHEMA_TABLE} SET version = ?", (TARGET_VERSION + 1,))

    async with _relay_records(path) as records:
        assert await _seeded(records) == {}
        await builder_platforms.remember(records, "other", {"aarch64-linux": set()})
    with closing(sqlite3.connect(path)) as conn:
        assert conn.execute("SELECT storeId FROM PynixdBuilderPlatform").fetchall() == [("builder",)]


async def test_no_records_remember_and_seed_nothing() -> None:
    scheduler = SimpleNamespace(remember_builder=lambda *_: (_ for _ in ()).throw(AssertionError("seeded")))
    await builder_platforms.remember(None, "builder", {"x86_64-linux": set()})
    await builder_platforms.seed(None, cast("Any", scheduler), 86400.0)
