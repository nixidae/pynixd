"""An additive schema step leaves the version of the database, so a pynixd without the step still starts.

Two pynixd of different age can share one store, and a rollback starts the older one on the newer database
(nixidae/security#101). "Older" is here the list of steps this pynixd has, and "newer" is that list with more steps.
"""

from __future__ import annotations

import sqlite3
from contextlib import closing
from typing import TYPE_CHECKING

import anyio
import pytest

from pynixd_store import db_migrations, postgres_schema
from pynixd_store.db_migrations import (
    MIGRATIONS,
    REQUIRED_VERSION,
    SCHEMA_TABLE,
    TARGET_VERSION,
    Column,
    Migration,
    SchemaState,
    apply_migrations,
    required_version,
)
from pynixd_store.postgres_db import PostgresBackend
from pynixd_store.sql import POSTGRES

if TYPE_CHECKING:
    from pathlib import Path

FIRST = Migration(
    version=TARGET_VERSION + 1,
    name="first",
    statements=(
        "CREATE TABLE IF NOT EXISTS PynixdFirst (path TEXT PRIMARY KEY)",
        "CREATE INDEX IF NOT EXISTS idx_first ON PynixdFirst(path)",
    ),
    creates=("PynixdFirst",),
    additive=True,
)
SECOND = Migration(
    version=TARGET_VERSION + 2,
    name="second",
    statements=("CREATE TABLE IF NOT EXISTS PynixdSecond (path TEXT PRIMARY KEY)",),
    creates=("PynixdSecond",),
    columns=(Column("PynixdFirst", "seenAt", "INTEGER"), Column("PynixdHeldBy", "seenAt", "INTEGER")),
    additive=True,
)
BREAKING = Migration(
    version=TARGET_VERSION + 3,
    name="breaking",
    statements=("UPDATE PynixdFirst SET seenAt = 0", "INSERT OR IGNORE INTO PynixdSecond VALUES ('moved')"),
)


def _knows(monkeypatch: pytest.MonkeyPatch, *more: Migration) -> None:
    """Make this process the pynixd that has the steps of today and *more*."""
    steps = (*MIGRATIONS, *more)
    for module in (db_migrations, postgres_schema):
        monkeypatch.setattr(module, "TARGET_VERSION", steps[-1].version)
        monkeypatch.setattr(module, "REQUIRED_VERSION", required_version(steps))
    monkeypatch.setattr(db_migrations, "MIGRATIONS", steps)


async def _start(db: Path) -> SchemaState:
    state = await apply_migrations(db, read_only=False)
    assert state.usable, state.reason
    return state


def _rows(db: Path, statement: str) -> list[tuple[object, ...]]:
    with closing(sqlite3.connect(db)) as conn, conn:
        return conn.execute(statement).fetchall()


def _recorded(db: Path) -> object:
    return _rows(db, f"SELECT version FROM {SCHEMA_TABLE}")[0][0]


@pytest.fixture
async def db(tmp_path: Path) -> Path:
    """A database that the older pynixd made."""
    path = tmp_path / "db.sqlite"
    sqlite3.connect(path).close()
    await _start(path)
    return path


async def test_the_older_pynixd_starts_after_an_additive_step(db: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _knows(monkeypatch, FIRST, SECOND)
    assert (await _start(db)).applied == ("first", "second")
    assert _recorded(db) == REQUIRED_VERSION
    _rows(db, "INSERT INTO PynixdFirst (path, seenAt) VALUES ('kept', 7)")

    _knows(monkeypatch)
    assert (await _start(db)).applied == ()
    assert (await apply_migrations(db, read_only=True)).usable

    _knows(monkeypatch, FIRST, SECOND)
    assert (await _start(db)).applied == ()
    assert _rows(db, "SELECT path, seenAt FROM PynixdFirst") == [("kept", 7)]


async def test_the_older_pynixd_refuses_another_step(db: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The control of the test above."""
    _knows(monkeypatch, FIRST, SECOND, BREAKING)
    await _start(db)
    _knows(monkeypatch)
    state = await apply_migrations(db, read_only=False)
    assert (state.usable, state.newer) == (False, True)


@pytest.mark.parametrize("before", [(), (FIRST,), (FIRST, SECOND)], ids=["none", "some", "all"])
async def test_a_later_step_finds_the_additive_ones(
    db: Path, monkeypatch: pytest.MonkeyPatch, before: tuple[Migration, ...]
) -> None:
    """The database is at one version, with none, some or all of the additive tables."""
    _knows(monkeypatch, *before)
    await _start(db)
    assert _recorded(db) == REQUIRED_VERSION

    _knows(monkeypatch, FIRST, SECOND, BREAKING)
    assert (await _start(db)).applied == tuple(s.name for s in (FIRST, SECOND, BREAKING) if s not in before)
    assert _recorded(db) == BREAKING.version
    assert _rows(db, "SELECT path FROM PynixdSecond") == [("moved",)]


async def test_a_step_that_lost_one_column_runs_again(db: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _knows(monkeypatch, FIRST, SECOND)
    await _start(db)
    _rows(db, "ALTER TABLE PynixdHeldBy DROP COLUMN seenAt")
    assert (await _start(db)).applied == ("second",)
    assert (await _start(db)).applied == ()


async def test_two_pynixd_make_one_step_at_the_same_moment(db: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _knows(monkeypatch, FIRST, SECOND)
    states: list[SchemaState] = []

    async def start() -> None:
        states.append(await _start(db))

    # A writer holds the database until both wait for it, so neither is done before the other starts.
    with closing(sqlite3.connect(db, isolation_level=None)) as writer:
        writer.execute("BEGIN IMMEDIATE")
        async with anyio.create_task_group() as tg:
            tg.start_soon(start)
            tg.start_soon(start)
            await anyio.sleep(0.2)
            assert not states
            writer.execute("ROLLBACK")
    assert sorted(state.applied for state in states) == [(), ("first", "second")]


async def test_a_read_only_database_without_the_step_is_unusable(db: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _knows(monkeypatch, FIRST)
    state = await apply_migrations(db, read_only=True)
    assert (state.usable, state.newer) == (False, False)
    assert "first" in (state.reason or "")
    await _start(db)
    assert (await apply_migrations(db, read_only=True)).usable


@pytest.mark.parametrize(
    ("fault", "fields"),
    [
        ("drops a table", {"drops": ("PynixdLive",)}),
        ("nothing records", {"creates": (), "statements": ()}),
        ("its own tables", {"statements": ("UPDATE PynixdLive SET epoch = 0",)}),
        ("its own tables", {"statements": ("CREATE TABLE IF NOT EXISTS PynixdOther (x TEXT)",)}),
        ("its own tables", {"statements": ("CREATE TABLE PynixdFirst (x TEXT)",)}),
        ("its own tables", {"statements": ("CREATE INDEX IF NOT EXISTS i ON PynixdLive(epoch)",)}),
        ("its own tables", {"statements": ("CREATE TRIGGER IF NOT EXISTS t AFTER INSERT ON ValidPaths BEGIN END",)}),
        (
            "foreign key",
            {"statements": ("CREATE TABLE IF NOT EXISTS PynixdFirst (x TEXT REFERENCES ValidPaths(path))",)},
        ),
        ("plain type", {"columns": (Column("PynixdLive", "x", "TEXT NOT NULL"),)}),
    ],
)
def test_a_step_an_older_pynixd_cannot_ignore_is_not_additive(
    fault: str, fields: dict[str, tuple[object, ...]]
) -> None:
    with pytest.raises(ValueError, match=fault):
        Migration(**{"version": 99, "name": "bad", "creates": ("PynixdFirst",), "additive": True} | fields)  # type: ignore[arg-type]


async def test_postgresql_keeps_the_version_too(postgres_conninfo: str, monkeypatch: pytest.MonkeyPatch) -> None:
    twins = (
        (FIRST.version, ("CREATE TABLE IF NOT EXISTS PynixdFirst (path TEXT PRIMARY KEY)",)),
        (
            SECOND.version,
            (
                "CREATE TABLE IF NOT EXISTS PynixdSecond (path TEXT PRIMARY KEY)",
                "ALTER TABLE PynixdFirst ADD COLUMN seenAt BIGINT",
                "ALTER TABLE PynixdHeldBy ADD COLUMN seenAt BIGINT",
            ),
        ),
    )
    backend = PostgresBackend(postgres_conninfo, POSTGRES)
    await backend.open()
    try:
        async with backend.connection() as session:

            async def start() -> SchemaState:
                state = await postgres_schema.migrate(session)
                assert state.usable, state.reason
                return state

            await start()
            _knows(monkeypatch, FIRST, SECOND)
            monkeypatch.setattr(postgres_schema, "STEPS", (*postgres_schema.STEPS, *twins))
            newer = await start()
            assert newer.applied == (str(FIRST.version), str(SECOND.version))
            assert newer.version == REQUIRED_VERSION
            assert (await start()).applied == ()
            _knows(monkeypatch)
            assert (await start()).version == REQUIRED_VERSION
    finally:
        await backend.close()
