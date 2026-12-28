"""``pynixd store move-to-postgres`` (:mod:`pynixd_store.database_move`). docs/design/database-move.md."""

from __future__ import annotations

import contextlib
import fcntl
import json
import os
import sqlite3
import uuid
from typing import TYPE_CHECKING, Any

import psycopg
import pytest
from psycopg import sql as pgsql
from pydantic import SecretStr

from pynixd.config import PostgresSpec
from pynixd.store import open_postgres_db
from pynixd_store import database_move
from pynixd_store.create_store import CA_SCHEMA_2_34, open_local_store
from pynixd_store.database import DatabaseError
from pynixd_store.database_move import NOT_MOVED, TABLES, MoveRefused, move_to_postgres
from pynixd_store.db_migrations import apply_migrations
from pynixd_store.errors import PynixdError
from pynixd_store.local_store_db import LocalStoreDB
from pynixd_store.postgres_db import PostgresSession
from pynixd_store.postgres_schema import migrate
from pynixd_store.sql import POSTGRES
from pynixd_store.store_layout import StoreLayout

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Iterator
    from pathlib import Path

    from tests._conftest.postgres import PostgresCluster


def _path(n: int) -> str:
    return f"/nix/store/{str(n) * 32}-p{n}"


HASH = "ab" * 32
KEEP = {"keep_derivations": True, "keep_outputs": True, "keep_produced": False}
CA = {"experimental-features": {"value": ["ca-derivations"]}}


async def _store(tmp_path: Path, config: dict[str, Any] | None = None, nix: str = "2.35.0") -> StoreLayout:
    """A store whose ``db.sqlite`` holds three paths and a row in each pynixd table."""
    layout = StoreLayout.chroot(tmp_path / "root")
    os.close(open_local_store(layout, config or {}, nix))
    await apply_migrations(layout.db_path, read_only=False)
    with contextlib.closing(sqlite3.connect(layout.db_path)) as db, db:
        db.executemany(
            "INSERT INTO ValidPaths (id, path, hash, registrationTime, narSize, ultimate, sigs, ca) "
            "VALUES (?, ?, ?, 7, 100, ?, ?, ?)",
            [
                (1, _path(1), f"sha256:{HASH}", 1, "k:a k:b", None),
                (2, _path(2), f"sha256:{HASH}", None, None, "fixed:r:sha256:x"),
                (5, _path(5), f"sha256:{HASH}", None, "", None),
            ],
        )
        db.executemany("INSERT INTO Refs VALUES (?, ?)", [(1, 2), (1, 1), (5, 1)])
        db.execute("INSERT INTO DerivationOutputs VALUES (5, 'out', ?)", (_path(1),))
        db.execute("INSERT INTO PynixdPathAccess VALUES (?, 11), ('/nix/store/gone', 12)", (_path(1),))
        db.execute("INSERT INTO PynixdLive VALUES (?, 3), ('/nix/store/gone', 3)", (_path(2),))
        db.execute("INSERT INTO PynixdGCRoot VALUES ('/r', ?, 'indirect')", (_path(1),))
        db.execute("INSERT INTO PynixdLivenessStreak VALUES (1, 2, 0, 2, 3, 9)")
        db.execute("INSERT INTO PynixdDerivationShape VALUES ('s', '[\"a\",\"b\"]', '[]')")
        db.execute(
            "INSERT INTO PynixdBuildObservation (id, name, system, shape, storeId, status, finishedAt) "
            "VALUES (4, 'n', 'x86_64-linux', 's', 'local', 0, 9)"
        )
        db.execute("INSERT INTO PynixdBuildObservationSample VALUES (4, 1, 2, 3, 4, 5)")
        db.execute(
            "INSERT INTO PynixdPlacementDecision (id, decidedAtMs, passId, buildId, attempt, drvPath, name, system, "
            "shape, outcome, queuedMs, preferLocal, localCanBuild, localSlotFull, weights) "
            "VALUES (6, 1, 1, 'b', 0, 'd', 'n', 'x86_64-linux', 's', 'placed', 0, 1, 0, NULL, '{\"cpu\": 1.5}')"
        )
        db.execute(
            "INSERT INTO PynixdPlacementCandidate (decisionId, storeId, chosen, roomy, failedHere, passed) "
            "VALUES (6, 'local', 1, 0, 0, NULL)"
        )
        db.execute(
            "INSERT INTO PynixdProvisionedInstance (id, pool, provider, state, tokenSha256, launchedAtMs) "
            "VALUES ('i', 'p', 'k', 'live', 't', 1)"
        )
        db.execute("INSERT INTO PynixdHeldBy VALUES ('s', ?, 1)", (_path(1),))
        db.execute("INSERT INTO PynixdBucketNar VALUES (?, 'nar/x', 'zstd', NULL, NULL)", (_path(1),))
        db.execute("INSERT INTO PynixdLink VALUES (77, ?)", (bytes(32),))
        db.execute(
            "INSERT INTO PynixdBuilderPlatform (storeId, system, features, node, seenMs)"
            " VALUES ('builder', 'x86_64-linux', 'kvm remote', 'node-1', 5)"
        )
        db.execute("INSERT INTO PynixdOptimiseQueue VALUES (?, 7)", (_path(1),))
        db.execute("INSERT INTO PynixdUnsynced VALUES (4, 1)")
        db.execute("INSERT INTO PynixdBucketId VALUES (1, 'b', 8)")
        if config is CA and nix >= "2.35":
            db.execute(
                "INSERT INTO BuildTraceV3 (drvPath, outputName, outputPath, signatures) VALUES ('d', 'out', 'o', 'k:s')"
            )
    return layout


async def _rows(conninfo: str, query: str) -> list[tuple[Any, ...]]:
    async with await psycopg.AsyncConnection.connect(conninfo) as pg:
        cursor = await pg.execute(query)
        return [tuple(row) for row in await cursor.fetchall()]


@pytest.fixture
def other_conninfo(postgres_cluster: PostgresCluster) -> Iterator[str]:
    """A second new database on the same server."""
    name = f"test_{uuid.uuid4().hex}"
    with psycopg.connect(postgres_cluster.conninfo(), autocommit=True) as admin:
        admin.execute(pgsql.SQL("CREATE DATABASE {}").format(pgsql.Identifier(name)))
    try:
        yield postgres_cluster.conninfo(name)
    finally:
        with psycopg.connect(postgres_cluster.conninfo(), autocommit=True) as admin:
            admin.execute(pgsql.SQL("DROP DATABASE {} WITH (FORCE)").format(pgsql.Identifier(name)))


@contextlib.asynccontextmanager
async def _opened(conninfo: str, layout: StoreLayout) -> AsyncIterator[LocalStoreDB]:
    db = await open_postgres_db(PostgresSpec(conninfo=SecretStr(conninfo), max_conns=2), layout)
    try:
        yield db
    finally:
        await db.close()


async def test_a_filled_store_moves(tmp_path: Path, postgres_conninfo: str) -> None:
    layout = await _store(tmp_path, CA)
    sqlite_db = await LocalStoreDB.open(layout)
    closure = await sqlite_db.query_closure([_path(5)], **KEEP)
    await sqlite_db.close()

    report = await move_to_postgres(layout, postgres_conninfo)

    assert report.tables["ValidPaths"].copied == 3
    assert report.tables["PynixdPathAccess"].dropped == 1
    assert report.tables["PynixdLive"].dropped == 1
    assert report.tables["BuildTraceV3"].copied == 1
    assert {name: r.copied for name, r in report.tables.items() if not r.copied} == {}
    assert not layout.db_path.exists()
    assert layout.moved_db_path.exists()
    assert await _rows(
        postgres_conninfo, "SELECT id, hash, ultimate, sigs, provenance FROM validpaths ORDER BY id"
    ) == [
        (1, bytes.fromhex(HASH), True, ["k:a", "k:b"], None),
        (2, bytes.fromhex(HASH), False, [], None),
        (5, bytes.fromhex(HASH), False, [], None),
    ]
    assert await _rows(postgres_conninfo, "SELECT pathid, lastreferencedat FROM pynixdpathaccess") == [(1, 11)]
    assert await _rows(postgres_conninfo, "SELECT pathid FROM pynixdlive") == [(2,)]
    assert await _rows(postgres_conninfo, "SELECT storeid, node FROM pynixdbuilderplatform") == [("builder", "node-1")]
    assert await _rows(postgres_conninfo, "SELECT keys, features FROM pynixdderivationshape") == [(["a", "b"], [])]
    assert await _rows(
        postgres_conninfo, "SELECT preferlocal, localcanbuild, localslotfull, weights FROM pynixdplacementdecision"
    ) == [(True, False, None, {"cpu": 1.5})]
    assert await _rows(postgres_conninfo, "SELECT chosen, roomy, passed FROM pynixdplacementcandidate") == [
        (True, False, None)
    ]
    assert await _rows(postgres_conninfo, "SELECT signatures FROM buildtracev3") == [(["k:s"],)]
    async with _opened(postgres_conninfo, layout) as db:
        assert await db.query_closure([_path(5)], **KEEP) == closure
        async with db.connection() as session:
            # The sequence starts after the copied ids: without the reset this insert takes id 1.
            added = await session.insert(
                "INSERT INTO ValidPaths (path, hash, registrationTime) VALUES (%s, %s, 0) RETURNING id",
                (_path(8), bytes.fromhex(HASH)),
            )
            assert added == 6
            assert (
                await session.insert(
                    "INSERT INTO PynixdPlacementDecision (decidedAtMs, passId, buildId, attempt, drvPath, name, system, "
                    "shape, outcome, queuedMs, preferLocal, localCanBuild, weights) "
                    "VALUES (1, 1, 'b', 0, 'd', 'n', 'x', 's', 'o', 0, true, true, '{}') RETURNING id"
                )
                == 7
            )


async def test_a_store_with_no_ca_and_no_provenance_moves(tmp_path: Path, postgres_conninfo: str) -> None:
    layout = await _store(tmp_path)
    report = await move_to_postgres(layout, postgres_conninfo)
    assert (report.tables["ValidPaths"].copied, report.tables["BuildTraceV3"].copied) == (3, 0)


async def test_a_bad_row_leaves_the_server_empty(tmp_path: Path, postgres_conninfo: str) -> None:
    layout = await _store(tmp_path)
    with contextlib.closing(sqlite3.connect(layout.db_path)) as db, db:
        db.execute("UPDATE ValidPaths SET hash = 'md5:00' WHERE id = 5")
    with pytest.raises(MoveRefused, match="not SHA-256"):
        await move_to_postgres(layout, postgres_conninfo)
    assert await _rows(postgres_conninfo, "SELECT count(*) FROM validpaths") == [(0,)]
    assert layout.db_path.exists()
    with contextlib.closing(sqlite3.connect(layout.db_path)) as db, db:
        db.execute(f"UPDATE ValidPaths SET hash = 'sha256:{HASH}' WHERE id = 5")
    # A second run takes the empty schema the first one made.
    assert (await move_to_postgres(layout, postgres_conninfo)).tables["ValidPaths"].copied == 3


async def test_an_open_store_refuses(tmp_path: Path, postgres_conninfo: str) -> None:
    layout = await _store(tmp_path)
    lock = os.open(layout.db_path.parent / "big-lock", os.O_RDWR)
    try:
        fcntl.flock(lock, fcntl.LOCK_SH)
        with pytest.raises(MoveRefused, match="stop pynixd first"):
            await move_to_postgres(layout, postgres_conninfo)
    finally:
        os.close(lock)


@pytest.mark.parametrize("server", ["rows", "lease"])
async def test_a_server_that_is_not_empty_refuses(tmp_path: Path, postgres_conninfo: str, server: str) -> None:
    layout = await _store(tmp_path)
    async with await psycopg.AsyncConnection.connect(postgres_conninfo, autocommit=True) as pg:
        if server == "rows":
            await migrate(PostgresSession(pg, POSTGRES))
            await pg.execute(
                "INSERT INTO validpaths (path, hash, registrationTime) VALUES ('/nix/store/x', %s, 0)",
                (bytes.fromhex(HASH),),
            )
        else:
            await pg.execute("CREATE TABLE pynixdlease (id int)")
    with pytest.raises(MoveRefused, match="holds rows in" if server == "rows" else "lease table"):
        await move_to_postgres(layout, postgres_conninfo)
    assert layout.db_path.exists()


@pytest.mark.parametrize("table", ["Realisations", "Mystery"])
async def test_a_source_table_with_rows_the_move_cannot_carry_refuses(
    tmp_path: Path, postgres_conninfo: str, table: str
) -> None:
    layout = await _store(tmp_path)
    with contextlib.closing(sqlite3.connect(layout.db_path)) as db, db:
        if table == "Realisations":
            db.executescript(CA_SCHEMA_2_34)
            db.execute("INSERT INTO Realisations (drvPath, outputName, outputPath) VALUES ('d', 'out', 1)")
        else:
            db.execute("CREATE TABLE Mystery (x)")
            db.execute("INSERT INTO Mystery VALUES (1)")
    with pytest.raises(MoveRefused, match=f"rows in {table}"):
        await move_to_postgres(layout, postgres_conninfo)
    assert await _rows(postgres_conninfo, "SELECT to_regclass('validpaths')") == [(None,)]


async def test_a_moved_store_refuses_an_empty_database_and_sqlite(
    tmp_path: Path, postgres_conninfo: str, other_conninfo: str
) -> None:
    """The guard reads the moved file: settings that name another database would collect every path."""
    layout = await _store(tmp_path)
    await move_to_postgres(layout, postgres_conninfo)
    with pytest.raises(DatabaseError, match="the settings name another database"):
        async with _opened(other_conninfo, layout):
            pass
    with pytest.raises(PynixdError, match="moved to PostgreSQL"):
        open_local_store(layout, {}, "2.35.0")


async def test_every_server_table_and_column_has_an_entry(postgres_conninfo: str) -> None:
    """A table or a converted column the move does not name fails here, not on a host."""
    async with await psycopg.AsyncConnection.connect(postgres_conninfo, autocommit=True) as pg:
        await migrate(PostgresSession(pg, POSTGRES))
        columns = await database_move._server_columns(pg)  # noqa: SLF001 -- the move's own reading of the schema
    named = {t.name.lower() for t in TABLES}
    assert set(columns) - {n.lower() for n in NOT_MOVED} == named
    assert named <= set(columns)
    for table in TABLES:
        assert set(table.convert) | set(table.optional_columns) <= set(columns[table.name.lower()]), table.name


def test_the_report_is_json() -> None:
    report = database_move.MoveReport({"ValidPaths": database_move.TableReport(3, 0)}, "/x")
    assert json.loads(json.dumps(report.as_json())) == {
        "tables": {"ValidPaths": {"copied": 3, "dropped": 0}},
        "moved_to": "/x",
    }
