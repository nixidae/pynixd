"""Move a store's database from ``db.sqlite`` to a PostgreSQL server. docs/design/database-move.md.

The two schemas hold the same facts in different shapes (:mod:`postgres_schema`, :mod:`sql.codec`). :data:`TABLES`
names each server table, in the order its foreign keys need, with the conversion of each column that differs.
``tests/unit/test_database_move.py`` holds it to both schemas.
"""

from __future__ import annotations

import contextlib
import fcntl
import json
import os
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Final

import aiosqlite
import anyio.to_thread
import psycopg
import structlog
from psycopg import sql as pgsql
from psycopg.types.json import Jsonb

from . import sql
from .create_store import SCHEMA_VERSION
from .db_migrations import (
    BUCKET_ID_TABLE,
    BUCKET_NAR_TABLE,
    BUILD_OBSERVATION_SAMPLE_TABLE,
    BUILD_OBSERVATION_TABLE,
    BUILDER_PLATFORM_TABLE,
    DERIVATION_SHAPE_TABLE,
    DRV_HASH_TABLE,
    HELD_BY_TABLE,
    LINK_TABLE,
    LIVENESS_ROOT_TABLE,
    LIVENESS_STREAK_TABLE,
    LIVENESS_TABLE,
    OPTIMISE_QUEUE_TABLE,
    PATH_ACCESS_TABLE,
    PLACEMENT_CANDIDATE_TABLE,
    PLACEMENT_DECISION_TABLE,
    PROVISIONED_INSTANCE_TABLE,
    SCHEMA_TABLE,
    UNSYNCED_TABLE,
    apply_migrations,
)
from .errors import PynixdError
from .postgres_db import PostgresSession
from .postgres_schema import LEASE_TABLE, migrate
from .sql.codec import SQLITE
from .sqlite_db import database_uri

if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path

    from .store_layout import StoreLayout

log = structlog.get_logger(__name__)

__all__ = ["TABLES", "MoveRefused", "MoveReport", "Table", "move_to_postgres"]

Convert = Callable[[object], object]


class MoveRefused(PynixdError):
    """The move did not start, or it stopped and left the server database with no row."""


def _nar_hash(value: object) -> object:
    text = str(value)
    if not text.startswith("sha256:"):
        raise MoveRefused(f"ValidPaths holds a NAR hash that is not SHA-256: {text!r}")
    return bytes.fromhex(text.removeprefix("sha256:"))


def _flag(value: object) -> object:
    # `addValidPath` binds `ultimate` as NULL when false.
    return bool(value)


def _maybe_flag(value: object) -> object:
    return None if value is None else bool(value)


def _signatures(value: object) -> object:
    return SQLITE.strings(value)


def _json_list(value: object) -> object:
    return list(json.loads(str(value)))


def _jsonb(value: object) -> object:
    return Jsonb(json.loads(str(value)))


@dataclass(frozen=True, slots=True)
class Table:
    """One server table, and how its rows come from ``db.sqlite``."""

    name: str
    convert: Mapping[str, Convert] = field(default_factory=dict)
    """The columns whose value changes shape, by server column name in lower case."""
    select: str | None = None
    """The rows in the server's column order, when they are not the same columns of the same table."""
    optional_columns: frozenset[str] = frozenset()
    """Columns ``db.sqlite`` may lack: the server gets NULL."""
    optional: bool = False
    """``db.sqlite`` may lack the table: a store with no ``ca-derivations`` has no ``BuildTraceV3``."""


_BY_PATH = "SELECT v.id, t.{column} FROM {table} t JOIN ValidPaths v ON v.path = t.path"

TABLES: Final[tuple[Table, ...]] = (
    Table(
        "ValidPaths",
        {"hash": _nar_hash, "ultimate": _flag, "sigs": _signatures},
        optional_columns=frozenset({"provenance"}),
    ),
    Table("Refs"),
    Table("DerivationOutputs"),
    Table("BuildTraceV3", {"signatures": _signatures}, optional=True),
    Table(PATH_ACCESS_TABLE, select=_BY_PATH.format(column="lastReferencedAt", table=PATH_ACCESS_TABLE)),
    Table(LIVENESS_TABLE, select=_BY_PATH.format(column="epoch", table=LIVENESS_TABLE)),
    Table(LIVENESS_ROOT_TABLE),
    Table(LIVENESS_STREAK_TABLE),
    Table(DERIVATION_SHAPE_TABLE, {"keys": _json_list, "features": _json_list}),
    Table(BUILD_OBSERVATION_TABLE),
    Table(BUILD_OBSERVATION_SAMPLE_TABLE),
    Table(
        PLACEMENT_DECISION_TABLE,
        {"preferlocal": _flag, "localcanbuild": _flag, "localslotfull": _maybe_flag, "weights": _jsonb},
    ),
    Table(PLACEMENT_CANDIDATE_TABLE, {"chosen": _flag, "roomy": _maybe_flag, "passed": _maybe_flag}),
    Table(PROVISIONED_INSTANCE_TABLE),
    Table(HELD_BY_TABLE),
    Table(BUCKET_NAR_TABLE),
    Table(LINK_TABLE),
    Table(BUILDER_PLATFORM_TABLE),
    Table(OPTIMISE_QUEUE_TABLE),
    Table(UNSYNCED_TABLE),
    Table(BUCKET_ID_TABLE),
)

NOT_MOVED: Final = frozenset({SCHEMA_TABLE, LEASE_TABLE, DRV_HASH_TABLE})
"""Server tables the move does not fill: ``migrate`` writes the version, a lease is for several instances, and the hashes of
derivations come again with the next adds."""

SOURCE_IGNORED: Final = frozenset({SCHEMA_TABLE, "SchemaMigrations", "sqlite_sequence", DRV_HASH_TABLE})
"""``db.sqlite`` tables with no fact the server needs: pynixd's version, Nix's migrations, SQLite's counters, and the hashes
of derivations, which a parse gives."""

SOURCE_MUST_BE_EMPTY: Final = frozenset({"Realisations", "RealisationsRefs"})
"""Nix 2.34's content-addressed tables. The server keeps Nix 2.35's ``BuildTraceV3``, a different shape."""


@dataclass(frozen=True, slots=True)
class TableReport:
    copied: int
    dropped: int


@dataclass(frozen=True, slots=True)
class MoveReport:
    tables: dict[str, TableReport]
    moved_to: str

    def as_json(self) -> dict[str, object]:
        return {
            "tables": {name: {"copied": t.copied, "dropped": t.dropped} for name, t in self.tables.items()},
            "moved_to": self.moved_to,
        }


@contextlib.contextmanager
def _exclusive_big_lock(layout: StoreLayout) -> Iterator[None]:
    lock = os.open(layout.db_path.parent / "big-lock", os.O_RDWR | os.O_CREAT | os.O_CLOEXEC, 0o600)
    try:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise MoveRefused(
                f"a process has the store open ({layout.db_path.parent / 'big-lock'} is locked): stop pynixd first"
            ) from None
        yield
    finally:
        os.close(lock)


def _check_nix_schema(layout: StoreLayout) -> None:
    schema = layout.db_path.parent / "schema"
    if not layout.db_path.exists():
        raise MoveRefused(f"{layout.db_path} does not exist: there is nothing to move")
    text = schema.read_text().strip() if schema.exists() else ""
    if text != str(SCHEMA_VERSION):
        raise MoveRefused(f"{schema} says Nix schema {text or 'nothing'}; the move reads version {SCHEMA_VERSION}")


async def _source_tables(conn: aiosqlite.Connection) -> dict[str, frozenset[str]]:
    """Each table of ``db.sqlite``, by its name, with its column names in lower case."""
    tables: dict[str, frozenset[str]] = {}
    async with conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'") as cursor:
        names = [str(row[0]) async for row in cursor]
    for name in names:
        async with conn.execute(f'PRAGMA table_info("{name}")') as cursor:
            tables[name] = frozenset({str(row[1]).lower() async for row in cursor})
    return tables


async def _has_rows(conn: aiosqlite.Connection, table: str) -> bool:
    async with conn.execute(f'SELECT 1 FROM "{table}" LIMIT 1') as cursor:
        return await cursor.fetchone() is not None


async def _check_source(conn: aiosqlite.Connection, tables: Mapping[str, frozenset[str]]) -> None:
    moved = {t.name.lower() for t in TABLES}
    ignored = {name.lower() for name in SOURCE_IGNORED}
    for name in sorted(tables):
        lower = name.lower()
        if lower in moved or lower in ignored:
            continue
        if await _has_rows(conn, name):
            if name in SOURCE_MUST_BE_EMPTY:
                raise MoveRefused(f"db.sqlite holds rows in {name}, Nix 2.34's realisations: the server keeps none")
            raise MoveRefused(f"db.sqlite holds rows in {name}, a table the move does not know")


async def _server_columns(conn: psycopg.AsyncConnection) -> dict[str, list[str]]:
    """Each table of the server schema, in lower case, with its columns in order."""
    cursor = await conn.execute(
        "SELECT table_name, column_name FROM information_schema.columns "
        "WHERE table_schema = current_schema() ORDER BY table_name, ordinal_position"
    )
    columns: dict[str, list[str]] = {}
    for table, column in await cursor.fetchall():
        columns.setdefault(str(table), []).append(str(column))
    return columns


def _select(table: Table, columns: list[str], source: frozenset[str]) -> str:
    if table.select is not None:
        return table.select
    picked: list[str] = []
    for column in columns:
        if column in source:
            picked.append(column)
        elif column in table.optional_columns:
            picked.append("NULL")
        else:
            raise MoveRefused(f"db.sqlite's {table.name} has no column {column}")
    return f'SELECT {", ".join(picked)} FROM "{table.name}"'


async def _copy(
    sqlite: aiosqlite.Connection, pg: psycopg.AsyncConnection, table: Table, columns: list[str], select: str
) -> int:
    converters = [table.convert.get(column) for column in columns]
    query = pgsql.SQL("COPY {} ({}) FROM STDIN").format(
        pgsql.Identifier(table.name.lower()), pgsql.SQL(", ").join(map(pgsql.Identifier, columns))
    )
    copied = 0
    async with pg.cursor() as cursor, cursor.copy(query) as copy, sqlite.execute(select) as rows:
        async for row in rows:
            await copy.write_row([v if f is None else f(v) for f, v in zip(converters, row, strict=True)])
            copied += 1
    return copied


async def _count(pg: psycopg.AsyncConnection, table: str) -> int:
    cursor = await pg.execute(pgsql.SQL("SELECT count(*) FROM {}").format(pgsql.Identifier(table.lower())))
    row = await cursor.fetchone()
    return 0 if row is None else int(row[0])


_IDENTITY = """
SELECT table_name, column_name FROM information_schema.columns
WHERE table_schema = current_schema() AND is_identity = 'YES'
"""


async def _reset_identities(pg: psycopg.AsyncConnection) -> None:
    """Start each identity after the largest id the copy wrote: an insert takes the next one."""
    cursor = await pg.execute(_IDENTITY)
    for table, column in await cursor.fetchall():
        await pg.execute(
            pgsql.SQL(
                "SELECT setval(pg_get_serial_sequence({qualified}, {column_text}), "
                "coalesce(max({column}), 1), max({column}) IS NOT NULL) FROM {table}"
            ).format(
                qualified=pgsql.Literal(str(table)),
                column_text=pgsql.Literal(str(column)),
                column=pgsql.Identifier(str(column)),
                table=pgsql.Identifier(str(table)),
            )
        )


async def _fill(
    sqlite: aiosqlite.Connection, source: Mapping[str, frozenset[str]], pg: psycopg.AsyncConnection
) -> dict[str, TableReport]:
    by_lower = {name.lower(): name for name in source}
    server = await _server_columns(pg)
    moved = {t.name.lower() for t in TABLES}
    if unknown := sorted(set(server) - moved - {name.lower() for name in NOT_MOVED}):
        raise MoveRefused(f"the server schema has tables the move does not know: {', '.join(unknown)}")
    reports: dict[str, TableReport] = {}
    async with pg.transaction():
        for table in TABLES:
            if await _count(pg, table.name):
                raise MoveRefused(f"the PostgreSQL database holds rows in {table.name}: the move fills an empty one")
        for table in TABLES:
            name = by_lower.get(table.name.lower())
            if name is None:
                if table.optional:
                    reports[table.name] = TableReport(0, 0)
                    continue
                raise MoveRefused(f"db.sqlite has no table {table.name}")
            columns = server[table.name.lower()]
            async with sqlite.execute(f'SELECT count(*) FROM "{name}"') as cursor:
                row = await cursor.fetchone()
            rows = 0 if row is None else int(row[0])
            copied = await _copy(sqlite, pg, table, columns, _select(table, columns, source[name]))
            counted = await _count(pg, table.name)
            if counted != copied:
                raise MoveRefused(f"{table.name}: the copy wrote {copied} rows and the server counts {counted}")
            if table.select is None and copied != rows:
                raise MoveRefused(f"{table.name}: db.sqlite holds {rows} rows and the copy wrote {copied}")
            reports[table.name] = TableReport(copied, rows - copied)
        await _reset_identities(pg)
    return reports


def _rename(layout: StoreLayout) -> Path:
    moved = layout.moved_db_path
    for suffix in ("", "-wal", "-shm"):
        source = layout.db_path.with_name(layout.db_path.name + suffix)
        if source.exists():
            source.rename(moved.with_name(moved.name + suffix))
    return moved


async def move_to_postgres(layout: StoreLayout, conninfo: str) -> MoveReport:
    """Copy *layout*'s ``db.sqlite`` to the empty database at *conninfo*, then rename ``db.sqlite``.

    Raise :exc:`MoveRefused` with the server database left with no row, or ``db.sqlite`` in place.
    """
    with _exclusive_big_lock(layout):
        await anyio.to_thread.run_sync(_check_nix_schema, layout)
        state = await apply_migrations(layout.db_path, read_only=False)
        if not state.usable:
            raise MoveRefused(f"pynixd's tables in db.sqlite are unusable: {state.reason}")
        async with (
            aiosqlite.connect(database_uri(layout.db_path, read_only=True), uri=True) as sqlite,
            await psycopg.AsyncConnection.connect(conninfo, autocommit=True) as pg,
        ):
            # Every refusal that reads db.sqlite comes before the first write to the server.
            source = await _source_tables(sqlite)
            await _check_source(sqlite, source)
            cursor = await pg.execute("SELECT to_regclass(%s)", (LEASE_TABLE.lower(),))
            row = await cursor.fetchone()
            if row is not None and row[0] is not None:
                raise MoveRefused("the PostgreSQL database has a lease table: a move is for a store on one node")
            schema = await migrate(PostgresSession(pg, sql.POSTGRES))
            if not schema.usable:
                raise MoveRefused(f"the PostgreSQL database is unusable: {schema.reason}")
            reports = await _fill(sqlite, source, pg)
        async with aiosqlite.connect(database_uri(layout.db_path, read_only=False), uri=True) as db:
            await db.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        moved = await anyio.to_thread.run_sync(_rename, layout)
    log.info("database_moved", tables={name: r.copied for name, r in reports.items()}, moved_to=str(moved))
    return MoveReport(reports, str(moved))
