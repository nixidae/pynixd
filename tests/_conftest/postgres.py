"""A PostgreSQL server for the store tests on PostgreSQL (nixidae/nixidae#1209).

One cluster per test process, and a new database for each test. The server is a child of the
fixture, not of `pg_ctl`, so it ends with the session. It listens on a unix socket alone.

The cluster collates with ICU's root locale, not with `C`. Under `C` a path column that lacks
`COLLATE "C"` sorts the same as one that has it, and no test could see the difference.

`PYNIXD_STORE_DATABASE=postgres` is a lane: each test store pynixd manages keeps its database on
the cluster, one database per store path (`lane_postgres`).
"""

from __future__ import annotations

import contextlib
import hashlib
import os
import shutil
import signal
import sqlite3
import subprocess
import tempfile
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any

import anyio
import psycopg
import pytest
from psycopg import sql
from pydantic import SecretStr

from pynixd.config import LeaseSpec, PostgresSpec
from pynixd_store.sql import codec
from tests._conftest import process_probe
from tests._conftest.census import descendants

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Callable, Iterator

    from anyio.abc import Process
    from anyio.from_thread import BlockingPortal

_START_SECONDS = 30.0
_STOP_SECONDS = 30.0


@dataclass(frozen=True, slots=True)
class PostgresCluster:
    socket_dir: Path
    server_pid: int
    port: int = 5432

    def conninfo(self, dbname: str = "postgres") -> str:
        return psycopg.conninfo.make_conninfo(host=str(self.socket_dir), port=self.port, dbname=dbname)


def _program(name: str) -> str:
    """*name* in `POSTGRES_BIN`, which the dev shell and the guest set; a missing server fails, never skips."""
    directory = os.environ.get("POSTGRES_BIN")
    if directory is None:
        raise RuntimeError("POSTGRES_BIN is unset: the dev shell and the test guests set it")
    return str(Path(directory) / name)


async def _wait_ready(cluster: PostgresCluster, server: Process) -> None:
    # The server sends no notice when it accepts connections, so this asks until it does.
    with anyio.fail_after(_START_SECONDS):
        while True:
            if server.returncode is not None:
                raise RuntimeError(f"postgres exited with {server.returncode} before it accepted a connection")
            with contextlib.suppress(psycopg.OperationalError):  # not accepting yet
                conn = await psycopg.AsyncConnection.connect(cluster.conninfo(), connect_timeout=2)
                await conn.close()
                return
            await anyio.sleep(0.05)


async def _admin(cluster: PostgresCluster, *statements: sql.Composed) -> None:
    async with await psycopg.AsyncConnection.connect(cluster.conninfo(), autocommit=True) as admin:
        for statement in statements:
            await admin.execute(statement)


async def _keep_log(root: Path, pid: int) -> None:
    logs = anyio.Path(os.environ.get("PYNIXD_TEST_LOG_DIR", "/tmp/pynixd-logs"))
    await logs.mkdir(parents=True, exist_ok=True)
    await anyio.to_thread.run_sync(shutil.copyfile, root / "server.log", Path(logs / f"postgres-{pid}.log"))
    await anyio.to_thread.run_sync(lambda: shutil.rmtree(root, ignore_errors=True))


@contextlib.asynccontextmanager
async def running_cluster(*settings: str, port: int = 5432) -> AsyncIterator[PostgresCluster]:
    """A cluster with more *settings*, each ``NAME=VALUE``. The port is a part of the name of its socket."""
    # `mkdtemp`, not `tmp_path`: a unix socket path holds at most 107 bytes.
    root = Path(await anyio.to_thread.run_sync(lambda: tempfile.mkdtemp(prefix="pynixd-pg-")))
    data = root / "data"
    made = await anyio.run_process(
        [
            _program("initdb"),
            "--pgdata",
            str(data),
            "--auth=trust",
            "--encoding=UTF8",
            # `C`, not `C.UTF-8`: a container guest has no libc locale but `C`. ICU collates either way.
            "--locale=C",
            "--locale-provider=icu",
            "--icu-locale=und",
            "--no-sync",
        ],
        check=False,
    )
    if made.returncode != 0:
        raise RuntimeError(f"initdb exited with {made.returncode}: {made.stderr.decode(errors='replace')}")
    async with await anyio.open_file(root / "server.log", "wb") as server_log:
        server = await anyio.open_process(
            [
                _program("postgres"),
                "-D",
                str(data),
                "-k",
                str(root),
                "-c",
                "listen_addresses=",
                "-c",
                "fsync=off",
                # What a statement waited for: kept with the test logs below.
                "-c",
                "log_lock_waits=on",
                "-c",
                "log_min_duration_statement=1000",
                "-c",
                f"port={port}",
                *(word for setting in settings for word in ("-c", setting)),
            ],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=server_log.wrapped,
        )
    # A session fixture's server, started during the first test that asks for it.
    process_probe.outlives_tests(server.pid)
    cluster = PostgresCluster(socket_dir=root, server_pid=server.pid, port=port)
    try:
        await _wait_ready(cluster, server)
        yield cluster
    finally:
        with anyio.CancelScope(shield=True):
            # SIGINT is the fast shutdown: open sessions roll back and end.
            with contextlib.suppress(ProcessLookupError):  # it never started: its log says why
                server.send_signal(signal.SIGINT)
            with anyio.move_on_after(_STOP_SECONDS):
                await server.wait()
            if server.returncode is None:
                server.kill()
                await server.wait()
            await _keep_log(root, server.pid)


@contextlib.asynccontextmanager
async def _new_database(cluster: PostgresCluster) -> AsyncIterator[str]:
    name = f"test_{uuid.uuid4().hex}"
    await _admin(cluster, sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
    try:
        yield cluster.conninfo(name)
    finally:
        with anyio.CancelScope(shield=True), anyio.move_on_after(_STOP_SECONDS):
            await _admin(cluster, sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(name)))


@dataclass(frozen=True, slots=True)
class ClusterSession:
    """A running cluster and the portal whose loop owns it."""

    portal: BlockingPortal
    cluster: PostgresCluster

    @contextlib.contextmanager
    def new_database(self) -> Iterator[str]:
        """The conninfo of a new, empty database, dropped at the end."""
        with self.portal.wrap_async_context_manager(_new_database(self.cluster)) as conninfo:
            yield conninfo


@contextlib.contextmanager
def session_cluster() -> Iterator[ClusterSession]:
    """:func:`running_cluster` on a loop of its own, in a portal's thread.

    The fixtures over it are synchronous, so a sync test, an async test and a module that picks its own
    ``anyio_backend`` per test (``test_temp_roots_writer``: asyncio, then uvloop) take them alike, and a fixture may
    ask for one with ``request.getfixturevalue``. An async session fixture runs on the loop of the first test that
    asks, and such a module cannot request it at all.
    """
    with (
        anyio.from_thread.start_blocking_portal() as portal,
        portal.wrap_async_context_manager(running_cluster()) as cluster,
    ):
        yield ClusterSession(portal, cluster)


@pytest.fixture(scope="session")
def postgres_session() -> Iterator[ClusterSession]:
    with session_cluster() as session:
        yield session


@pytest.fixture(scope="session")
def postgres_cluster(postgres_session: ClusterSession) -> PostgresCluster:
    return postgres_session.cluster


@pytest.fixture
def postgres_conninfo(postgres_session: ClusterSession) -> Iterator[str]:
    """The conninfo of a new, empty database, dropped after the test."""
    with postgres_session.new_database() as conninfo:
        yield conninfo


@dataclass
class _Lane:
    cluster: PostgresCluster | None = None
    databases: dict[str, Path] = field(default_factory=dict)
    """Each lane database, and the store path it serves."""


_LANE = _Lane()


LANE_LEASE = LeaseSpec(ttl=30.0, renew=5.0, grace=6.0, bucket_seconds=5.0, local_deadline=False)
"""``PYNIXD_STORE_DATABASE=postgres-lease``: every store's instance holds a lease, so each write meets the database
fence. No local deadline: anyio's pytest plugin runs a session server's loop only inside a call
(``run_until_complete``), and with the deadline on, 18 servers lost their lease to it in one functional run. A test
that kills a server and starts another waits out ``ttl``."""


def lane_wanted() -> bool:
    return os.environ.get("PYNIXD_STORE_DATABASE") in {"postgres", "postgres-lease"}


def lane_lease() -> LeaseSpec | None:
    return LANE_LEASE if os.environ.get("PYNIXD_STORE_DATABASE") == "postgres-lease" else None


@pytest.fixture(scope="session", autouse=True)
def postgres_lane() -> Iterator[None]:
    """The lane's cluster, for the whole session; nothing without `PYNIXD_STORE_DATABASE=postgres`.

    The lane's helpers below stay synchronous: `make_test_spec` and the row helpers' callers are synchronous code.
    """
    if not lane_wanted():
        yield
        return
    with session_cluster() as session:
        _LANE.cluster = session.cluster
        try:
            yield
        finally:
            _LANE.cluster = None
            _LANE.databases.clear()


def lane_postgres(store_path: Path) -> PostgresSpec | None:
    """The lane's database for the store at *store_path*; `None` outside the lane.

    The database is new and empty while *store_path* does not exist: a test that removes a store and makes another
    at its path starts empty.
    """
    if not lane_wanted():
        return None
    cluster = _LANE.cluster
    if cluster is None:
        raise RuntimeError("PYNIXD_STORE_DATABASE=postgres, and the postgres_lane fixture has not started its cluster")
    name = "store_" + hashlib.sha256(str(store_path).encode()).hexdigest()[:32]
    if name not in _LANE.databases or not store_path.exists():
        with psycopg.connect(cluster.conninfo(), autocommit=True) as admin:
            admin.execute(sql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)").format(sql.Identifier(name)))
            admin.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
        _LANE.databases[name] = store_path
    return PostgresSpec(conninfo=SecretStr(cluster.conninfo(name)), lease=lane_lease())


def lane_processes() -> set[int]:
    """The lane's server and its children: a scan of the test process's descendants finds them too."""
    cluster = _LANE.cluster
    if cluster is None:
        return set()
    return {cluster.server_pid, *descendants(cluster.server_pid)}


def is_lane_store(store_path: Path) -> bool:
    """Whether the store at *store_path* keeps its database on the lane's server."""
    return _LANE.cluster is not None and store_path in _LANE.databases.values()


def drop_lane_databases_of_removed_stores() -> None:
    """A store whose files are gone loses its database too, so the next store at that path starts empty."""
    cluster = _LANE.cluster
    if cluster is None:
        return
    gone = [name for name, path in _LANE.databases.items() if not path.exists()]
    if not gone:
        return
    with psycopg.connect(cluster.conninfo(), autocommit=True) as admin:
        for name in gone:
            admin.execute(sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(name)))
            del _LANE.databases[name]


_AS_NIX_WRITES: dict[str, Callable[[Any], object]] = {
    "ultimate": codec.SQLITE.ultimate,
    "sigs": codec.SQLITE.path_signatures,
    "signatures": codec.SQLITE.trace_signatures,
    "hash": codec.SQLITE.nar_hash,
}


def _as_nix_writes(names: list[str], row: tuple[Any, ...]) -> tuple[Any, ...]:
    return tuple(
        _AS_NIX_WRITES[name](value) if name in _AS_NIX_WRITES else value for name, value in zip(names, row, strict=True)
    )


def store_execute(db_file: Path, statement: str) -> None:
    """Run *statement*, which binds no parameter, in the database of the store whose SQLite file is *db_file*.

    The database :func:`store_rows` reads. On the lane's server the transaction sets the fence's epoch as a holder's
    write does: the test stands in for another pynixd, and the fence's trigger refuses a write with none.
    """
    cluster = _LANE.cluster
    if cluster is not None and not db_file.exists():
        for name, root in _LANE.databases.items():
            if db_file.is_relative_to(root):
                with psycopg.connect(cluster.conninfo(name)) as server, server.transaction():
                    server.execute("SELECT set_config('pynixd.epoch', '0', true)")
                    server.execute(statement.encode())
                return
    with contextlib.closing(sqlite3.connect(db_file)) as file, file:
        file.execute(statement)


def store_rows(db_file: Path, query: str) -> list[tuple[Any, ...]]:
    """The rows of *query* in the database of the store whose SQLite file is *db_file*.

    The file itself, read-only, when it exists: a store on PostgreSQL has none. Else the lane's database of the store
    whose root holds *db_file*. *query* binds no parameter: it runs as it is on either engine. A column PostgreSQL
    holds in a native type comes back as Nix writes it, so a row compares with one of a store Nix wrote.
    """
    cluster = _LANE.cluster
    if cluster is not None and not db_file.exists():
        for name, root in _LANE.databases.items():
            if db_file.is_relative_to(root):
                with psycopg.connect(cluster.conninfo(name), autocommit=True) as server:
                    cursor = server.execute(query.encode())
                    names = [column.name for column in cursor.description or ()]
                    return [_as_nix_writes(names, row) for row in cursor.fetchall()]
    with contextlib.closing(sqlite3.connect(f"file:{db_file}?mode=ro", uri=True)) as file:
        return file.execute(query).fetchall()
