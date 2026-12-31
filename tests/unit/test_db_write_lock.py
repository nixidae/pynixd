"""SQLite's write lock: who holds it is in the log, and a registration waits for it (nixidae/nixidae#2171).

On dynhetz a sweep read a table of 360000 rows in a write transaction, for 32 s. Every other writer gave up after
30 s: clients' `AddToStore` failed and so did a finished build, and the log named nobody.
"""

from __future__ import annotations

import sqlite3
import subprocess
import sys
from contextlib import closing, contextmanager
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, cast

import anyio
import pytest
import structlog

from pynixd.cold_tier import ColdTier, ColdUploader
from pynixd_store import sqlite_db, write_lock
from pynixd_store.database import DatabaseBusy
from pynixd_store.db_migrations import PLACEMENT_DECISION_TABLE
from pynixd_store.payload import Nar
from pynixd_store.placement_tables import PlacementTables
from pynixd_store.source import Pieces
from tests._conftest.engines import sqlite_store
from tests._conftest.sqlite import sqlite_backend
from tests.unit.test_import_off_loop import PATH, _engine, _info, _pieces, _tree

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Iterator
    from pathlib import Path

    from pynixd_store.engine import StoreEngine
    from pynixd_store.local_store_db import LocalStoreDB

pytestmark = pytest.mark.anyio

BUSY_S = 0.1


@pytest.fixture
async def db(tmp_path: Path) -> AsyncIterator[LocalStoreDB]:
    store = sqlite_store(tmp_path)
    with closing(sqlite3.connect(tmp_path / "db.sqlite")) as conn:
        conn.execute("PRAGMA journal_mode = WAL")
    await store.backend.probe()
    store.schema = await store.backend.migrate()
    assert store.schema.usable
    yield store
    await store.close_db_pool()


@pytest.fixture
def short_waits(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(sqlite_db, "_POOL_BUSY_S", BUSY_S)
    monkeypatch.setattr(sqlite_db, "_THREAD_BUSY_MS", int(BUSY_S * 1000))


@contextmanager
def _locked(db_path: Path) -> Iterator[sqlite3.Connection]:
    """Another connection holds the write lock for the block, or until it ends its transaction."""
    with closing(sqlite3.connect(db_path, isolation_level=None, check_same_thread=False)) as conn:
        conn.execute("BEGIN IMMEDIATE")
        yield conn


async def sweep_of_a_pool(db: LocalStoreDB) -> None:
    async with db.backend.transaction("sweep_of_a_pool"):
        await anyio.sleep(0.05)


def reconcile_of_a_thread(db: LocalStoreDB) -> None:
    with db.sync_session(write=True) as session, session.transaction():
        anyio.from_thread.run(anyio.sleep, 0.05)


async def test_a_long_transaction_is_named(db: LocalStoreDB, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(write_lock, "LONG_HOLD_S", 0.02)
    with structlog.testing.capture_logs() as logs:
        await sweep_of_a_pool(db)
        await anyio.to_thread.run_sync(reconcile_of_a_thread, db)

    held = [entry for entry in logs if entry["event"] == "db_write_lock_held"]
    assert [entry["holder"] for entry in held] == ["sweep_of_a_pool", "reconcile_of_a_thread"]
    assert all(entry["log_level"] == "warning" and entry["held_s"] >= 0.05 for entry in held)


async def test_a_short_transaction_is_not_logged(db: LocalStoreDB) -> None:
    with structlog.testing.capture_logs() as logs:
        await sweep_of_a_pool(db)
    assert not [entry for entry in logs if entry["event"].startswith("db_write_lock")]


@pytest.mark.usefixtures("short_waits")
async def test_a_writer_that_times_out_names_the_operation_that_holds_the_lock(db: LocalStoreDB) -> None:
    done = anyio.Event()

    async def hold() -> None:
        async with db.backend.transaction("the_holder"):
            await done.wait()

    with structlog.testing.capture_logs() as logs:
        async with anyio.create_task_group() as tg:
            tg.start_soon(hold)
            await anyio.wait_all_tasks_blocked()
            while not write_lock._HOLDS:
                await anyio.sleep(0.01)  # Polled: BEGIN ends in a thread.
            # One waits in the queue of this process, the other for SQLite.
            with pytest.raises(DatabaseBusy, match=r"held by .*hold"):
                await sweep_of_a_pool(db)
            with pytest.raises(DatabaseBusy):
                await anyio.to_thread.run_sync(reconcile_of_a_thread, db)
            done.set()

    timeouts = [entry for entry in logs if entry["event"] == "db_write_lock_timeout"]
    assert [(entry["writer"], entry["holder"]) for entry in timeouts] == [
        ("sweep_of_a_pool", "the_holder"),
        ("reconcile_of_a_thread", "the_holder"),
    ]
    assert all(entry["waited_s"] >= BUSY_S / 2 for entry in timeouts)


_HOLD = """
import sqlite3, sys
conn = sqlite3.connect(sys.argv[1], isolation_level=None)
conn.execute("BEGIN IMMEDIATE")
print("held", flush=True)
sys.stdin.read()
"""


@pytest.mark.usefixtures("short_waits")
async def test_a_holder_in_another_process_is_outside_pynixd(db: LocalStoreDB, tmp_path: Path) -> None:
    command = [sys.executable, "-c", _HOLD, str(tmp_path / "db.sqlite")]
    async with await anyio.open_process(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE) as other:
        assert other.stdout is not None
        assert await other.stdout.receive() == b"held\n"
        with structlog.testing.capture_logs() as logs, pytest.raises(DatabaseBusy):
            await sweep_of_a_pool(db)

    [timeout] = [entry for entry in logs if entry["event"] == "db_write_lock_timeout"]
    assert timeout["holder"].startswith("outside pynixd")
    if sys.platform == "linux":
        assert f"pid {other.pid} " in timeout["holder"]


async def _adds(engine: StoreEngine, nar: bytes) -> None:
    await engine.add_to_store(_info(nar), Nar(Pieces(_pieces(nar))), repair=False)


async def _registers_an_output(engine: StoreEngine, nar: bytes) -> None:
    """What a finished build calls (`builder/local.py`), and what failed one on dynhetz."""
    await engine.register_valid_paths([_info(nar)])


@pytest.mark.usefixtures("short_waits")
@pytest.mark.parametrize("write", [_adds, _registers_an_output])
async def test_a_registration_outlives_a_lock_timeout(tmp_path: Path, write: Any) -> None:  # noqa: ANN401 -- one of two
    nar = _tree(tmp_path / "src")
    async with _engine(tmp_path / "root") as engine:
        with (
            structlog.testing.capture_logs() as logs,
            _locked(engine.layout.db_path) as holder,
        ):
            async with anyio.create_task_group() as tg:
                tg.start_soon(write, engine, nar)
                with anyio.fail_after(10):
                    while sum(entry["event"] == "db_write_lock_timeout" for entry in logs) < 2:
                        await anyio.sleep(BUSY_S / 4)  # Polled: the log is the only sign of a timeout.
                assert not await engine.is_valid_path_uncached(str(PATH))
                holder.execute("ROLLBACK")

        assert await engine.is_valid_path_uncached(str(PATH))


@pytest.mark.usefixtures("short_waits")
async def test_a_registration_gives_up_in_the_end(
    db: LocalStoreDB, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setattr("pynixd_store.nix_tables._LOCK_PATIENCE_S", 0.0)
    with _locked(tmp_path / "db.sqlite"), pytest.raises(DatabaseBusy):
        await db.nix.invalidate_path(str(PATH))


@pytest.mark.usefixtures("short_waits")
async def test_the_reads_of_the_cold_tier_take_no_write_lock(db: LocalStoreDB, tmp_path: Path) -> None:
    with _locked(tmp_path / "db.sqlite"):
        assert await db.held_by.held({"cold"}, [str(PATH)]) == set()
        assert await db.held_by.uncovered({"cold"}) == []
        assert await db.held_by.uncovered_of({"cold"}, [str(PATH)]) == []
        assert await db.held_by.newest_row() == 0


async def test_a_sweep_with_nothing_old_does_not_read_the_table(db: LocalStoreDB, tmp_path: Path) -> None:
    """The rows it reads are bounded by the chunk, so the write lock is held for as long with a million young rows."""
    with closing(sqlite3.connect(tmp_path / "db.sqlite")) as conn, conn:
        columns = [
            row[1] for row in conn.execute(f"PRAGMA table_info({PLACEMENT_DECISION_TABLE})") if row[3] and not row[5]
        ]
        values = ", ".join("1000" if name == "decidedAtMs" else "'1'" for name in columns)
        conn.execute(
            f"WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 20000) "
            f"INSERT INTO {PLACEMENT_DECISION_TABLE} ({', '.join(columns)}) SELECT {values} FROM n"
        )

    steps = 0

    def step() -> int:
        nonlocal steps
        steps += 1
        return 0

    async with sqlite_backend(db).acquire_conn() as pooled:
        await pooled.set_progress_handler(step, 100)
    assert await PlacementTables(db).sweep_chunk(cutoff_ms=1000, chunk=10) == 0
    # The whole table costs over 60000 instructions.
    assert steps * 100 < 5000
    assert await PlacementTables(db).sweep_chunk(cutoff_ms=1001, chunk=10) == 10


async def test_a_refill_of_a_covered_store_reads_new_rows_only() -> None:
    asked: list[int] = []

    class HeldBy:
        """Every path is covered, and one more is registered before each fill."""

        def __init__(self) -> None:
            self.newest = 100

        async def newest_row(self) -> int:
            self.newest += 1
            return self.newest

        async def uncovered(self, _stores: set[str], after: int) -> list[tuple[int, str]]:
            asked.append(after)
            return []

    held_by = HeldBy()
    tier = SimpleNamespace(
        cold=SimpleNamespace(store_id="cold"), keys={"cold"}, _db=lambda: SimpleNamespace(held_by=held_by)
    )
    uploader = ColdUploader(cast("ColdTier", cast("Any", tier)), workers=0, poll=60.0)
    for _ in range(4):
        await uploader.refill()

    # One fill behind: a row with a smaller id can commit after the newest one.
    assert asked == [0, 0, 101, 102]


@pytest.mark.parametrize(("mode", "number"), [("NORMAL", 1), ("OFF", 0)])
async def test_each_writer_takes_the_wal_settings_of_nix(db: LocalStoreDB, mode: str, number: int) -> None:
    db.synchronous = mode
    async with db.connection() as pooled:
        assert await pooled.fetchone("PRAGMA wal_autocheckpoint") == (40000,)
        assert await pooled.fetchone("PRAGMA synchronous") == (number,)
    with db.sync_session(write=True) as own:
        assert own.fetchone("PRAGMA wal_autocheckpoint") == (40000,)
        assert own.fetchone("PRAGMA synchronous") == (number,)
