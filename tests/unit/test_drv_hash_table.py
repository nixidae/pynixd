"""The proved hashes of derivations in the store database, on both engines. nixidae/nixidae#2371."""

from __future__ import annotations

import hashlib
import json
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, Any, NoReturn

import anyio
import psycopg
import pytest

from nix_daemon_protocol.ids import StoreId
from nix_daemon_protocol.store_path import StorePath
from pynixd.config import LocalSocketStoreSpec
from pynixd.store import local_store_for
from pynixd_store import drv_hash, drv_hash_table, drv_walk
from pynixd_store.database import DatabaseError
from pynixd_store.db_migrations import DRV_HASH_TABLE
from pynixd_store.drv_hash import Known, deferred_memo, hashes_memo
from pynixd_store.drv_parser import ChildMapNode, Derivation, load_drv_file, parse_drv, read_drv_file
from pynixd_store.register import Registration
from pynixd_store.store_path import DrvOutput
from tests._conftest.engines import postgres_store
from tests.unit.test_drv_hash import BASE_PATH, BASE_TEXT, TOP_TEXT
from tests.unit.test_drv_hash_remembered import FOD_TEXT, _add
from tests.unit.test_drv_walk import FIXED, FLOATING, KNOWN, _drv, _Store
from tests.unit.test_import_off_loop import _engine

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Iterable
    from contextlib import AbstractAsyncContextManager
    from pathlib import Path

    from pynixd_store.database import Session
    from pynixd_store.local_store_db import LocalStoreDB
    from pynixd_store.store_layout import StoreLayout

pytestmark = pytest.mark.anyio

ODD = ['quo"te', "line\nend", "nul\0", "\udcff", "comma,"]


@pytest.fixture(autouse=True)
def _own_memos(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(drv_hash, "HASHES", hashes_memo())
    monkeypatch.setattr(drv_hash, "DEFERRED", deferred_memo())
    monkeypatch.setattr(drv_hash_table, "STATS", drv_hash_table.DrvHashTableStats())


def _path(number: int) -> str:
    return f"/nix/store/{number:032d}-d.drv"


async def _valid(db: LocalStoreDB, numbers: Iterable[int]) -> list[str]:
    paths = [_path(number) for number in numbers]
    await _register(db, paths)
    return paths


async def _register(db: LocalStoreDB, paths: Iterable[str]) -> None:
    await db.nix.register_valid_paths(
        [
            Registration(
                path=path,
                nar_hash=bytes(32),
                registration_time=1,
                deriver=None,
                nar_size=1,
                ultimate=False,
                sigs=(),
                ca=None,
                references=frozenset(),
                derivation_outputs={},
            )
            for path in paths
        ]
    )


def _keep(paths: Iterable[str], *names: str, digest: str = "ab" * 32, deferred: bool = False) -> None:
    for path in paths:
        drv_hash.HASHES.put(path, tuple(text for name in names or ("out",) for text in (name, digest)))
        drv_hash.DEFERRED.put(path, deferred)


async def _rows(db: LocalStoreDB) -> dict[str, tuple[Any, ...]]:
    rows = await db.fetchall(
        f"SELECT COALESCE(v.path, 'gone'), h.version, h.deferred, h.hash, h.outputs FROM {DRV_HASH_TABLE} h"
        " LEFT JOIN ValidPaths v ON v.id = h.drvId"
    )
    return {
        str(path): (version, bool(deferred), bytes(digest), outputs)
        for path, version, deferred, digest, outputs in rows
    }


async def test_a_noted_path_gets_its_row(store_db: LocalStoreDB) -> None:
    (one, two) = await _valid(store_db, range(2))
    _keep([one], "out", "dev")
    _keep([two], digest="cd" * 32, deferred=True)
    store_db.drv_hashes.note([one, two])
    await store_db.drv_hashes.write()
    assert await _rows(store_db) == {
        one: (drv_hash.VERSION, False, bytes.fromhex("ab" * 32), '["out", "dev"]'),
        two: (drv_hash.VERSION, True, bytes.fromhex("cd" * 32), '["out"]'),
    }
    assert drv_hash_table.STATS.written == 2


async def test_what_has_no_answer_no_path_or_two_hashes_gets_none(store_db: LocalStoreDB) -> None:
    unknown, half, two_hashes, fine = await _valid(store_db, range(4))
    gone = _path(9)
    _keep([gone, fine])
    drv_hash.HASHES.put(half, ("out", "ab" * 32))
    drv_hash.HASHES.put(two_hashes, ("a", "ab" * 32, "b", "cd" * 32))
    drv_hash.DEFERRED.put(two_hashes, False)
    store_db.drv_hashes.note([unknown, half, two_hashes, gone, fine])
    await store_db.drv_hashes.write()
    assert set(await _rows(store_db)) == {fine}
    assert not store_db.drv_hashes._pending


async def test_the_database_takes_each_output_name(store_db: LocalStoreDB) -> None:
    (path,) = await _valid(store_db, [1])
    _keep([path], *ODD)
    store_db.drv_hashes.note([path])
    await store_db.drv_hashes.write()
    assert json.loads((await _rows(store_db))[path][3]) == ODD


async def test_a_row_of_another_version_is_replaced_and_one_of_this_version_is_left(
    store_db: LocalStoreDB, monkeypatch: pytest.MonkeyPatch
) -> None:
    (path,) = await _valid(store_db, [1])
    for version, digest, expected in ((7, "ab" * 32, "ab"), (7, "cd" * 32, "ab"), (6, "cd" * 32, "cd")):
        monkeypatch.setattr(drv_hash, "VERSION", version)
        _keep([path], digest=digest)
        store_db.drv_hashes.note([path])
        await store_db.drv_hashes.write()
        assert (await _rows(store_db))[path][:3] == (version, False, bytes.fromhex(expected * 32))
        assert not store_db.drv_hashes._pending


async def test_a_round_that_only_reads_has_an_end_too(store_db: LocalStoreDB, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(drv_hash_table, "_ASKED", 10)
    paths = await _valid(store_db, range(30))
    _keep(paths)
    store_db.drv_hashes.note(paths)
    await store_db.drv_hashes.write(10.0)
    store_db.drv_hashes.note(paths)
    await store_db.drv_hashes.write(0.0)
    assert len(store_db.drv_hashes._pending) == 20


async def test_a_round_has_a_most_and_the_next_ones_write_the_rest(
    store_db: LocalStoreDB, monkeypatch: pytest.MonkeyPatch
) -> None:
    """In the order of the ids, so that a transaction changes few pages."""
    monkeypatch.setattr(drv_hash_table, "_ASKED", 30)
    monkeypatch.setattr(drv_hash_table, "_WRITTEN", 10)
    paths = await _valid(store_db, range(95))
    _keep(paths)
    store_db.drv_hashes.note(paths)
    for written in range(10, 105, 10):
        await store_db.drv_hashes.write(0.0)
        assert set(await _rows(store_db)) == set(paths[:written])
    assert not store_db.drv_hashes._pending


async def test_a_write_that_fails_keeps_what_it_did_not_write(
    store_db: LocalStoreDB, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(drv_hash_table, "_WRITTEN", 10)
    paths = await _valid(store_db, range(45))
    _keep(paths)
    store_db.drv_hashes.note(paths)
    opened, real = 0, store_db.transaction

    def third_fails(name: str | None = None, until: float | None = None) -> AbstractAsyncContextManager[Session]:
        nonlocal opened
        opened += 1
        if opened == 3:
            raise DatabaseError("full")
        return real(name, until)

    with monkeypatch.context() as patch:
        patch.setattr(store_db, "transaction", third_fails)
        await store_db.drv_hashes.write()
    assert len(await _rows(store_db)) == 20
    assert len(store_db.drv_hashes._pending) == 25
    assert drv_hash_table.STATS.failed == 1
    await store_db.drv_hashes.write()
    assert set(await _rows(store_db)) == set(paths)


async def test_the_set_has_a_most(store_db: LocalStoreDB, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(drv_hash_table, "_MOST_PENDING", 5)
    for start in (0, 3, 10):
        store_db.drv_hashes.note(_path(number) for number in range(start, start + 4))
    assert len(store_db.drv_hashes._pending) == 5


async def test_a_store_that_cannot_write_notes_nothing(store_db: LocalStoreDB) -> None:
    store_db.read_only = True
    store_db.drv_hashes.note([_path(1)])
    assert not store_db.drv_hashes._pending


async def test_the_row_of_a_deleted_path_goes(store_db: LocalStoreDB) -> None:
    paths = await _valid(store_db, range(250))
    _keep(paths)
    store_db.drv_hashes.note(paths)
    await store_db.drv_hashes.write()
    async with store_db.transaction() as session:
        await session.executemany(
            "DELETE FROM ValidPaths WHERE path = " + ("?" if store_db.db_path else "%s"),
            [(path,) for path in paths[1:]],
        )
    removed = await store_db.prune_drv_hashes()
    assert removed == (249 if store_db.db_path else 0), "PostgreSQL drops them with the path"
    assert set(await _rows(store_db)) == {paths[0]}


# --- The read ---

READERS = pytest.mark.parametrize("reader", ["walk", "one after the other"])


class _Closure:
    """``base``, ``fetched`` and ``floating`` at the bottom, two layers of two above them, all valid in *db*."""

    def __init__(self, db: LocalStoreDB, root: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        self.db, self.store, self.reads = db, _Store(root), list[str]()
        base = self.store.add("base")
        fetched = self.store.add("fetched", base, output=FIXED)
        self.floating = self.store.add("floating", base, output=FLOATING)
        self.low = [self.store.add("a", base, fetched), self.store.add("b", base, fetched)]
        self.high = [self.store.add("c", *self.low), self.store.add("d", *self.low)]
        self.paths = [base, fetched, self.floating, *self.low, *self.high]
        self.top = _drv("top", *self.high)

        def walked(path: str, layout: StoreLayout) -> Derivation | None:
            self.reads.append(path)
            return load_drv_file(path, layout)

        self._monkeypatch = monkeypatch
        monkeypatch.setattr(drv_walk, "load_drv_file", walked)

    def new_process(self) -> None:
        self._monkeypatch.setattr(drv_hash, "HASHES", hashes_memo())
        self._monkeypatch.setattr(drv_hash, "DEFERRED", deferred_memo())
        self.reads.clear()

    async def ask(self, top: Derivation, reader: str) -> tuple[bool, dict[str, str] | None, Known]:
        """What a registration asks of *top*."""

        async def read(path: str) -> Derivation | None:
            self.reads.append(path)
            return await read_drv_file(path, self.store.layout)

        known = Known(self.db.drv_hashes)
        if reader == "walk":
            await drv_walk.fill(top, self.store.layout, known)
        deferred = await drv_hash.has_deferred_input(top, read, known=known)
        return deferred.value, await drv_hash.output_hashes(top, read, known=known), known


@pytest.fixture
async def closure(store_db: LocalStoreDB, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> _Closure:
    made = _Closure(store_db, tmp_path / "store", monkeypatch)
    await _register(store_db, made.paths)
    return made


@READERS
async def test_a_second_process_reads_no_file(closure: _Closure, reader: str) -> None:
    for top in (closure.top, _drv("other", closure.floating, *closure.low)):
        closure.new_process()
        deferred, hashes, known = await closure.ask(top, reader)
        assert closure.reads
        closure.db.drv_hashes.note(known.paths())
        await closure.db.drv_hashes.write()

        closure.new_process()
        assert (await closure.ask(top, reader))[:2] == (deferred, hashes)
        assert closure.reads == []
    assert drv_hash_table.STATS.failed == 0


@READERS
async def test_a_memory_with_no_room_reads_no_file_that_a_row_answers(closure: _Closure, reader: str) -> None:
    _deferred, hashes, known = await closure.ask(closure.top, reader)
    closure.db.drv_hashes.note(known.paths())
    await closure.db.drv_hashes.write()
    closure.new_process()
    drv_hash.configure_memos(max_bytes=0, idle_seconds=60)
    assert (await closure.ask(closure.top, reader))[1] == hashes
    assert closure.reads == []


@READERS
async def test_only_what_has_no_row_is_read(closure: _Closure, reader: str) -> None:
    _deferred, hashes, known = await closure.ask(closure.top, reader)
    closure.db.drv_hashes.note(path for path in known.paths() if path != closure.high[0])
    await closure.db.drv_hashes.write()
    closure.new_process()
    assert (await closure.ask(closure.top, reader))[1] == hashes
    assert set(closure.reads) == {closure.high[0]}


@READERS
async def test_a_row_answers_for_a_damaged_and_a_missing_file(closure: _Closure, reader: str) -> None:
    """The deviation: the path's name says which text it stands for, so no file is needed. The build finds the damage."""
    _deferred, hashes, known = await closure.ask(closure.top, reader)
    closure.db.drv_hashes.note(known.paths())
    await closure.db.drv_hashes.write()
    closure.store.file(closure.high[0]).write_text("damaged")
    closure.store.file(closure.high[1]).unlink()
    closure.new_process()
    assert (await closure.ask(closure.top, reader))[1] == hashes


@READERS
async def test_a_row_of_another_version_is_not_read(
    closure: _Closure, reader: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    known = (await closure.ask(closure.top, reader))[2]
    closure.db.drv_hashes.note(known.paths())
    await closure.db.drv_hashes.write()
    closure.new_process()
    monkeypatch.setattr(drv_hash, "VERSION", drv_hash.VERSION + 1)
    await closure.ask(closure.top, reader)
    assert set(closure.high) <= set(closure.reads)


@READERS
async def test_a_database_that_fails_costs_one_question_a_minute(
    closure: _Closure, reader: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    asked = 0

    def refuse(*_: object, **_kwargs: object) -> NoReturn:
        nonlocal asked
        asked += 1
        raise DatabaseError("gone")

    with monkeypatch.context() as patch:
        patch.setattr(closure.db, "connection", refuse)
        patch.setattr(closure.db, "sync_session", refuse)
        for _add in range(10):
            closure.new_process()
            assert (await closure.ask(closure.top, reader))[1] is not None
        assert asked == drv_hash_table.STATS.failed == 1
        patch.setattr(drv_hash_table, "_PAUSE_S", 0.0)
        closure.db.drv_hashes._asks_again = 0.0
        closure.new_process()
        await closure.ask(closure.top, reader)
        assert asked > 1


def _silent(closure: _Closure, monkeypatch: pytest.MonkeyPatch) -> None:
    """A PostgreSQL server that takes the question and never answers."""

    class Silent:
        sql = closure.db.sql

        async def fetchall(self, *_: object) -> NoReturn:
            await anyio.sleep_forever()
            raise AssertionError

    @asynccontextmanager
    async def connection() -> AsyncIterator[Silent]:
        yield Silent()

    monkeypatch.setattr(closure.db, "connection", connection)


async def test_a_question_that_is_not_answered_ends(closure: _Closure, monkeypatch: pytest.MonkeyPatch) -> None:
    _silent(closure, monkeypatch)
    monkeypatch.setattr(drv_hash_table, "QUESTION_S", 0.05)
    assert (await closure.ask(closure.top, "one after the other"))[1] is not None
    assert not closure.db.drv_hashes.asks


@pytest.mark.parametrize("outputs", ["null", "5", "{}", "[]", "[1]", "not json"])
async def test_a_damaged_row_is_no_answer(closure: _Closure, outputs: str) -> None:
    known = (await closure.ask(closure.top, "walk"))[2]
    closure.db.drv_hashes.note(known.paths())
    await closure.db.drv_hashes.write()
    async with closure.db.transaction() as session:
        await session.execute(f"UPDATE {DRV_HASH_TABLE} SET outputs = '{outputs}'")
    assert await closure.db.drv_hashes.ask(closure.paths) == {}


async def test_ten_questions_at_once_that_are_not_answered_end_together(
    closure: _Closure, monkeypatch: pytest.MonkeyPatch
) -> None:
    _silent(closure, monkeypatch)
    monkeypatch.setattr(drv_hash_table, "QUESTION_S", 0.2)
    async with anyio.create_task_group() as group:
        for _add in range(10):
            group.start_soon(closure.db.drv_hashes.ask, closure.paths)
    assert drv_hash_table.STATS.failed == 10
    assert not closure.db.drv_hashes.asks


async def test_a_caller_that_leaves_during_a_question_keeps_no_connection(closure: _Closure) -> None:
    for _time in range(30):
        with anyio.move_on_after(0):
            await closure.db.drv_hashes.ask(closure.paths)
        async with anyio.create_task_group() as group:
            group.start_soon(closure.db.drv_hashes.ask, closure.paths)
            await anyio.lowlevel.checkpoint()
            group.cancel_scope.cancel()
    assert closure.db.drv_hashes.asks, "a caller that leaves is no failure of the database"
    if closure.db.slots is not None:
        assert closure.db.slots.in_use == 0
    assert await closure.db.drv_hashes.ask(closure.paths) == {}
    assert drv_hash_table.STATS.failed == 0


async def test_a_clean_stop_writes_all(store_db: LocalStoreDB, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(drv_hash_table, "_WRITTEN", 10)
    paths = await _valid(store_db, range(95))
    _keep(paths)
    store_db.drv_hashes.note(paths)
    await store_db.drv_hashes.write(0.0)
    assert len(await _rows(store_db)) == 10
    written: list[int] = []
    real = store_db.close_db_pool

    async def counted() -> None:
        written.append(len(await _rows(store_db)))
        await real()

    with monkeypatch.context() as patch:
        patch.setattr(store_db, "close_db_pool", counted)
        await store_db.close()
    assert written == [95]


async def test_the_flush_loop_writes_with_no_reference_to_write(store_db: LocalStoreDB) -> None:
    paths = await _valid(store_db, range(3))
    _keep(paths)
    store_db.reference_flush_interval = 0.01
    ended = anyio.Event()
    async with anyio.create_task_group() as group:
        group.start_soon(store_db.flush_loop, ended)
        store_db.drv_hashes.note(paths)
        with anyio.fail_after(10):
            while store_db.drv_hashes._pending:  # noqa: ASYNC110 -- the set tells nobody
                await anyio.sleep(0.01)
        group.cancel_scope.cancel()
    assert set(await _rows(store_db)) == set(paths)


async def test_a_path_that_is_deleted_during_the_write_refuses_no_other_row(
    postgres_conninfo: str,
) -> None:
    db = postgres_store(postgres_conninfo)
    await db.backend.probe()
    db.schema = await db.backend.migrate()
    try:
        paths = await _valid(db, range(20))
        _keep(paths)
        db.drv_hashes.note(paths)
        async with (
            await psycopg.AsyncConnection.connect(postgres_conninfo) as other,
            anyio.create_task_group() as group,
        ):
            await other.execute("DELETE FROM ValidPaths WHERE path = %s", (paths[7],))
            group.start_soon(db.drv_hashes.write, drv_hash_table.ROUND_S)
            with anyio.fail_after(10):
                while not await db.fetchall("SELECT 1 FROM pg_locks WHERE NOT granted"):  # noqa: ASYNC110 -- the server tells nobody
                    await anyio.sleep(0.02)
            await other.commit()
        assert set(await _rows(db)) == set(paths) - {paths[7]}
        assert drv_hash_table.STATS.failed == 0
    finally:
        await db.close_db_pool()


async def test_postgresql_refuses_a_slow_statement_of_a_thread(postgres_conninfo: str) -> None:
    db = postgres_store(postgres_conninfo)
    with db.sync_session(answers_within_s=0.2) as session, pytest.raises(DatabaseError, match="statement timeout"):
        session.fetchall("SELECT pg_sleep(5)")


async def test_an_added_derivation_is_known_to_the_next_process(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with _engine(tmp_path / "root") as engine:
        await _add(engine, "drv-hash-base.drv", BASE_TEXT)
        await engine.db.drv_hashes.write()
        assert set(await _rows(engine.db)) == {BASE_PATH}
        monkeypatch.setattr(drv_hash, "HASHES", hashes_memo())
        monkeypatch.setattr(drv_hash, "DEFERRED", deferred_memo())

        def refuse(path: str, _layout: StoreLayout) -> NoReturn:
            pytest.fail(f"read {path}")

        monkeypatch.setattr(drv_walk, "load_drv_file", refuse)
        await _add(engine, "same-fod.drv", FOD_TEXT)
        top = await _add(engine, "drv-hash-top.drv", TOP_TEXT, frozenset({BASE_PATH}))
        await engine.db.drv_hashes.write()
        assert top in await _rows(engine.db)


async def test_an_add_writes_the_rows_that_its_inputs_lack(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """As after an upgrade: the inputs are older than the table."""
    async with _engine(tmp_path / "root") as engine:
        await _add(engine, "drv-hash-base.drv", BASE_TEXT)
        await _add(engine, "same-fod.drv", FOD_TEXT)
        engine.db.drv_hashes._pending.clear()
        monkeypatch.setattr(drv_hash, "HASHES", hashes_memo())
        monkeypatch.setattr(drv_hash, "DEFERRED", deferred_memo())
        top = await _add(engine, "drv-hash-top.drv", TOP_TEXT, frozenset({BASE_PATH}))
        await engine.db.drv_hashes.write()
        assert {BASE_PATH, top} <= set(await _rows(engine.db))


async def test_a_build_with_no_add_asks_in_the_walk_and_writes_the_rows(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The derivations are valid already, so the client adds none, and the goals ask the store for the hashes."""
    root = tmp_path / "root"
    async with _engine(root) as engine:
        await _add(engine, "drv-hash-base.drv", BASE_TEXT)
        await _add(engine, "same-fod.drv", FOD_TEXT)
        await _add(engine, "drv-hash-top.drv", TOP_TEXT, frozenset({BASE_PATH}))
        store = local_store_for(LocalSocketStoreSpec(store_id=StoreId("local"), store_path=root))
        store.engine.db = engine.db
        engine.db.drv_hashes._pending.clear()

        async def refuse(path: StorePath | str) -> NoReturn:
            pytest.fail(f"read {path} outside the walk")

        monkeypatch.setattr(store, "read_derivation", refuse)
        answers = []
        for _process in range(2):
            monkeypatch.setattr(drv_hash, "HASHES", hashes_memo())
            monkeypatch.setattr(drv_hash, "DEFERRED", deferred_memo())
            answers.append(await store.output_hashes(parse_drv(TOP_TEXT)))
            await engine.db.drv_hashes.write()
            assert BASE_PATH in await _rows(engine.db)
            monkeypatch.setattr(drv_walk, "load_drv_file", lambda path, _layout: pytest.fail(f"read {path}"))
        assert answers[0] == answers[1] is not None


async def test_a_text_that_is_not_its_paths_gets_no_row(closure: _Closure) -> None:
    other = closure.high[0]
    closure.store.file(other).write_text(_drv("c", closure.floating).serialize())
    known = (await closure.ask(closure.top, "walk"))[2]
    assert other in known.paths()
    closure.db.drv_hashes.note(known.paths())
    await closure.db.drv_hashes.write()
    rows = set(await _rows(closure.db))
    assert other not in rows
    assert closure.high[1] in rows


async def test_the_answers_of_this_version(closure: _Closure) -> None:
    """A change here needs a new :data:`drv_hash.VERSION`: the store database keeps these answers.

    Fixed, floating, input-addressed, dynamic and with two outputs, and one above each kind that is deferred.
    """
    store = closure.store
    two = _drv("two", *closure.low)
    two.outputs.insert(0, DrvOutput(hash_algo="", hash_value="", output_name="dev", path=KNOWN.path))
    two_path = store.write("two", two)
    dynamic = _drv("dynamic")
    dynamic.is_dynamic = True
    dynamic.dynamic_input_drvs = {
        StorePath(path=closure.low[0]): ChildMapNode(
            outputs=[], children={"out": ChildMapNode(outputs=["out"], children={})}
        )
    }
    above = [store.add("above-dev", two_path, names=("dev", "out")), store.add("above-floating", closure.floating)]
    above.append(store.add("above-dynamic", store.write("dynamic", dynamic)))
    known = (await closure.ask(_drv("top", *closure.high, *above), "walk"))[2]
    answers = {path: (known.hashes[path].value, known.deferred[path].value) for path in sorted(known.paths())}
    assert len(answers) == len(closure.paths) + 5
    assert sum(deferred for _hashes, deferred in answers.values()) == 4
    digest = hashlib.sha256(json.dumps(answers).encode()).hexdigest()
    assert (drv_hash.VERSION, digest) == (1, "bf5c53b2c85ae9cecade0f65557b7142076f38b89b478267efcea7ec72974916")
