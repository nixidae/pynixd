"""The time of the use of paths is written each second or at the thousandth path, and no use is lost (nixidae/nixidae#2497).

`test_path_access.py` has what a used path brings with it, and what the collector reads.
"""

from __future__ import annotations

import time
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING

import anyio
import pytest

from pynixd_store import path_use, register
from pynixd_store.background import Background
from pynixd_store.database import DatabaseError
from tests._conftest.engines import access_times, write_path_use

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Callable

    from pynixd_store.database import Row, Session, Write
    from pynixd_store.local_store_db import LocalStoreDB
    from pynixd_store.path_use import MarkKind

pytestmark = pytest.mark.anyio


async def _valid(db: LocalStoreDB, count: int) -> list[str]:
    paths = [f"/nix/store/{number:032}-p" for number in range(count)]
    await db.nix.register_valid_paths(
        [
            register.Registration(
                path=path,
                nar_hash=bytes([0x11]) * 32,
                registration_time=1_700_000_000,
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
    return paths


class Rounds:
    """When each round began, and with how many paths."""

    def __init__(self, db: LocalStoreDB, monkeypatch: pytest.MonkeyPatch) -> None:
        self.seen: list[tuple[float, int]] = []
        self.reads_s = 0.0
        self._real = db.path_use._outdated
        monkeypatch.setattr(db.path_use, "_outdated", self._outdated)

    async def _outdated(self, session: Session, seeds: dict[MarkKind, set[str]]) -> list[Row]:
        self.seen.append((time.monotonic(), sum(map(len, seeds.values()))))
        await anyio.sleep(self.reads_s)
        return await self._real(session, seeds)


@pytest.fixture
def rounds(store_db: LocalStoreDB, monkeypatch: pytest.MonkeyPatch) -> Rounds:
    return Rounds(store_db, monkeypatch)


@asynccontextmanager
async def _running(db: LocalStoreDB) -> AsyncIterator[None]:
    async with anyio.create_task_group() as tg:
        tg.start_soon(db.path_use.run)
        tg.start_soon(db.soon.run)
        yield
        tg.cancel_scope.cancel()


async def _all_written(db: LocalStoreDB) -> None:
    with anyio.fail_after(20):
        while db.path_use.waiting:  # noqa: ASYNC110 -- the sets tell nobody
            await anyio.sleep(0.005)


async def test_the_last_of_many_paths_does_not_wait_for_the_second(
    store_db: LocalStoreDB, rounds: Rounds, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(path_use, "_EVERY_S", 0.5)
    monkeypatch.setattr(path_use, "_MANY", 100)
    monkeypatch.setattr(path_use, "_REST", 0)
    paths = await _valid(store_db, 199)
    async with _running(store_db):
        await anyio.sleep(0.6)
        assert rounds.seen == [], "no used path, no round"

        asked = time.monotonic()
        store_db.mark_paths(paths[:60])
        store_db.mark_paths(paths[60:99], kind="build")
        await _all_written(store_db)
        ((began, count),) = rounds.seen
        assert count == 99
        assert began - asked >= 0.45

        monkeypatch.setattr(path_use, "_EVERY_S", 60.0)
        store_db.mark_paths(paths[99:198])
        await anyio.sleep(0.1)
        assert len(rounds.seen) == 1
        store_db.mark_path(paths[198])
        await _all_written(store_db)
    assert [count for _, count in rounds.seen] == [99, 100]
    assert (await access_times(store_db)).keys() == set(paths)


async def test_a_long_read_is_followed_by_a_rest(
    store_db: LocalStoreDB, rounds: Rounds, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(path_use, "_EVERY_S", 0.0)
    rounds.reads_s = 0.1
    (path, late) = await _valid(store_db, 2)
    async with _running(store_db):
        store_db.mark_path(path)
        await _all_written(store_db)
        store_db.mark_path(late)
        await _all_written(store_db)
    (first, _), (second, _) = rounds.seen
    assert second - first >= 1.0


async def test_a_path_used_during_a_round_waits_for_the_next(
    store_db: LocalStoreDB, rounds: Rounds, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(path_use, "_EVERY_S", 0.0)
    monkeypatch.setattr(path_use, "_REST", 0)
    rounds.reads_s = 0.1
    (path, late) = await _valid(store_db, 2)
    async with _running(store_db):
        store_db.mark_path(path)
        with anyio.fail_after(10):
            while not rounds.seen:  # noqa: ASYNC110 -- as above
                await anyio.sleep(0.005)
        store_db.mark_path(late)
        await _all_written(store_db)
    assert [count for _, count in rounds.seen] == [1, 1]
    assert (await access_times(store_db)).keys() == {path, late}


async def test_a_path_used_again_during_a_round_is_not_forgotten(
    store_db: LocalStoreDB, rounds: Rounds, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A client names a path, adds it, and names it again: the first round found no row for it."""
    monkeypatch.setattr(path_use, "_EVERY_S", 0.0)
    known = await _valid(store_db, 1)
    late = f"/nix/store/{1:032}-p"
    real = store_db.soon.empty

    async def becomes_valid() -> None:
        monkeypatch.setattr(store_db.soon, "empty", real)
        await _valid(store_db, 2)
        store_db.mark_path(late)
        await real()

    monkeypatch.setattr(store_db.soon, "empty", becomes_valid)
    async with _running(store_db):
        store_db.mark_paths([*known, late])
        await _all_written(store_db)
    assert [count for _, count in rounds.seen] == [2, 1]
    assert (await access_times(store_db)).keys() == {*known, late}


async def test_the_paths_of_a_round_do_not_hurry_the_next(
    store_db: LocalStoreDB, rounds: Rounds, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(path_use, "_EVERY_S", 0.5)
    monkeypatch.setattr(path_use, "_MANY", 5)
    monkeypatch.setattr(path_use, "_REST", 0)
    rounds.reads_s = 0.1
    *many, late = await _valid(store_db, 6)
    async with _running(store_db):
        store_db.mark_paths(many)
        with anyio.fail_after(10):
            while not rounds.seen:  # noqa: ASYNC110 -- as above
                await anyio.sleep(0.005)
        store_db.mark_path(late)
        assert store_db.path_use.waiting == 6
        await _all_written(store_db)
    (first, _), (second, count) = rounds.seen
    assert count == 1
    assert second - first >= 0.5


async def test_many_paths_do_not_cut_the_rest_short(
    store_db: LocalStoreDB, rounds: Rounds, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Rounds that follow each other write each page of the table again and again."""
    monkeypatch.setattr(path_use, "_EVERY_S", 0.5)
    monkeypatch.setattr(path_use, "_MANY", 5)
    paths = await _valid(store_db, 10)
    async with _running(store_db):
        for used in (paths[:5], paths[5:]):
            store_db.mark_paths(used)
            await _all_written(store_db)
    (first, _), (second, count) = rounds.seen
    assert count == 5
    assert 0.5 <= second - first < 0.95, "after the rest they wait no more"


async def test_a_read_from_a_cold_disk_has_a_rest_with_a_limit(
    store_db: LocalStoreDB, rounds: Rounds, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(path_use, "_EVERY_S", 0.0)
    monkeypatch.setattr(path_use, "_REST", 1000)
    monkeypatch.setattr(path_use, "_REST_AT_MOST_S", 0.2)
    rounds.reads_s = 0.05
    path, late = await _valid(store_db, 2)
    async with _running(store_db):
        for used in (path, late):
            store_db.mark_path(used)
            await _all_written(store_db)
    assert len(rounds.seen) == 2


async def test_more_rows_than_the_queue_takes_are_all_written(
    store_db: LocalStoreDB, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(path_use, "_ROWS", 1)
    monkeypatch.setattr(path_use, "MOST", 7)
    monkeypatch.setattr("pynixd_store.soon_writes.MOST", 7)
    paths = await _valid(store_db, 40)
    async with _running(store_db):
        store_db.mark_paths(paths)
        await _all_written(store_db)
    assert store_db.soon.dropped == 0
    assert (await access_times(store_db)).keys() == set(paths)


async def test_a_statement_that_is_lost_keeps_all_paths_of_its_round(
    store_db: LocalStoreDB, rounds: Rounds, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An old time on a dependency deletes each path above it, however new that one is."""
    monkeypatch.setattr(path_use, "_EVERY_S", 0.0)
    monkeypatch.setattr(path_use, "_AFTER_FAILURE_S", 0.3)
    monkeypatch.setattr(path_use, "_ROWS", 1)
    paths = await _valid(store_db, 3)
    real, puts = store_db.soon.put, 0

    def loses_the_second(name: str, sql: str, params: object) -> None:
        nonlocal puts
        puts += 1
        real(name, "INSERT INTO nowhere VALUES (1)" if puts == 2 else sql, () if puts == 2 else params)  # type: ignore[arg-type]  # passed on as it came

    monkeypatch.setattr(store_db.soon, "put", loses_the_second)
    async with _running(store_db):
        store_db.mark_paths(paths)
        with anyio.fail_after(10):
            while not store_db.soon.dropped or store_db.soon.waiting:  # noqa: ASYNC110 -- as above
                await anyio.sleep(0.005)
        assert store_db.path_use.waiting == 3
        assert len(await access_times(store_db)) == 2
        await _all_written(store_db)
    (first, _), (second, count) = rounds.seen
    assert (count, puts) == (3, 4), "the next round writes only what is still too old"
    assert second - first >= 0.3
    assert (await access_times(store_db)).keys() == set(paths)


async def test_a_round_that_cannot_read_ends_nothing(store_db: LocalStoreDB, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(path_use, "_EVERY_S", 0.0)
    monkeypatch.setattr(path_use, "_AFTER_FAILURE_S", 0.05)
    paths = await _valid(store_db, 1)
    real = store_db.path_use._outdated
    failed = 0

    async def fails_twice(session: Session, seeds: dict[MarkKind, set[str]]) -> list[Row]:
        nonlocal failed
        if failed < 2:
            failed += 1
            await session.fetchall("SELECT * FROM nowhere")
        return await real(session, seeds)

    monkeypatch.setattr(store_db.path_use, "_outdated", fails_twice)
    async with _running(store_db):
        store_db.mark_paths(paths)
        await _all_written(store_db)
    assert failed == 2
    assert (await access_times(store_db)).keys() == set(paths)


async def test_the_close_writes_the_queue_and_then_the_paths(store_db: LocalStoreDB) -> None:
    """Without a loop, as for a database that never had one."""
    first, second = await _valid(store_db, 2)
    touch, codec = store_db.sql.path_access.touch, store_db.sql.codec
    store_db.execute_soon(touch, (codec.path_set([first]),))
    store_db.mark_path(second)
    await write_path_use(store_db)
    assert (store_db.soon.waiting, store_db.path_use.waiting) == (0, 0)
    assert (await access_times(store_db)).keys() == {first, second}


async def test_an_error_at_the_close_has_another_try(store_db: LocalStoreDB, monkeypatch: pytest.MonkeyPatch) -> None:
    """A server that started again ends each connection of the pool once, and after a close comes no round."""
    monkeypatch.setattr(path_use, "_LAST_RETRY_S", 0.01)
    paths = await _valid(store_db, 1)
    real, errors = store_db.run_write, 2

    async def fails[T](
        name: str, write: Write[T], until: float | None = None, committed: Callable[[T], None] | None = None
    ) -> T:
        nonlocal errors
        if errors:
            errors -= 1
            raise DatabaseError("terminating connection due to administrator command")
        return await real(name, write, until, committed)

    monkeypatch.setattr(store_db, "run_write", fails)
    store_db.mark_paths(paths)
    await write_path_use(store_db)
    assert (await access_times(store_db)).keys() == set(paths)


@pytest.mark.parametrize("where", ["reads", "writes"])
async def test_a_close_during_a_round_writes_all(
    store_db: LocalStoreDB, rounds: Rounds, monkeypatch: pytest.MonkeyPatch, where: str
) -> None:
    monkeypatch.setattr(path_use, "_EVERY_S", 0.0)
    monkeypatch.setattr(path_use, "_ROWS", 1)
    paths = await _valid(store_db, 20)
    written: set[str] = set()
    real_close, real_write = store_db.close_db_pool, store_db.run_write

    async def slow[T](
        name: str, write: Write[T], until: float | None = None, committed: Callable[[T], None] | None = None
    ) -> T:
        await anyio.sleep(0.02)
        return await real_write(name, write, until, committed)

    async def read_first() -> None:
        written.update(await access_times(store_db))
        await real_close()

    if where == "reads":
        rounds.reads_s = 0.2
    monkeypatch.setattr(store_db, "run_write", slow)
    background = Background("test")
    async with background.running():
        store_db.start(background)
        store_db.mark_paths(paths[:15])
        with anyio.fail_after(10):
            while not (rounds.seen if where == "reads" else store_db.soon.waiting):  # noqa: ASYNC110 -- as above
                await anyio.sleep(0.005)
        store_db.mark_paths(paths[15:])
        monkeypatch.setattr(store_db, "close_db_pool", read_first)
        await store_db.close()
        monkeypatch.setattr(store_db, "close_db_pool", real_close)
    assert written == set(paths)
    assert store_db.path_use.waiting == 0


async def test_a_database_that_does_not_take_the_times_collects_no_path(store_db: LocalStoreDB) -> None:
    store_db.read_only = True
    store_db.mark_path("/nix/store/" + "0" * 32 + "-p")
    assert store_db.path_use.waiting == 0
