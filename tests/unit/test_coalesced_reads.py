"""Many goals that ask the store database at once leave its connections to the clients (nixidae/nixidae#2281).

On dynhetz 1464 goal reads queued for eight connections, and a client's add of a valid path waited 6.5 s behind them.
"""

from __future__ import annotations

import asyncio
import random
import sqlite3
import time
from contextlib import closing
from types import SimpleNamespace
from typing import TYPE_CHECKING, cast

import anyio
import pytest

from nix_daemon_protocol.derived_path import DerivedPath
from nix_daemon_protocol.ids import StoreId
from pynixd.config import LocalSocketStoreSpec
from pynixd.goals.engine import GoalEngine
from pynixd.serde import BuildMode, BuildPathsRequest
from pynixd.serde.auth import Role
from pynixd.store.local_engine_store import LocalEngineStore
from pynixd_store import coalesce, sqlite_db
from pynixd_store.coalesce import CoalescedReads
from pynixd_store.database import DatabaseBusy
from tests._conftest.engines import sqlite_store
from tests._conftest.sqlite import sqlite_backend

if TYPE_CHECKING:
    from collections.abc import AsyncIterator
    from pathlib import Path

    from pynixd.context import PynixdContext
    from pynixd_store.local_store_db import LocalStoreDB

pytestmark = pytest.mark.anyio

GOALS = 500


@pytest.fixture
async def db(tmp_path: Path) -> AsyncIterator[LocalStoreDB]:
    store = sqlite_store(tmp_path)
    await store.backend.probe()
    yield store
    await store.close_db_pool()


def _paths() -> list[str]:
    return [f"/nix/store/{n:032d}-valid" for n in range(GOALS)]


async def test_a_client_never_waits_behind_the_reads_of_many_goals(db: LocalStoreDB, tmp_path: Path) -> None:
    with closing(sqlite3.connect(tmp_path / "db.sqlite")) as conn, conn:
        conn.executemany(
            "INSERT INTO ValidPaths (path, hash, registrationTime, narSize) VALUES (?, 'sha256:0', 1, 1)",
            [(path,) for path in _paths()],
        )
    store = LocalEngineStore(LocalSocketStoreSpec(store_id=StoreId("local"), store_path=tmp_path))
    store.engine.db = db
    ctx = cast("PynixdContext", SimpleNamespace(local_store=store, scheduler=None, stores={}))
    request = BuildPathsRequest(derived_paths=[DerivedPath(path) for path in _paths()], build_mode=BuildMode.NORMAL)
    slots = sqlite_backend(db).slots
    built = anyio.Event()
    client_reads = 0

    async def build() -> None:
        await GoalEngine(ctx, Role.ADMIN).build_paths(request)
        built.set()

    async with anyio.create_task_group() as tg:
        tg.start_soon(build)
        # The two reads of an add of a valid path (`EngineWrites.add_to_store_from_dump`), as long as the goals run.
        while not built.is_set():
            assert await store.engine.is_valid_path_uncached(_paths()[0])
            assert await db.fetchone("SELECT 1 FROM ValidPaths WHERE path = ?", (_paths()[1],)) is not None
            client_reads += 1

    assert client_reads > 0
    assert slots.waits == 0, "a read found every connection taken"


async def test_the_realisations_of_many_goals_leave_the_connections_free(db: LocalStoreDB) -> None:
    for name in ("out", "dev"):
        await db.nix.register_drv_output("1.drv", name, f"/nix/store/{'1' * 32}-{name}", [], by_path=True)
    answers: dict[tuple[str, str], str | None] = {}

    async def ask(drv: str, output: str) -> None:
        found = await db.nix.realisation(drv, output, by_path=True)
        answers[drv, output] = None if found is None else str(found[0])

    async with anyio.create_task_group() as tg:
        for n in range(GOALS):
            for output in ("out", "dev", "doc"):
                tg.start_soon(ask, f"{n}.drv", output)

    assert len(answers) == 3 * GOALS
    assert {key: path for key, path in answers.items() if path is not None} == {
        ("1.drv", "out"): f"/nix/store/{'1' * 32}-out",
        ("1.drv", "dev"): f"/nix/store/{'1' * 32}-dev",
    }
    assert sqlite_backend(db).slots.waits == 0


class Reads:
    """A read of many keys that ends when the test says so."""

    def __init__(self) -> None:
        self.begun: list[list[str]] = []
        self.let_go = anyio.Semaphore(0)
        self.error: Exception | None = None

    async def __call__(self, keys: list[str]) -> dict[str, str]:
        self.begun.append(keys)
        await self.let_go.acquire()
        if self.error is not None:
            raise self.error
        return {key: key.upper() for key in keys if key != "absent"}


async def test_a_lookup_never_joins_a_read_that_began_before_it() -> None:
    """A goal roots its path and then asks whether it is valid: an answer from before the root is the wrong one."""
    reads = Reads()
    lookups = CoalescedReads(reads)
    answers: dict[str, str | None] = {}

    async def ask(key: str) -> None:
        answers[key] = await lookups.get(key)

    async with anyio.create_task_group() as tg:
        tg.start_soon(ask, "a")
        await anyio.wait_all_tasks_blocked()
        for key in ("b", "absent", "c"):
            tg.start_soon(ask, key)
        # The key of the read that runs: it has to be read again.
        tg.start_soon(ask, "a")
        await anyio.wait_all_tasks_blocked()
        assert reads.begun == [["a"]]
        reads.let_go.release()
        await anyio.wait_all_tasks_blocked()
        assert reads.begun == [["a"], ["b", "absent", "c", "a"]]
        reads.let_go.release()

    assert answers == {"a": "A", "b": "B", "absent": None, "c": "C"}


@pytest.mark.parametrize("native", [False, True], ids=["scope", "task"])
@pytest.mark.parametrize("gone", ["reader", "next leader", "joined"])
async def test_a_cancelled_lookup_leaves_nobody_waiting(gone: str, native: bool) -> None:
    reads = Reads()
    lookups = CoalescedReads(reads)
    names = {"reader": "a", "next leader": "b", "joined": "c", "stays": "d"}
    scopes = {key: anyio.CancelScope() for key in names.values()}
    answers: dict[str, str | None] = {}

    async def ask(key: str) -> None:
        with scopes[key]:
            answers[key] = await lookups.get(key)

    tasks = {}
    with anyio.fail_after(30):
        for key in scopes:
            tasks[key] = asyncio.ensure_future(ask(key))  # noqa: TID251 -- `Task.cancel()` is the subject
            await anyio.wait_all_tasks_blocked()
        if native:
            tasks[names[gone]].cancel()
        else:
            scopes[names[gone]].cancel()
        for _ in range(4):
            reads.let_go.release()
        await asyncio.wait(tasks.values())
        assert all(answers[key] == key.upper() for key in scopes if key != names[gone])
        assert await lookups.get("e") == "E"


async def test_leaders_that_leave_in_mid_read_do_not_hold_up_who_stays() -> None:
    """A read that begins again for each leader that leaves would never answer the one that stays."""
    reads = Reads()
    lookups = CoalescedReads(reads)
    scopes = [anyio.CancelScope() for _ in range(5)]

    async def leaver(scope: anyio.CancelScope) -> None:
        with scope:
            await lookups.get("left")

    with anyio.fail_after(30):
        async with anyio.create_task_group() as tg:
            tg.start_soon(leaver, scopes[0])
            await anyio.wait_all_tasks_blocked()
            for scope in scopes[1:]:
                tg.start_soon(leaver, scope)
            tg.start_soon(lookups.get, "stays")
            await anyio.wait_all_tasks_blocked()
            for scope in scopes:
                scope.cancel()
                await anyio.wait_all_tasks_blocked()
            assert len(reads.begun) == 1
            for _ in range(2):
                reads.let_go.release()
    assert len(reads.begun) == 2


@pytest.mark.parametrize("waits_as", ["leader", "joined"])
async def test_a_read_that_never_ends_costs_the_others_their_patience(
    waits_as: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    reads = Reads()
    lookups = CoalescedReads(reads)
    with anyio.fail_after(30):
        async with anyio.create_task_group() as tg:
            tg.start_soon(lookups.get, "stuck")
            await anyio.wait_all_tasks_blocked()
            if waits_as == "joined":
                tg.start_soon(lookups.get, "leads")
                await anyio.wait_all_tasks_blocked()
            monkeypatch.setattr(coalesce, "_PATIENCE_S", 0.05)
            with pytest.raises(DatabaseBusy, match="did not end"):
                await lookups.get("late")
            for _ in range(2):
                reads.let_go.release()
        reads.let_go.release()
        assert await lookups.get("after") == "AFTER"


async def test_a_read_that_never_ends_is_cut(monkeypatch: pytest.MonkeyPatch) -> None:
    """Its caller cannot leave before: a shield is around the read."""
    reads = Reads()
    lookups = CoalescedReads(reads)
    monkeypatch.setattr(coalesce, "_PATIENCE_S", 0.05)
    with anyio.fail_after(30):
        with pytest.raises(DatabaseBusy, match="did not end"), anyio.CancelScope() as scope:
            scope.cancel()
            await lookups.get("stuck")
        reads.let_go.release()
        assert await lookups.get("after") == "AFTER"


async def test_a_leader_that_gives_up_takes_nobody_with_it(monkeypatch: pytest.MonkeyPatch) -> None:
    """A leader can be near its limit from the start, when it asked again. Who joins it then has all of its own."""
    reads = Reads()
    lookups = CoalescedReads(reads)
    answers: list[str | None] = []

    async def gives_up() -> None:
        with pytest.raises(DatabaseBusy):
            await lookups.get("leads")

    async def joins() -> None:
        answers.append(await lookups.get("joined"))

    with anyio.fail_after(30):
        async with anyio.create_task_group() as tg:
            tg.start_soon(lookups.get, "stuck")
            await anyio.wait_all_tasks_blocked()
            monkeypatch.setattr(coalesce, "_PATIENCE_S", 0.05)
            tg.start_soon(gives_up)
            await anyio.wait_all_tasks_blocked()
            monkeypatch.setattr(coalesce, "_PATIENCE_S", 60.0)
            tg.start_soon(joins)
            await anyio.sleep(0.1)
            assert not answers
            for _ in range(2):
                reads.let_go.release()
    assert answers == ["JOINED"]


async def test_a_full_pool_names_its_holders(db: LocalStoreDB, monkeypatch: pytest.MonkeyPatch) -> None:
    slots = sqlite_backend(db).slots
    taken = [await slots.acquire() for _ in range(slots.size)]
    monkeypatch.setattr(sqlite_db, "_READ_PATIENCE_S", 0.1)
    with anyio.fail_after(30), pytest.raises(DatabaseBusy, match="held by"):
        await db.nix.is_valid_path("/nix/store/x")
    for checkout in taken:
        slots.release(checkout)
    assert sqlite_db._READ_PATIENCE_S < coalesce._PATIENCE_S


class _NeedsTwo(Exception):
    """It cannot be copied: its arguments do not make it again."""

    def __init__(self, one: str, two: str) -> None:
        super().__init__(one + two)


@pytest.mark.parametrize("error", [OSError("disk"), _NeedsTwo("a", "b")], ids=["copied", "shared"])
async def test_an_error_is_never_its_own_cause(error: Exception) -> None:
    reads = Reads()
    lookups = CoalescedReads(reads)
    heard: list[Exception] = []

    async def ask(key: str) -> None:
        try:
            await lookups.get(key)
        except (OSError, _NeedsTwo) as caught:
            heard.append(caught)

    reads.error = error
    async with anyio.create_task_group() as tg:
        for key in ("a", "b", "c"):
            tg.start_soon(ask, key)
            await anyio.wait_all_tasks_blocked()
        for _ in range(2):
            reads.let_go.release()
    assert len(heard) == 3
    assert all(type(caught) is type(error) and caught.__cause__ is not caught for caught in heard)


@pytest.mark.parametrize("seed", range(20))
async def test_callers_that_leave_at_any_moment(seed: int) -> None:
    """Each caller has an answer from after its question, the error of its read, or its own cancellation."""
    rng = random.Random(seed)
    wrong: list[str] = []
    cut: set[object] = set()

    async def read(keys: list[int]) -> dict[int, float]:
        began = time.monotonic()
        await anyio.sleep(rng.random() * 0.002)
        if rng.random() < 0.1:
            raise OSError("disk")
        return dict.fromkeys(keys, began)

    lookups = CoalescedReads(read)

    async def ask(key: int, limit: float | None) -> None:
        asked = time.monotonic()
        try:
            with anyio.move_on_after(limit):
                answer = await lookups.get(key)
                if answer is None or answer < asked:
                    wrong.append(f"{answer} for a question at {asked}")
        except OSError:
            pass
        except anyio.get_cancelled_exc_class():
            if asyncio.current_task() not in cut:
                wrong.append("the cancellation of another")
            raise

    tasks = []
    for index in range(120):
        await anyio.sleep(rng.random() * 0.0004)
        limit = rng.random() * 0.004 if rng.random() < 0.3 else None
        task = asyncio.ensure_future(ask(index % 7, limit))  # noqa: TID251 -- `Task.cancel()` is the subject
        if rng.random() < 0.3:
            cut.add(task)
            asyncio.get_running_loop().call_later(rng.random() * 0.004, task.cancel)
        tasks.append(task)
    _, hung = await asyncio.wait(tasks, timeout=30)
    for task in hung:
        task.cancel()
    assert not hung
    assert not wrong
    assert lookups._open is None
    assert not lookups._one.locked()


async def test_a_read_that_fails_fails_for_each_that_it_was_for_and_no_other() -> None:
    reads = Reads()
    lookups = CoalescedReads(reads)
    failed: list[str] = []

    async def ask(key: str) -> None:
        with pytest.raises(OSError, match="disk"):
            await lookups.get(key)
        failed.append(key)

    reads.error = OSError("disk")
    async with anyio.create_task_group() as tg:
        for key in ("a", "b", "c"):
            tg.start_soon(ask, key)
        await anyio.wait_all_tasks_blocked()
        reads.let_go.release()
        reads.let_go.release()
    assert sorted(failed) == ["a", "b", "c"]
    reads.error = None
    reads.let_go.release()
    assert await lookups.get("d") == "D"


async def test_a_caller_that_left_during_a_read_gets_no_turn() -> None:
    """A client with a large build hung up, and every later add and query on dynhetz waited for ever (2026-12-28)."""
    reading = anyio.Event()
    hold = anyio.Event()

    async def read(keys: list[str]) -> dict[str, bool]:
        reading.set()
        await hold.wait()
        return dict.fromkeys(keys, True)

    reads = CoalescedReads(read)
    scopes = {name: anyio.CancelScope() for name in ("first", "reader", "other")}

    async def ask(name: str) -> None:
        with scopes[name]:
            await reads.get(name)

    with anyio.fail_after(10):
        async with anyio.create_task_group() as tg:
            tg.start_soon(ask, "first")
            await reading.wait()
            tg.start_soon(ask, "reader")
            tg.start_soon(ask, "other")
            await anyio.wait_all_tasks_blocked()
            # The first one's read ends, and "reader" reads for itself and for "other".
            reading, first_hold, hold = anyio.Event(), hold, anyio.Event()
            first_hold.set()
            await reading.wait()
            scopes["other"].cancel()
            await anyio.wait_all_tasks_blocked()
            scopes["reader"].cancel()
            hold.set()
        assert await reads.get("later") is True
