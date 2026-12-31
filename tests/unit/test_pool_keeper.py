"""The collection of a shared pool store, and the record that lets its database sleep. ``docs/design/shared-pool-store.md``, nixidae/nixidae#2444."""

from __future__ import annotations

import contextlib
import itertools
import json
import time
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, Any

import anyio
import psycopg
import pytest

from pynixd.exceptions import CacheFault
from pynixd.store.pool_keeper import RECORD_OBJECT, Due, PoolKeeper, Record, Round, parse_record
from pynixd.store.shared_pool import LISTED_OBJECT, Added, CollectionEnd, SharedPoolStore, narinfo_name
from pynixd_store.shared_catalog import CommitUnknown
from tests._conftest.shared_pool import Catalog, Held, Wire, closure, faults_at_rest, machine, store_path, straight
from tests.unit.test_shared_pool import APP, LIBC, PATHS, TOOL, _add, _kill_each, _rest, _valid

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Callable

    from tests._conftest.shared_pool import Request, Seam

DAY = 24 * 3600
OTHERS = [store_path(number, f"other-{number}") for number in range(10, 15)]


async def _sql(conninfo: str, *statements: str) -> None:
    async with await psycopg.AsyncConnection.connect(conninfo, autocommit=True) as conn:
        for statement in statements:
            await conn.execute(statement.encode())


async def _used(conninfo: str, days_ago: dict[str, int]) -> None:
    """Set when each path was registered and used last."""
    for path, days in days_ago.items():
        at = int(time.time()) - days * DAY
        await _sql(
            conninfo,
            f"UPDATE ValidPaths SET registrationTime = {at} WHERE path = '{path}'",
            f"DELETE FROM PynixdPathAccess USING ValidPaths WHERE id = pathId AND path = '{path}'",
        )


async def _add_alone(store: SharedPoolStore, *paths: str) -> None:
    infos, source = await closure({path: [] for path in paths})
    done = Added()
    await store.add(infos, source, done)
    assert done.failed == {}


# ── The collection ──────────────────────────────────────────────────


async def test_the_longest_unused_go_until_the_store_is_a_tenth_below_its_capacity(postgres_conninfo: str) -> None:
    objects: dict[str, Held] = {}
    async with machine(postgres_conninfo, objects) as store:
        await _add_alone(store, *OTHERS)
        await _used(postgres_conninfo, dict(zip(OTHERS, [4, 9, 5, 8, 6], strict=True)))
        full = await store.catalog.size()
        assert full == sum(len(held.body) for name, held in objects.items() if name.startswith("nar/"))
        since = await store.catalog.now() - 3 * DAY
        assert await store.collect(full, unused_since=since) is None
        # One path less would fit, but not a tenth below.
        found = await store.collect(full * 4 // 5, unused_since=since)
        assert found is not None
        assert (found.paths, found.end) == (2, CollectionEnd.SMALL_ENOUGH)
        assert (found.size_before, found.size_after) == (full, await store.catalog.size())
        assert await _valid(postgres_conninfo) == {OTHERS[0], OTHERS[2], OTHERS[4]}
    await _rest(postgres_conninfo, objects)


async def test_what_was_used_lately_stays_in_a_store_that_is_too_large(postgres_conninfo: str) -> None:
    objects: dict[str, Held] = {}
    async with machine(postgres_conninfo, objects) as store:
        await _add_alone(store, *OTHERS)
        await _used(postgres_conninfo, {OTHERS[1]: 5, OTHERS[2]: 5})
        await store.catalog.touch([OTHERS[2]])
        found = await store.collect(1, unused_since=await store.catalog.now() - 3 * DAY)
        assert found is not None
        assert (found.paths, found.end) == (1, CollectionEnd.NOTHING_OLD)
        assert await _valid(postgres_conninfo) == set(OTHERS) - {OTHERS[1]}
    await _rest(postgres_conninfo, objects)


async def test_references_that_look_older_than_what_refers_to_them_go_in_later_rounds(postgres_conninfo: str) -> None:
    """A machine that died before the last touch of its add leaves this."""
    chain: dict[str, list[str]] = {
        OTHERS[0]: [],
        **{path: [reference] for reference, path in itertools.pairwise(OTHERS)},
    }
    objects: dict[str, Held] = {}
    async with machine(postgres_conninfo, objects) as store:
        infos, source = await closure(chain)
        await store.add(infos, source, Added())
        await _used(postgres_conninfo, {path: 20 - number for number, path in enumerate(OTHERS)})
        found = await store.collect(1, unused_since=await store.catalog.now())
        assert found is not None
        assert (found.paths, found.end) == (len(OTHERS), CollectionEnd.SMALL_ENOUGH)
    await _rest(postgres_conninfo, objects)


async def test_an_add_gives_its_closure_one_time(postgres_conninfo: str) -> None:
    async with machine(postgres_conninfo, {}) as store:
        await _add(store, LIBC)
        await _sql(postgres_conninfo, "UPDATE PynixdPathAccess SET lastReferencedAt = 1")
        await _add(store, LIBC, APP, TOOL)
        # What refers to a path comes first.
        assert [path for path, _ in await store.catalog.least_used(await store.catalog.now() + 1)] == [TOOL, APP, LIBC]
        async with await psycopg.AsyncConnection.connect(postgres_conninfo) as conn:
            times = await (await conn.execute("SELECT lastReferencedAt FROM PynixdPathAccess")).fetchall()
        assert len(times) == 3
        assert len(set(times)) == 1


async def test_a_path_that_is_used_between_the_plan_and_its_delete_stays(postgres_conninfo: str) -> None:
    objects: dict[str, Held] = {}
    async with machine(postgres_conninfo, objects) as other:

        async def seam(step: str, name: str, request: Request) -> Any:
            if step == "take" and name == APP:
                await other.catalog.touch([APP, LIBC])
            return await request()

        async with machine(postgres_conninfo, objects, seam) as store:
            await _add(store, LIBC, APP, TOOL)
            await _used(postgres_conninfo, {LIBC: 9, APP: 9, TOOL: 9})
            found = await store.collect(1, unused_since=await store.catalog.now() - 3 * DAY)
            assert found is not None
            assert found.end is CollectionEnd.NOTHING_OLD
    await _rest(postgres_conninfo, objects)
    assert await _valid(postgres_conninfo) == {LIBC, APP}


async def test_a_delete_that_failed_is_no_sign_that_all_was_used(postgres_conninfo: str) -> None:
    objects: dict[str, Held] = {}

    async def seam(step: str, _name: str, request: Request) -> Any:
        if step == "take":
            raise CacheFault("no answer")
        return await request()

    async with machine(postgres_conninfo, objects, seam) as store:
        await _add(store, LIBC)
        found = await store.collect(1, unused_since=await store.catalog.now() + 10)
        assert found is not None
        assert (found.paths, found.end) == (0, CollectionEnd.FAULTS)
        await _add(store, LIBC, APP, TOOL)
        with pytest.raises(CacheFault):
            await store.collect(1, unused_since=await store.catalog.now() + 10)
        # The lock is free again, also after an error.
        async with store.catalog.collecting() as alone:
            assert alone
        async with machine(postgres_conninfo, objects) as other, other.catalog.collecting() as alone:
            assert alone


@pytest.mark.parametrize("after", [False, True])
async def test_a_machine_that_dies_at_any_step_of_a_collection(postgres_conninfo: str, *, after: bool) -> None:
    async def collect(store: SharedPoolStore) -> None:
        await store.collect(1, unused_since=await store.catalog.now() + 10)

    # Five for each of two paths, and none for a path that something still refers to: that one went first.
    assert await _kill_each(postgres_conninfo, (LIBC, APP), collect, after=after) == 10


async def test_one_machine_collects(postgres_conninfo: str) -> None:
    objects: dict[str, Held] = {}
    async with machine(postgres_conninfo, objects) as one, machine(postgres_conninfo, objects) as two:
        await _add(one, LIBC)
        since = await one.catalog.now() + 10
        async with one.catalog.collecting() as alone:
            assert alone
            assert await two.collect(1, unused_since=since) is None
        assert await two.collect(1, unused_since=since) is not None


async def test_two_collections_at_once_leave_a_consistent_store(
    postgres_conninfo: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A lock that broke lets a second one in."""

    @asynccontextmanager
    async def always(_self: Catalog) -> AsyncIterator[bool]:
        yield True

    monkeypatch.setattr(Catalog, "collecting", always)
    objects: dict[str, Held] = {}

    async def slow(_step: str, _name: str, request: Request) -> Any:
        await anyio.lowlevel.checkpoint()
        return await request()

    async with machine(postgres_conninfo, objects, slow) as one, machine(postgres_conninfo, objects, slow) as two:
        await _add(one, LIBC, APP, TOOL)
        await _add_alone(one, *OTHERS)
        since = await one.catalog.now() + 10
        async with anyio.create_task_group() as tg:
            for store in (one, two):
                tg.start_soon(lambda store=store: store.collect(1, unused_since=since))
    await _rest(postgres_conninfo, objects)
    assert await _valid(postgres_conninfo) == set()


async def test_a_build_stops_a_collection_after_the_path_that_it_is_at(postgres_conninfo: str) -> None:
    objects: dict[str, Held] = {}
    builds: list[None] = []

    async def seam(step: str, _name: str, request: Request) -> Any:
        if step == "take":
            builds.append(None)
        return await request()

    async with machine(postgres_conninfo, objects, seam) as store:
        await _add_alone(store, *OTHERS)
        store.building = lambda: bool(builds)
        found = await store.collect(1, unused_since=await store.catalog.now() + 10)
        assert found is not None
        assert (found.paths, found.end) == (1, CollectionEnd.BUILD)
        assert await faults_at_rest(store, objects) == []


async def test_a_build_stops_a_sweep(postgres_conninfo: str) -> None:
    async with machine(postgres_conninfo, {}, claim_seconds=0) as store:
        await store.catalog.claim(LIBC, "ab-x.nar", "none")
        store.building = lambda: True
        assert await store.sweep() == 0
        store.building = lambda: False
        assert await store.sweep() == 1


async def test_an_add_claims_nothing_during_a_build(postgres_conninfo: str) -> None:
    async with machine(postgres_conninfo, {}) as store:
        store.building = lambda: True
        done = await _add(store, LIBC, APP)
        assert (done.waiting, done.written) == ([LIBC, APP], [])
        assert await store.catalog.rows() == []


async def test_a_build_stops_an_add_and_leaves_no_claim(postgres_conninfo: str) -> None:
    """*APP* is uploaded and waits for *LIBC*, which another machine adds. Through a long build its claim would look like a dead one."""
    objects: dict[str, Held] = {}
    building = False

    async def seam(step: str, _name: str, request: Request) -> Any:
        nonlocal building
        answer = await request()
        building |= step == "upload"
        return answer

    async with machine(postgres_conninfo, objects) as other, machine(postgres_conninfo, objects, seam) as store:
        await other.catalog.claim(LIBC, "ab-x.nar", "none")
        store.building = lambda: building
        with anyio.fail_after(10):
            done = await _add(store, LIBC, APP)
        assert (done.waiting, done.written, done.failed) == ([LIBC, APP], [], {})
        assert [row.path for row in await store.catalog.rows()] == [LIBC]
        assert not any(name.startswith("nar/") for name in objects)
    await _rest(postgres_conninfo, objects)


# ── The record ──────────────────────────────────────────────────────


class _Pool:
    """A keeper for each build, over one bucket and one database; *connected* has an entry for each connection."""

    def __init__(self, conninfo: str, *, capacity: int = 1 << 40) -> None:
        self.conninfo = conninfo
        self.capacity = capacity
        self.objects: dict[str, Held] = {}
        self.connected: list[None] = []
        self.clock: Callable[[], float] = time.time

    def store(self, seam: Seam = straight) -> SharedPoolStore:
        async def ask() -> str:
            self.connected.append(None)
            return self.conninfo

        catalog = Catalog(ask)
        catalog.seam = seam
        return SharedPoolStore(catalog, Wire(self.objects, seam), label="pool", compression="none", ask_again=0.05)

    def keeper(self, seam: Seam = straight, building: Callable[[], bool] = lambda: False) -> PoolKeeper:
        store = self.store(seam)
        store.building = building
        return PoolKeeper(store, capacity=self.capacity, keep_seconds=3 * DAY, clock=lambda: self.clock())

    async def build(
        self,
        *paths: str,
        seam: Seam = straight,
        done: Round | None = None,
        building: Callable[[], bool] = lambda: False,
    ) -> Round:
        """The round after a build that made *paths*, each with its closure."""
        infos, source = await closure({path: PATHS.get(path, []) for path in (LIBC, *paths)})
        libc, *others = infos
        closures = {str(info.path): [libc, info] for info in others}
        return await self.keeper(seam, building).round(closures, source, done)

    async def id(self) -> str:
        found = await self.store().held_id()
        assert found is not None
        return found

    async def record(self) -> Record:
        return parse_record(self.objects[RECORD_OBJECT].body, await self.id())


def _hash(path: str) -> str:
    return path.removeprefix("/nix/store/").split("-", 1)[0]


async def test_builds_that_write_nothing_leave_the_database_asleep(postgres_conninfo: str) -> None:
    pool = _Pool(postgres_conninfo)
    first = await pool.build(APP)
    assert first.due == Due(frozenset({APP}), listing=True)
    assert [str(info.path) for info in first.added.written] == [LIBC, APP]
    assert len(pool.connected) == 1
    for _ in range(10):
        assert not (await pool.build(APP)).due
    assert len(pool.connected) == 1
    # A second path, then both.
    assert (await pool.build(APP, TOOL)).due == Due(frozenset({TOOL}))
    assert not (await pool.build(APP, TOOL)).due
    assert len(pool.connected) == 2
    await _rest(postgres_conninfo, pool.objects)


async def test_a_round_closes_its_connection(postgres_conninfo: str) -> None:
    pool = _Pool(postgres_conninfo)
    await pool.build(APP)
    async with await psycopg.AsyncConnection.connect(postgres_conninfo) as conn:
        others = "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND pid <> pg_backend_pid()"
        with anyio.fail_after(10):
            while (row := await (await conn.execute(others)).fetchone()) is None or row[0]:
                await conn.rollback()
                await anyio.sleep(0.01)  # The server ends the session after the client is gone, and tells nobody.


async def test_a_round_that_a_build_stops_goes_on_later(postgres_conninfo: str) -> None:
    pool = _Pool(postgres_conninfo)
    building = False

    async def seam(step: str, name: str, request: Request) -> Any:
        nonlocal building
        building |= step == "register" and name == LIBC
        return await request()

    def is_building() -> bool:
        return building

    done = await pool.build(APP, seam=seam, building=is_building)
    # What was on its way is whole. The rest waits, and holds no connection.
    assert (done.stopped, done.strays, done.collected) == (True, None, None)
    building = False
    after = await pool.build(APP)
    assert not after.stopped
    assert after.strays is not None
    assert not (await pool.build(APP)).due
    await _rest(postgres_conninfo, pool.objects)


async def test_a_closure_that_a_build_left_waiting_is_not_recorded(postgres_conninfo: str) -> None:
    pool = _Pool(postgres_conninfo)
    building = False

    async def seam(step: str, _name: str, request: Request) -> Any:
        nonlocal building
        building |= step == "upload"
        return await request()

    async with machine(postgres_conninfo, pool.objects) as other:
        await other.catalog.claim(LIBC, "ab-x.nar", "none")
    done = await pool.build(APP, seam=seam, building=lambda: building)
    assert (done.stopped, done.added.waiting) == (True, [LIBC, APP])
    assert RECORD_OBJECT not in pool.objects


async def test_a_round_does_only_what_is_due(postgres_conninfo: str) -> None:
    pool = _Pool(postgres_conninfo)
    await pool.build(APP)
    await _sql(
        postgres_conninfo,
        "UPDATE PynixdPathAccess SET lastReferencedAt = 1",
        # An add that stopped long ago.
        f"INSERT INTO PynixdBucketNar (path, url, compression) VALUES ('{OTHERS[0]}', 'nar/1-ab-x.nar', 'none')",
    )
    done = await pool.build(APP, TOOL)
    assert (done.swept, done.strays) == (1, None)
    async with await psycopg.AsyncConnection.connect(postgres_conninfo) as conn:
        old = await conn.execute(
            "SELECT path FROM PynixdPathAccess JOIN ValidPaths ON id = pathId WHERE lastReferencedAt = 1"
        )
        assert await old.fetchall() == [(APP,)]


async def test_a_collection_whose_deletes_failed_is_tried_again(postgres_conninfo: str) -> None:
    pool = _Pool(postgres_conninfo, capacity=1)

    async def seam(step: str, _name: str, request: Request) -> Any:
        if step == "take":
            raise CacheFault("no answer")
        return await request()

    async with machine(postgres_conninfo, pool.objects) as store:
        await _add_alone(store, OTHERS[0])
        await _used(postgres_conninfo, {OTHERS[0]: 9})
    done = await pool.build(APP, seam=seam)
    assert done.collected is not None
    assert done.collected.end is CollectionEnd.FAULTS
    assert (await pool.record()).nothing_old is None


async def test_a_round_that_is_cancelled_closes_its_connection(postgres_conninfo: str) -> None:
    pool = _Pool(postgres_conninfo)

    async def never(step: str, _name: str, request: Request) -> Any:
        if step == "upload":
            scope.cancel()
            await anyio.sleep_forever()
        return await request()

    keeper = pool.keeper(never)
    infos, source = await closure({APP: []})
    with anyio.CancelScope() as scope:
        await keeper.round({APP: infos}, source)
    assert scope.cancelled_caught
    assert keeper._store.catalog._conn is None  # noqa: SLF001 -- the server tells it only later
    assert RECORD_OBJECT not in pool.objects


async def test_a_step_that_fails_leaves_the_next_ones_their_work(postgres_conninfo: str) -> None:
    pool = _Pool(postgres_conninfo, capacity=1)
    done = Round()

    async def seam(step: str, _name: str, request: Request) -> Any:
        if step == "upload":
            raise CacheFault("no answer")
        return await request()

    async with machine(postgres_conninfo, pool.objects) as store:
        await _add_alone(store, OTHERS[0])
        await _used(postgres_conninfo, {OTHERS[0]: 9})
    with pytest.raises(CacheFault):
        await pool.build(APP, seam=seam, done=done)
    assert done.collected is not None
    assert done.collected.paths == 1
    assert done.strays is not None


async def test_a_use_is_as_old_as_the_start_of_its_add(postgres_conninfo: str) -> None:
    """By the clock of the database. The one of this machine is five hours ahead."""
    pool = _Pool(postgres_conninfo)
    pool.clock = lambda: time.time() + 5 * 3600

    async def slow(step: str, _name: str, request: Request) -> Any:
        if step == "upload":
            await anyio.sleep(1.1)
        return await request()

    before = int(time.time())
    await pool.build(APP, seam=slow)
    # The uploads run at once: the end of the add is more than a second later.
    assert before <= (await pool.record()).touched[_hash(APP)] < time.time() - 1


async def test_a_use_is_written_once_a_day(postgres_conninfo: str) -> None:
    pool = _Pool(postgres_conninfo)
    await pool.build(APP)
    await _sql(postgres_conninfo, "UPDATE PynixdPathAccess SET lastReferencedAt = 1")
    pool.clock = lambda: time.time() + DAY - 60
    assert not (await pool.build(APP)).due
    pool.clock = lambda: time.time() + DAY + 60
    done = await pool.build(APP)
    assert (done.due, done.added.written) == (Due(frozenset({APP})), [])
    async with await psycopg.AsyncConnection.connect(postgres_conninfo) as conn:
        times = await (await conn.execute("SELECT min(lastReferencedAt) FROM PynixdPathAccess")).fetchone()
    assert times is not None
    assert times[0] > 1


async def test_the_clock_of_a_machine_may_be_a_little_behind(postgres_conninfo: str) -> None:
    pool = _Pool(postgres_conninfo)
    await pool.build(APP)
    pool.clock = lambda: time.time() - 60
    assert not (await pool.build(APP)).due
    pool.clock = lambda: time.time() - 3600
    assert (await pool.build(APP)).due == Due(frozenset({APP}), listing=True)


@pytest.mark.parametrize(
    "record", ["missing", "damaged", "a list", "of another store", "from the future", "wrong types", "no float"]
)
async def test_a_record_that_says_nothing_makes_all_due(postgres_conninfo: str, record: str) -> None:
    pool = _Pool(postgres_conninfo)
    await pool.build(APP)
    store, later = await pool.id(), int(time.time()) + DAY
    texts = {
        "damaged": b'{"store": ',
        "a list": b"[]",
        "of another store": Record({_hash(APP): int(time.time())}).text("another"),
        "from the future": Record({_hash(APP): later}, later).text(store),
        "wrong types": json.dumps({"store": store, "touched": {_hash(APP): "now"}, "nothing_old": True}).encode(),
    }
    texts["no float"] = Record({_hash(APP): 10**400}, 10**400).text(store)
    if record == "missing":
        del pool.objects[RECORD_OBJECT]
    else:
        pool.objects[RECORD_OBJECT] = Held(texts[record], 0.0)
    assert (await pool.build(APP)).due == Due(frozenset({APP}))
    # The round writes a good one in its place.
    assert (await pool.record()).touched.keys() == {_hash(APP)}
    assert (await pool.record()).nothing_old is None
    assert not (await pool.build(APP)).due


async def test_two_machines_write_the_record_at_once(postgres_conninfo: str) -> None:
    pool = _Pool(postgres_conninfo)
    others = [TOOL, OTHERS[0]]

    async def seam(step: str, name: str, request: Request) -> Any:
        # The first time there is no record yet, the second time another machine replaces it.
        if name == RECORD_OBJECT and step in ("put_new", "replace") and others:
            await pool.build(others.pop())
        return await request()

    await pool.build(APP, seam=seam)
    assert others == []
    assert (await pool.record()).touched.keys() == {_hash(path) for path in (APP, TOOL, OTHERS[0])}


async def test_a_record_that_is_always_taken_fails_no_round(postgres_conninfo: str) -> None:
    pool = _Pool(postgres_conninfo)
    tries: list[None] = []

    async def seam(step: str, name: str, request: Request) -> Any:
        if name == RECORD_OBJECT and step in ("put_new", "replace"):
            tries.append(None)
            return False
        return await request()

    assert (await pool.build(APP, seam=seam)).strays is not None
    assert len(tries) == 3
    assert RECORD_OBJECT not in pool.objects


async def test_a_record_that_was_sent_twice_is_right(postgres_conninfo: str) -> None:
    pool = _Pool(postgres_conninfo)

    async def twice(step: str, name: str, request: Request) -> Any:
        if name == RECORD_OBJECT and step in ("put_new", "replace"):
            await request()
        return await request()

    await pool.build(APP, seam=twice)
    await pool.build(TOOL, seam=twice)
    assert (await pool.record()).touched.keys() == {_hash(APP), _hash(TOOL)}


async def test_a_touch_whose_answer_is_lost_is_not_recorded(
    postgres_conninfo: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    pool = _Pool(postgres_conninfo)
    await pool.build(APP)
    pool.objects.pop(RECORD_OBJECT)

    async def lost(_self: Catalog, _paths: object) -> None:
        raise CommitUnknown("no answer")

    with monkeypatch.context() as patched:
        patched.setattr(Catalog, "touch", lost)
        with pytest.raises(CommitUnknown):
            await pool.build(APP)
    assert RECORD_OBJECT not in pool.objects
    assert (await pool.build(APP)).due == Due(frozenset({APP}))


async def test_a_closure_with_a_path_that_failed_is_not_recorded(postgres_conninfo: str) -> None:
    pool = _Pool(postgres_conninfo)

    async def seam(step: str, name: str, request: Request) -> Any:
        if step == "register" and name == APP:
            raise CommitUnknown("no answer")
        return await request()

    done = await pool.build(APP, TOOL, seam=seam)
    assert done.added.failed.keys() == {APP}
    assert (await pool.record()).touched.keys() == {_hash(TOOL)}
    assert await pool.keeper().due([APP, TOOL]) == Due(frozenset({APP}))


async def test_a_narinfo_with_no_valid_path_is_written_again(postgres_conninfo: str) -> None:
    """A machine died between the two: from the bucket the path looks complete."""
    pool = _Pool(postgres_conninfo)
    late: list[Request] = []

    async def seam(step: str, name: str, request: Request) -> Any:
        if step == "register" and name == APP:
            late.append(request)
            raise CommitUnknown("no answer")
        return await request()

    await pool.build(APP, seam=seam)
    assert narinfo_name(APP) in pool.objects
    await _sql(
        postgres_conninfo, "UPDATE PynixdBucketNar SET url = replace(url, 'nar/1', 'nar/0') WHERE fileHash IS NULL"
    )
    done = await pool.build(APP)
    assert [str(info.path) for info in done.added.written] == [APP]
    await _rest(postgres_conninfo, pool.objects)


async def test_a_narinfo_that_is_gone_is_due(postgres_conninfo: str) -> None:
    pool = _Pool(postgres_conninfo)
    await pool.build(APP)
    async with machine(postgres_conninfo, pool.objects) as other:
        await other.delete(APP, unused_since=None)
    done = await pool.build(APP)
    assert done.due == Due(frozenset({APP}))
    assert [str(info.path) for info in done.added.written] == [APP]


async def test_a_narinfo_that_somebody_deleted_is_not_due_for_ever(postgres_conninfo: str) -> None:
    """The catalog takes the path for valid, so no add writes it. The listing finds out, and does not wait a week."""
    pool = _Pool(postgres_conninfo)
    await pool.build(APP)
    await _sql(postgres_conninfo, "UPDATE ValidPaths SET registrationTime = registrationTime - 10")
    del pool.objects[narinfo_name(APP)]
    found = await pool.build(APP)
    assert found.strays is not None
    assert found.strays.broken == 1
    assert [str(info.path) for info in (await pool.build(APP)).added.written] == [APP]
    assert not (await pool.build(APP)).due


async def test_the_time_that_paths_are_kept(postgres_conninfo: str) -> None:
    pool = _Pool(postgres_conninfo, capacity=1)
    async with machine(postgres_conninfo, pool.objects) as store:
        await _add_alone(store, *OTHERS[:2])
    await _used(postgres_conninfo, {OTHERS[0]: 2, OTHERS[1]: 4})
    done = await pool.build(APP)
    assert done.collected is not None
    assert done.collected.paths == 1
    assert OTHERS[0] in await _valid(postgres_conninfo)


async def test_a_bucket_that_does_not_answer_wakes_nobody(postgres_conninfo: str) -> None:
    pool = _Pool(postgres_conninfo)
    await pool.build(APP)

    async def silent(step: str, name: str, request: Request) -> Any:
        if name == narinfo_name(APP):
            raise CacheFault("no answer")
        return await request()

    with pytest.raises(CacheFault):
        await pool.build(APP, seam=silent)
    assert len(pool.connected) == 1


async def test_a_collection_that_found_nothing_old_waits_six_hours(postgres_conninfo: str) -> None:
    pool = _Pool(postgres_conninfo, capacity=1)
    first = await pool.build(APP)
    assert first.collected is not None
    assert first.collected.end is CollectionEnd.NOTHING_OLD
    assert (await pool.build(TOOL)).collected is None
    # Only the time in the record is moved: the database knows no other clock.
    held = await pool.record()
    assert held.nothing_old is not None
    pool.objects[RECORD_OBJECT] = Held(Record(held.touched, held.nothing_old - 6 * 3600).text(await pool.id()), 0.0)
    assert (await pool.build(OTHERS[0])).collected is not None


async def test_machines_that_write_at_once_into_a_full_store(postgres_conninfo: str) -> None:
    """One of them collects, and it asks for the size again after each round."""
    pool = _Pool(postgres_conninfo)
    async with machine(postgres_conninfo, pool.objects) as store:
        await _add_alone(store, *OTHERS)
        await _used(postgres_conninfo, dict.fromkeys(OTHERS, 9))
        pool.capacity = await store.catalog.size()
    async with anyio.create_task_group() as tg:
        for number in range(3):
            tg.start_soon(pool.build, store_path(20 + number, "new"))
    async with machine(postgres_conninfo, pool.objects) as store:
        assert await store.catalog.size() <= pool.capacity
        assert await faults_at_rest(store, pool.objects) == []
    assert len(await _valid(postgres_conninfo) & {store_path(20 + number, "new") for number in range(3)}) == 3


async def test_what_a_round_did_is_known_when_it_ends_early(postgres_conninfo: str) -> None:
    pool = _Pool(postgres_conninfo)
    done = Round()

    async def seam(step: str, _name: str, request: Request) -> Any:
        if step == "listing":
            raise CacheFault("no answer")
        return await request()

    with contextlib.suppress(CacheFault):
        await pool.build(APP, seam=seam, done=done)
    assert [str(info.path) for info in done.added.written] == [LIBC, APP]
    assert LISTED_OBJECT not in pool.objects
    # The add is recorded, and the listing alone is due.
    assert (await pool.build(APP)).due == Due(listing=True)


def test_the_later_time_counts() -> None:
    one, two = Record({"a": 1, "b": 5}, 7), Record({"a": 3, "c": 2})
    assert one.merged(two) == two.merged(one) == Record({"a": 3, "b": 5, "c": 2}, 7)
    assert Record({"a": 10, "b": 10 + DAY}).current(10 + DAY).touched == {"b": 10 + DAY}


def test_a_store_that_forgets_faster_than_uses_are_written_is_refused() -> None:
    with pytest.raises(ValueError, match="two days"):
        PoolKeeper(_Pool("").store(), capacity=1, keep_seconds=DAY)
