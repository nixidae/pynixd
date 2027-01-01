"""Many machines that write one store in a bucket, with its catalog on PostgreSQL. ``docs/design/shared-pool-store.md``, nixidae/nixidae#2444.

Each test ends with the checker, after a sweep and a listing by a machine that had no part in it.
"""

from __future__ import annotations

import contextlib
import functools
import os
import random
import signal
from typing import TYPE_CHECKING, Any, override

import anyio
import psycopg
import pytest

from pynixd.exceptions import CacheFault
from pynixd.store.shared_pool import LISTED_OBJECT, Added, SharedPoolStore, Strays, narinfo_name
from pynixd_store.bucket_content import ID_OBJECT
from pynixd_store.database import DatabaseError
from pynixd_store.errors import BucketFault, ForeignBucket
from pynixd_store.shared_catalog import CatalogGone, CommitUnknown, Limits, SharedCatalog
from tests._conftest.shared_pool import PATIENT, Catalog, Held, Wire, closure, faults_at_rest, machine, store_path

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

    from tests._conftest.shared_pool import Request, Seam

LIBC = store_path(1, "libc")
APP = store_path(2, "app")
TOOL = store_path(3, "tool")
PATHS = {LIBC: [LIBC], APP: [LIBC], TOOL: [LIBC]}
"""*LIBC* names itself, as glibc does."""


async def _add(store: SharedPoolStore, *paths: str) -> Added:
    done = Added()
    infos, source = await closure({path: PATHS[path] for path in paths})
    await store.add(infos, source, done)
    return done


async def _rest(conninfo: str, objects: dict[str, Held]) -> SharedPoolStore:
    """Another machine sweeps and lists, and nothing is wrong after."""
    async with machine(conninfo, objects, claim_seconds=0) as store:
        await store.sweep()
        await store.reconcile()
        assert await faults_at_rest(store, objects) == []
        return store


async def _empty(conninfo: str) -> None:
    async with await psycopg.AsyncConnection.connect(conninfo, autocommit=True) as conn:
        await conn.execute("DROP SCHEMA public CASCADE")
        await conn.execute("CREATE SCHEMA public")


async def _valid(conninfo: str) -> set[str]:
    async with await psycopg.AsyncConnection.connect(conninfo) as conn:
        cursor = await conn.execute("SELECT path FROM ValidPaths")
        return {str(row[0]) for row in await cursor.fetchall()}


async def test_a_closure_goes_in_once(postgres_conninfo: str) -> None:
    objects: dict[str, Held] = {}
    async with machine(postgres_conninfo, objects) as store:
        done = await _add(store, LIBC, APP)
        assert [str(info.path) for info in done.written] == [LIBC, APP]
        assert (done.failed, done.waiting) == ({}, [])
        # The info of the machine says 0: the path is as old as its registration here.
        now = await store.catalog.now()
        assert [row.path for row in await store.catalog.rows() if now - (row.registered or 0) > 60] == []
        assert await faults_at_rest(store, objects) == []
        assert [str(info.path) for info in (await _add(store, LIBC, APP, TOOL)).written] == [TOOL]
        assert await store.reconcile() == Strays()
    await _rest(postgres_conninfo, objects)


async def test_two_machines_that_share_a_reference_write_both_results(postgres_conninfo: str) -> None:
    """The second finds the reference on its way, uploads what refers to it, and publishes that when the reference is there."""
    objects: dict[str, Held] = {}
    reached, go = anyio.Event(), anyio.Event()

    async def hold(step: str, _name: str, request: Request) -> Any:
        if step == "upload" and not reached.is_set():
            reached.set()
            await go.wait()
        return await request()

    answers: dict[str, Added] = {}
    async with (
        machine(postgres_conninfo, objects, hold) as one,
        machine(postgres_conninfo, objects) as two,
        anyio.create_task_group() as tg,
    ):

        async def add(store: SharedPoolStore, path: str) -> None:
            answers[path] = await _add(store, LIBC, path)

        tg.start_soon(add, one, APP)
        await reached.wait()
        tg.start_soon(add, two, TOOL)
        while not any(TOOL in str(row) for row in await two.catalog.rows()):
            await anyio.sleep(0.01)  # The row of the second machine's own path: PostgreSQL tells nobody.
        go.set()
    assert [str(info.path) for info in answers[TOOL].written] == [TOOL]
    assert answers[APP].failed == answers[TOOL].failed == {}
    await _rest(postgres_conninfo, objects)
    assert await _valid(postgres_conninfo) == {LIBC, APP, TOOL}


async def test_a_damaged_source_leaves_nothing_and_what_refers_to_it_is_left_out(postgres_conninfo: str) -> None:
    objects: dict[str, Held] = {}
    infos, source = await closure({LIBC: [], APP: [LIBC], TOOL: []})
    source.nars = {**source.nars, LIBC: source.nars[TOOL]}
    async with machine(postgres_conninfo, objects) as store:
        done = Added()
        await store.add(infos, source, done)
        assert [str(info.path) for info in done.written] == [TOOL]
        assert "hash mismatch" in done.failed[LIBC]
        assert LIBC in done.failed[APP]
        # At once, with no wait for the 15 minutes of a claim.
        assert await faults_at_rest(store, objects) == []
        assert (await _add(store, LIBC, APP)).failed == {}
    await _rest(postgres_conninfo, objects)


async def test_a_reference_outside_the_closure_is_refused(postgres_conninfo: str) -> None:
    objects: dict[str, Held] = {}
    async with machine(postgres_conninfo, objects) as store:
        assert "is not valid" in (await _add(store, APP)).failed[APP]
        assert await faults_at_rest(store, objects) == []


async def test_a_path_goes_only_when_nobody_needs_it(postgres_conninfo: str) -> None:
    objects: dict[str, Held] = {}
    async with machine(postgres_conninfo, objects) as store:
        await _add(store, LIBC, APP)
        now = await store.catalog.now()
        assert not await store.delete(LIBC, unused_since=now + 10)
        assert not await store.delete(APP, unused_since=now - 10)
        assert await store.delete(APP, unused_since=now + 10)
        assert await store.delete(LIBC, unused_since=now + 10)
        assert await _valid(postgres_conninfo) == set()
        assert objects.keys() == {ID_OBJECT}


async def test_a_path_that_is_used_during_its_delete_stays(postgres_conninfo: str) -> None:
    objects: dict[str, Held] = {}
    async with machine(postgres_conninfo, objects) as store:
        await _add(store, LIBC)
        since = await store.catalog.now() + 1
        async with await psycopg.AsyncConnection.connect(postgres_conninfo) as conn:
            await conn.execute("UPDATE PynixdPathAccess SET lastReferencedAt = %s", (since + 60,))
        assert not await store.delete(LIBC, unused_since=since)
    await _rest(postgres_conninfo, objects)


# ── A machine that dies ─────────────────────────────────────────────


class _Killed(BaseException):
    """The machine is gone: no clean-up of its own runs."""


def _kill_at(number: int, *, after: bool) -> tuple[Seam, Callable[[], bool]]:
    left = number
    killed = False

    async def seam(_step: str, _name: str, request: Request) -> Any:
        nonlocal left, killed
        left -= 1
        if left < 0 and not killed and after:
            await request()
        if left < 0:
            killed = True
            raise _Killed
        return await request()

    return seam, lambda: killed


async def _kill_each(
    conninfo: str,
    prepare: tuple[str, ...],
    work: Callable[[SharedPoolStore], Awaitable[object]],
    *,
    after: bool,
) -> int:
    """Kill a machine before or after each request of *work*, clean up, and do the work again. How many requests there are."""
    number = 0
    while True:
        await _empty(conninfo)
        objects: dict[str, Held] = {}
        async with machine(conninfo, objects) as store:
            await _add(store, *prepare)
        seam, killed = _kill_at(number, after=after)
        with contextlib.suppress(_Killed):
            async with machine(conninfo, objects, seam) as store:
                await work(store)
        await _rest(conninfo, objects)
        async with machine(conninfo, objects) as store:
            await _add(store, LIBC, APP)
        await _rest(conninfo, objects)
        assert await _valid(conninfo) == {LIBC, APP}
        if not killed():
            return number
        number += 1


@pytest.mark.parametrize("after", [False, True])
async def test_a_machine_that_dies_at_any_step_of_an_add(postgres_conninfo: str, *, after: bool) -> None:
    # A claim, an upload, a narinfo and a registration for each of two paths.
    assert await _kill_each(postgres_conninfo, (), lambda store: _add(store, LIBC, APP), after=after) == 8


@pytest.mark.parametrize("after", [False, True])
async def test_a_machine_that_dies_at_any_step_of_a_delete(postgres_conninfo: str, *, after: bool) -> None:
    # The transaction, the narinfo read and deleted, the object, the row.
    delete = functools.partial(SharedPoolStore.delete, path=APP, unused_since=None)
    assert await _kill_each(postgres_conninfo, (LIBC, APP), delete, after=after) == 5


@pytest.mark.parametrize(
    ("step", "after", "valid"),
    [("upload", False, False), ("put_new", True, False), ("register", False, False), ("register", True, True)],
)
async def test_a_cancelled_add_gives_its_claims_back(
    postgres_conninfo: str, step: str, *, after: bool, valid: bool
) -> None:
    """A claim that stays keeps the path from all machines for 15 minutes. No sweep runs here. *after*: the request is done."""
    objects: dict[str, Held] = {}
    reached = anyio.Event()

    async def seam(at: str, _name: str, request: Request) -> Any:
        if at != step:
            return await request()
        if after:
            await request()
        reached.set()
        await anyio.sleep_forever()
        return None

    async with machine(postgres_conninfo, objects, seam) as store, anyio.create_task_group() as tg:
        tg.start_soon(_add, store, LIBC, APP)
        with anyio.fail_after(10):
            await reached.wait()
            # The upload of the other path ends too, but it is not valid.
            await anyio.sleep(0.2)
        tg.cancel_scope.cancel()
    async with machine(postgres_conninfo, objects) as other:
        assert await faults_at_rest(other, objects) == []
        assert await other.catalog.stored([LIBC, APP]) == ({LIBC} if valid else set())


async def test_an_upload_that_fails_gives_the_claims_of_the_others_back(postgres_conninfo: str) -> None:
    objects: dict[str, Held] = {}
    uploads = 0

    async def seam(at: str, _name: str, request: Request) -> Any:
        nonlocal uploads
        if at == "upload":
            uploads += 1
            if uploads == 2:
                raise CacheFault("no answer")
            await anyio.sleep_forever()
        return await request()

    async with machine(postgres_conninfo, objects, seam) as store:
        with pytest.raises(CacheFault):
            await _add(store, LIBC, APP)
    async with machine(postgres_conninfo, objects) as other:
        assert await faults_at_rest(other, objects) == []
        await _add(other, LIBC, APP)
        assert await other.catalog.stored([LIBC, APP]) == {LIBC, APP}


async def test_a_listing_that_a_build_stops_stays_due(postgres_conninfo: str) -> None:
    objects = {f"nar/1-{number}.nar": Held(b"x", 0.0) for number in range(5)}
    builds = False

    async def seam(step: str, _name: str, request: Request) -> Any:
        nonlocal builds
        builds = builds or step == "remove"
        return await request()

    async with machine(postgres_conninfo, objects, seam) as store:
        store.building = lambda: builds
        assert (await store.reconcile()).objects == 1
        assert await store.listing_due(await store.catalog.now())
        store.building = lambda: False
        assert (await store.reconcile()).objects == 4
        assert not await store.listing_due(await store.catalog.now())


# ── Requests that arrive late, and answers that are lost ────────────


class _Late:
    """Holds back the first request of *step* about *name*: the caller has no answer, and :meth:`land` sends it."""

    def __init__(self, step: str, *, name: str = "", error: Exception | None = None) -> None:
        self._step = step
        self._name = name
        self._error = error or CacheFault("no answer")
        self.request: Request | None = None

    async def __call__(self, step: str, name: str, request: Request) -> Any:
        if self.request is None and step == self._step and self._name in name:
            self.request = request
            raise self._error
        return await request()

    async def land(self) -> Any:
        assert self.request is not None
        return await self.request()


@pytest.mark.parametrize("step", ["upload", "put_new"])
@pytest.mark.parametrize("land", ["before", "after"])
async def test_a_request_of_an_add_that_arrives_late(postgres_conninfo: str, step: str, land: str) -> None:
    objects: dict[str, Held] = {}
    late = _Late(step)
    async with machine(postgres_conninfo, objects, late) as one, machine(postgres_conninfo, objects) as two:
        with pytest.raises(CacheFault):
            await _add(one, LIBC)
        if land == "before":
            await late.land()
        assert (await _add(two, LIBC)).failed == {}
        if land == "after":
            await late.land()
    await _rest(postgres_conninfo, objects)
    assert await _valid(postgres_conninfo) == {LIBC}


@pytest.mark.parametrize("step", ["delete_version", "remove"])
async def test_a_request_of_a_delete_that_arrives_after_the_next_add(postgres_conninfo: str, step: str) -> None:
    """The fault of a bucket with locks: the path was valid, and its object gone."""
    objects: dict[str, Held] = {}
    late = _Late(step)
    async with machine(postgres_conninfo, objects) as two:
        await _add(two, LIBC)
        async with machine(postgres_conninfo, objects, late) as one:
            with pytest.raises(CacheFault):
                await one.delete(LIBC, unused_since=None)
        assert len((await _add(two, LIBC)).written) == 1
        await late.land()
        assert await faults_at_rest(two, objects) == []
    await _rest(postgres_conninfo, objects)
    assert await _valid(postgres_conninfo) == {LIBC}


@pytest.mark.parametrize("swept", [False, True])
async def test_a_commit_that_arrives_late(postgres_conninfo: str, *, swept: bool) -> None:
    """The other fault: the path was valid, and had no row."""
    objects: dict[str, Held] = {}
    late = _Late("register", error=CommitUnknown("no answer"))
    async with machine(postgres_conninfo, objects, late) as store:
        assert "did not say" in (await _add(store, LIBC)).failed[LIBC]
        if swept:
            await _rest(postgres_conninfo, objects)
        assert await late.land() is not swept
    await _rest(postgres_conninfo, objects)
    assert await _valid(postgres_conninfo) == (set() if swept else {LIBC})


async def _somebody_waits(conninfo: str) -> None:
    async with await psycopg.AsyncConnection.connect(conninfo, autocommit=True) as conn:
        waiting = (
            "SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND datname = current_database()"
        )
        while (row := await (await conn.execute(waiting)).fetchone()) is None or not row[0]:
            await anyio.sleep(0.01)  # Nothing tells that a session waits.


async def test_a_touch_leaves_out_a_path_that_is_being_deleted(postgres_conninfo: str) -> None:
    """The foreign key would refuse the whole statement, and the other paths would look unused."""
    objects: dict[str, Held] = {}
    async with (
        machine(postgres_conninfo, objects) as store,
        await psycopg.AsyncConnection.connect(postgres_conninfo) as conn,
    ):
        await _add(store, LIBC, APP, TOOL)
        await conn.execute("UPDATE PynixdPathAccess SET lastReferencedAt = 1")
        await conn.commit()
        await conn.execute("DELETE FROM ValidPaths WHERE path = %s", (APP,))
        async with anyio.create_task_group() as tg:
            tg.start_soon(store.catalog.touch, [LIBC, APP, TOOL])
            await _somebody_waits(postgres_conninfo)
            await conn.commit()
        used = await conn.execute(
            "SELECT path FROM PynixdPathAccess JOIN ValidPaths ON id = pathId WHERE lastReferencedAt > 1 ORDER BY path"
        )
        assert [row[0] for row in await used.fetchall()] == [LIBC, TOOL]


async def test_a_delete_waits_for_a_registration_on_its_way(postgres_conninfo: str) -> None:
    objects: dict[str, Held] = {}
    late = _Late("register", error=CommitUnknown("no answer"))
    async with machine(postgres_conninfo, objects, late) as store:
        await _add(store, LIBC)
    async with (
        machine(postgres_conninfo, objects, claim_seconds=0) as store,
        await psycopg.AsyncConnection.connect(postgres_conninfo) as conn,
        anyio.create_task_group() as tg,
    ):
        await conn.execute("UPDATE PynixdBucketNar SET fileSize = fileSize")
        swept: list[int] = []

        async def sweep() -> None:
            swept.append(await store.sweep())

        tg.start_soon(sweep)
        await _somebody_waits(postgres_conninfo)
        await conn.execute(
            "INSERT INTO ValidPaths (path, hash, registrationTime) SELECT path, decode(repeat('00', 32), 'hex'), 1 FROM PynixdBucketNar"
        )
        await conn.commit()
    assert swept == [0]
    assert await _valid(postgres_conninfo) == {LIBC}


async def test_an_answer_that_is_lost_after_the_commit_costs_nothing(postgres_conninfo: str) -> None:
    objects: dict[str, Held] = {}

    async def seam(step: str, _name: str, request: Request) -> Any:
        answer = await request()
        if step == "register":
            raise CommitUnknown("no answer")
        return answer

    async with machine(postgres_conninfo, objects, seam) as store:
        await _add(store, LIBC)
        assert await faults_at_rest(store, objects) == []
    await _rest(postgres_conninfo, objects)
    assert await _valid(postgres_conninfo) == {LIBC}


async def test_a_narinfo_that_was_sent_twice_is_taken_for_our_own(postgres_conninfo: str) -> None:
    """:meth:`S3Bucket.put_new` sends it again after a lost answer, and then finds what it wrote."""
    objects: dict[str, Held] = {}

    async def twice(step: str, _name: str, request: Request) -> Any:
        if step == "put_new":
            await request()
        return await request()

    async with machine(postgres_conninfo, objects, twice) as store:
        assert len((await _add(store, LIBC, APP)).written) == 2
    await _rest(postgres_conninfo, objects)


async def test_a_reference_that_goes_during_an_add(postgres_conninfo: str) -> None:
    """At each step of the add, another machine deletes what it refers to."""
    for number in range(5):
        await _empty(postgres_conninfo)
        objects: dict[str, Held] = {}
        async with machine(postgres_conninfo, objects) as two:
            await _add(two, LIBC)
            left = number

            async def seam(_step: str, _name: str, request: Request) -> Any:
                nonlocal left
                left -= 1
                if left == -1:
                    await two.delete(LIBC, unused_since=None)
                return await request()

            async with machine(postgres_conninfo, objects, seam) as one:
                done = await _add(one, LIBC, APP)
            # After the registration nothing asks any more, and the reference stays.
            assert (APP in done.failed) == (number < 4)
        await _rest(postgres_conninfo, objects)


async def _at_random(conninfo: str, seed: int) -> None:
    rng = random.Random(seed)  # noqa: S311 -- a schedule, no secret
    objects: dict[str, Held] = {}
    await _empty(conninfo)
    async with anyio.create_task_group() as net:

        def seam_of(rng: random.Random) -> Seam:
            async def later(request: Request) -> None:
                await anyio.sleep(rng.random() * 0.03)
                await request()

            async def seam(step: str, _name: str, request: Request) -> Any:
                await anyio.sleep(rng.random() * 0.004)
                chance = rng.random()
                if chance < 0.01:
                    raise _Killed
                if step in ("upload", "put_new", "delete_version", "remove") and chance < 0.10:
                    net.start_soon(later, request)
                    if chance < 0.06:
                        raise CacheFault("no answer")
                return await request()

            return seam

        async def work(rng: random.Random) -> None:
            async with machine(conninfo, objects, seam_of(rng), claim_seconds=0) as store:
                for _ in range(4):
                    # The bucket did not answer: the machine goes on with its next work.
                    with contextlib.suppress(CacheFault):
                        match rng.randrange(5):
                            case 0:
                                await store.delete(rng.choice([APP, TOOL]), unused_since=None)
                            case 1:
                                await store.delete(LIBC, unused_since=None)
                            case 2:
                                await store.sweep()
                                await store.reconcile()
                            case _:
                                await _add(store, LIBC, *rng.sample([APP, TOOL], rng.randrange(1, 3)))

        async def until_killed(rng: random.Random) -> None:
            with contextlib.suppress(_Killed):
                await work(rng)

        async with anyio.create_task_group() as machines:
            for _ in range(3):
                machines.start_soon(until_killed, random.Random(rng.random()))  # noqa: S311 -- as above
    await _rest(conninfo, objects)


@pytest.mark.parametrize("batch", range(6))
async def test_machines_at_random(postgres_conninfo: str, batch: int) -> None:
    """Three machines add and delete, with requests that are late, sent twice, lost or cut off, and claims that are never young.

    What ``test_shared_pool_model.py`` proves for the rules, this looks for in the code.
    """
    for seed in range(batch * 10, batch * 10 + 10):
        try:
            await _at_random(postgres_conninfo, seed)
        except AssertionError as error:
            raise AssertionError(f"seed {seed}: {error}") from error


# ── The listing ─────────────────────────────────────────────────────


async def test_the_listing_removes_what_only_the_bucket_has(postgres_conninfo: str) -> None:
    objects: dict[str, Held] = {}
    async with machine(postgres_conninfo, objects) as store:
        await _add(store, LIBC)
        kept = dict(objects)
        objects["nar/1-ab-lost.nar"] = Held(b"12345", 0.0)
        objects["9" * 32 + ".narinfo"] = Held(b"URL: nar/1-ab-lost.nar\nReferences: \n", 0.0)
        # Not of this store's making.
        objects["log/one.drv"] = Held(b"log", 0.0)
        assert await store.reconcile() == Strays(objects=1, object_bytes=5, narinfos=1)
        assert objects.keys() == kept.keys() | {"log/one.drv", LISTED_OBJECT}


@pytest.mark.parametrize("lost", ["object", "narinfo"])
async def test_the_listing_removes_a_valid_path_that_nobody_can_read(postgres_conninfo: str, lost: str) -> None:
    objects: dict[str, Held] = {}
    async with machine(postgres_conninfo, objects) as store:
        await _add(store, LIBC, APP, TOOL)
        row = next(row for row in await store.catalog.rows() if row.path == APP)
        del objects[row.name if lost == "object" else narinfo_name(APP)]
        # Registered in the second of the listing, a path may be younger than what the listing saw.
        async with await psycopg.AsyncConnection.connect(postgres_conninfo) as conn:
            await conn.execute("UPDATE ValidPaths SET registrationTime = registrationTime - 10")
        assert (await store.reconcile()).broken == 1
        assert await _valid(postgres_conninfo) == {LIBC, TOOL}
        assert await faults_at_rest(store, objects) == []
        assert [str(info.path) for info in (await _add(store, LIBC, APP)).written] == [APP]
    await _rest(postgres_conninfo, objects)


async def test_a_broken_reference_goes_after_all_that_refers_to_it(postgres_conninfo: str) -> None:
    objects: dict[str, Held] = {}
    async with machine(postgres_conninfo, objects) as store:
        await _add(store, LIBC, APP, TOOL)
        del objects[narinfo_name(LIBC)]
        async with await psycopg.AsyncConnection.connect(postgres_conninfo) as conn:
            await conn.execute("UPDATE ValidPaths SET registrationTime = registrationTime - 10")
        assert (await store.reconcile()).broken == 3
        assert objects.keys() == {ID_OBJECT, LISTED_OBJECT}


async def test_an_add_during_the_listing_loses_nothing(postgres_conninfo: str) -> None:
    objects: dict[str, Held] = {}
    async with machine(postgres_conninfo, objects) as two:

        async def seam(step: str, _name: str, request: Request) -> Any:
            if step == "listing":
                # One add just before the names, and one between them and the rows.
                await _add(two, LIBC)
                answer = await request()
                await _add(two, TOOL)
                return answer
            if step == "read":
                await _add(two, APP)
            return await request()

        async with machine(postgres_conninfo, objects) as one:
            # A narinfo that arrived late, for a path that the other machine adds just before it is read.
            objects[narinfo_name(APP)] = Held(b"URL: nar/1-ab-lost.nar\nReferences: \n", 0.0)
            one.bucket = Wire(objects, seam)
            assert await one.reconcile() == Strays()
        assert await faults_at_rest(two, objects) == []
        assert await _valid(postgres_conninfo) == {LIBC, APP, TOOL}


async def test_when_a_listing_is_due(postgres_conninfo: str) -> None:
    objects: dict[str, Held] = {}
    async with machine(postgres_conninfo, objects) as store:
        now = await store.catalog.now()
        assert await store.listing_due(now)
        await store.reconcile()
        assert not await store.listing_due(now)
        # The clock of this machine is a little behind the one of the database.
        assert not await store.listing_due(now - 60)
        assert await store.listing_due(now + 8 * 24 * 3600)
        assert await store.listing_due(now - 3600)
        objects[LISTED_OBJECT] = Held(b"yesterday", 0.0)
        assert await store.listing_due(now)


# ── The right bucket ────────────────────────────────────────────────


async def test_an_empty_database_is_refused_for_a_bucket_that_has_an_id(postgres_conninfo: str) -> None:
    objects = {ID_OBJECT: Held(b"another\n", 0.0), "nar/1-ab-x.nar": Held(b"x", 0.0)}
    with pytest.raises(ForeignBucket):
        async with machine(postgres_conninfo, objects):
            pass
    assert len(objects) == 2
    # It may be the database of another pool: nothing is written there.
    async with await psycopg.AsyncConnection.connect(postgres_conninfo) as conn:
        assert await (await conn.execute("SELECT * FROM PynixdBucketId")).fetchall() == []


async def _answers(conninfo: str) -> str:
    return conninfo


async def test_two_machines_start_on_an_empty_pool_at_once(postgres_conninfo: str) -> None:
    """The other one writes the catalog and the bucket between this one's two questions."""
    objects: dict[str, Held] = {}
    others: list[None] = []

    async def seam(step: str, _name: str, request: Request) -> Any:
        answer = await request()
        if step == "read" and not others:
            others.append(None)
            async with machine(postgres_conninfo, objects):
                pass
        return answer

    async with Catalog(functools.partial(_answers, postgres_conninfo), claim_seconds=900) as catalog:
        store = SharedPoolStore(catalog, Wire(objects, seam), label="pool", compression="none")
        await store.claim()
        await _add(store, LIBC)
    assert others == [None]
    await _rest(postgres_conninfo, objects)


async def test_an_empty_bucket_is_refused_for_a_catalog_that_wrote_one(postgres_conninfo: str) -> None:
    async with machine(postgres_conninfo, {}):
        pass
    with pytest.raises(ForeignBucket):
        async with machine(postgres_conninfo, {}):
            pass


class _Ignores(Wire):
    """A bucket that does not know one of the conditions, and answers as if all were well."""

    ignored = ""

    @override
    async def put_new(self, name: str, body: bytes, *, content_type: str) -> bool:
        if self.ignored == "If-None-Match on a PUT":
            await self.put(name, body, content_type=content_type)
            return True
        return await super().put_new(name, body, content_type=content_type)

    @override
    async def replace(self, name: str, etag: str, body: bytes, *, content_type: str) -> bool:
        if self.ignored == "If-Match on a PUT":
            await self.put(name, body, content_type=content_type)
            return True
        return self.ignored != "no replace" and await super().replace(name, etag, body, content_type=content_type)

    @override
    async def delete_version(self, name: str, etag: str) -> None:
        if self.ignored == "If-Match on a DELETE":
            await self.remove(name)
        elif self.ignored != "no delete":
            await super().delete_version(name, etag)


@pytest.mark.parametrize(
    ("ignored", "said"),
    [
        ("If-None-Match on a PUT", "ignores If-None-Match on a PUT"),
        ("If-Match on a PUT", "ignores If-Match on a PUT"),
        ("If-Match on a DELETE", "ignores If-Match on a DELETE"),
        ("no replace", "does not replace"),
        ("no delete", "does not delete"),
    ],
)
async def test_a_bucket_that_ignores_a_condition_is_refused(postgres_conninfo: str, ignored: str, said: str) -> None:
    objects: dict[str, Held] = {}
    bucket = _Ignores(objects)
    bucket.ignored = ignored
    async with Catalog(functools.partial(_answers, postgres_conninfo), claim_seconds=900) as catalog:
        store = SharedPoolStore(catalog, bucket, label="pool", compression="none")
        for _ in range(2):
            with pytest.raises(BucketFault, match=said):
                await store.claim()
            assert objects == {}
        # The same database serves once the bucket does.
        bucket.ignored = ""
        await store.claim()
    assert list(objects) == [ID_OBJECT]


async def test_the_conditions_are_tried_once_for_each_store(postgres_conninfo: str) -> None:
    objects: dict[str, Held] = {}
    tried: list[str] = []

    async def seam(_step: str, name: str, request: Request) -> Any:
        tried.append(name)
        return await request()

    for turn in range(2):
        tried.clear()
        async with Catalog(functools.partial(_answers, postgres_conninfo), claim_seconds=900) as catalog:
            await SharedPoolStore(catalog, Wire(objects, seam), label="pool", compression="none").claim()
        assert any(name.startswith("conditions-") for name in tried) is (turn == 0)


async def test_machines_that_start_at_once_agree_on_the_id(postgres_conninfo: str) -> None:
    objects: dict[str, Held] = {}

    async def start() -> None:
        async with machine(postgres_conninfo, objects):
            pass

    async with anyio.create_task_group() as tg:
        for _ in range(6):
            tg.start_soon(start)
    async with machine(postgres_conninfo, objects) as store:
        known = await store.catalog.bucket_id()
    assert known is not None
    assert known.written
    assert objects[ID_OBJECT].body.decode().strip() == known.bucket_id


# ── A catalog that does not answer ──────────────────────────────────


HASTY = Limits(answer=1.0)
"""Only while a server that says nothing is asked: on a busy host an answer can take longer."""


def _catalog(conninfo: str) -> SharedCatalog:
    async def ask() -> str:
        return conninfo

    return SharedCatalog(ask, limits=PATIENT)


async def test_a_statement_has_a_limit_and_the_next_one_goes_on(postgres_conninfo: str) -> None:
    async with _catalog(postgres_conninfo) as catalog:
        async with catalog._session() as session:  # noqa: SLF001 -- what the server was told
            assert await session.fetchone("SHOW statement_timeout") == ("90s",)
            assert await session.fetchone("SHOW lock_timeout") == ("80s",)
        for server, client, said in ((500, PATIENT, "statement timeout"), (0, HASTY, "no answer")):
            async with catalog._session() as session:  # noqa: SLF001 -- as above
                await session.execute(f"SET statement_timeout = {server}")
            catalog.limits = client
            async with catalog._session() as session:  # noqa: SLF001 -- no public statement is slow
                with pytest.raises(DatabaseError, match=said):
                    await session.execute("SELECT pg_sleep(300)")
            catalog.limits = PATIENT
            assert await catalog.now() > 0


async def test_a_session_that_the_server_ended_is_opened_again(postgres_conninfo: str) -> None:
    async with _catalog(postgres_conninfo) as catalog:
        await catalog.now()
        async with await psycopg.AsyncConnection.connect(postgres_conninfo, autocommit=True) as conn:
            await conn.execute(
                "SELECT pg_terminate_backend(pid) FROM pg_stat_activity"
                " WHERE datname = current_database() AND pid <> pg_backend_pid()"
            )
        with pytest.raises(CatalogGone):
            await catalog.now()
        assert await catalog.now() > 0


@pytest.mark.parametrize("at", ["a statement", "the COMMIT"])
async def test_a_server_that_freezes_holds_nobody(postgres_conninfo: str, at: str) -> None:
    """No limit of the server helps then. An unknown COMMIT is told apart from a statement that did nothing for certain."""
    async with _catalog(postgres_conninfo) as catalog:
        async with catalog._session() as session:  # noqa: SLF001 -- the process that serves it
            row = await session.fetchone("SELECT pg_backend_pid()")
        assert row is not None
        pid = int(row[0])
        catalog.limits = HASTY
        try:
            with anyio.fail_after(110):
                if at == "a statement":
                    os.kill(pid, signal.SIGSTOP)
                    with pytest.raises(CatalogGone):
                        await catalog.now()
                else:
                    with pytest.raises(CommitUnknown):
                        async with catalog._transaction() as session:  # noqa: SLF001 -- to stop before its end
                            await session.fetchone("SELECT 1")
                            os.kill(pid, signal.SIGSTOP)
                # A new connection.
                catalog.limits = PATIENT
                assert await catalog.now() > 0
        finally:
            os.kill(pid, signal.SIGCONT)


async def test_each_connection_asks_for_its_login() -> None:
    asked: list[int] = []

    async def ask() -> str:
        asked.append(1)
        return "host=/nonexistent dbname=none"

    for _ in range(2):
        with pytest.raises(CatalogGone):
            async with SharedCatalog(ask, limits=Limits(connect=1.0)):
                pass
    assert len(asked) == 2
