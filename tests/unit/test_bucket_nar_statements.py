"""The statements over `PynixdBucketNar` (`pynixd_store/sql/bucket_nar.py`) on both engines. nixidae/nixidae#1845."""

from __future__ import annotations

from typing import TYPE_CHECKING

import anyio

from pynixd_store import register
from pynixd_store.bucket_id_tables import CatalogId
from pynixd_store.bucket_nar_tables import BucketNar, HeldObject

if TYPE_CHECKING:
    from pynixd_store.local_store_db import LocalStoreDB

HELLO = "/nix/store/00000000000000000000000000000002-hello"
TWIN = "/nix/store/00000000000000000000000000000003-twin"
LOST = "/nix/store/00000000000000000000000000000004-lost"
URL = "nar/1111.nar.xz"
FILE_HASH = "sha256:0000000000000000000000000000000000000000000000000000"


def _registration(path: str) -> register.Registration:
    return register.Registration(
        path=path,
        nar_hash=bytes([0x11]) * 32,
        registration_time=1_700_000_000,
        deriver=None,
        nar_size=1 << 33,
        ultimate=False,
        sigs=(),
        ca=None,
        references=frozenset(),
        derivation_outputs={},
    )


async def test_a_row_has_no_file_until_the_object_is_stored(store_db: LocalStoreDB) -> None:
    tables = store_db.bucket_nar
    await tables.intend(HELLO, URL, "xz")
    assert await tables.find(HELLO) == BucketNar(URL, "xz", None, None)
    assert await tables.stored_at(URL) is None

    await tables.stored(HELLO, BucketNar(URL, "xz", FILE_HASH, 1 << 34))
    assert await tables.find(HELLO) == BucketNar(URL, "xz", FILE_HASH, 1 << 34)
    assert await tables.stored_at(URL) == BucketNar(URL, "xz", FILE_HASH, 1 << 34)


async def test_a_second_intent_starts_again(store_db: LocalStoreDB) -> None:
    tables = store_db.bucket_nar
    await tables.intend(HELLO, URL, "xz")
    await tables.stored(HELLO, BucketNar(URL, "xz", FILE_HASH, 7))
    await tables.intend(HELLO, "nar/2222.nar", "none")
    assert await tables.find(HELLO) == BucketNar("nar/2222.nar", "none", None, None)


async def test_sharers_count_the_other_paths_of_an_object(store_db: LocalStoreDB) -> None:
    tables = store_db.bucket_nar
    await tables.intend(HELLO, URL, "xz")
    await tables.intend(TWIN, URL, "xz")
    assert await tables.sharers(URL, HELLO) == 1
    await tables.forget(TWIN)
    assert await tables.sharers(URL, HELLO) == 0
    assert await tables.find(TWIN) is None


async def test_unfinished_rows_are_those_of_paths_not_valid(store_db: LocalStoreDB) -> None:
    tables = store_db.bucket_nar
    await store_db.nix.register_valid_paths([_registration(HELLO)])
    for path in (HELLO, TWIN, LOST):
        await tables.intend(path, URL, "xz")
    assert await tables.unfinished() == [(TWIN, URL), (LOST, URL)]


async def test_no_read_waits_for_a_writer(store_db: LocalStoreDB) -> None:
    """The search for unfinished rows reads every row: under the write lock, it kept each writer out for 5 s on sg1."""
    tables = store_db.bucket_nar
    await tables.intend(LOST, URL, "xz")
    await tables.stored(LOST, BucketNar(URL, "xz", FILE_HASH, 7))
    await store_db.bucket_id.intend("mine")
    # Another task: one task may not read inside its own write.
    async with anyio.create_task_group() as tg:
        locked, done = anyio.Event(), anyio.Event()

        async def write() -> None:
            async with store_db.backend.transaction("a long write"):
                locked.set()
                await done.wait()

        tg.start_soon(write)
        await locked.wait()
        with anyio.fail_after(20):
            assert await tables.unfinished() == [(LOST, URL)]
            assert await tables.find(LOST) == await tables.stored_at(URL) == BucketNar(URL, "xz", FILE_HASH, 7)
            assert await tables.sharers(URL, HELLO) == 1
            assert await store_db.bucket_id.find() == CatalogId("mine", written=False)
        done.set()


async def test_usage_counts_an_object_once_and_rounds_each_file_up(store_db: LocalStoreDB) -> None:
    tables = store_db.bucket_nar
    assert await tables.usage() == (0, 0)
    for path in (HELLO, TWIN):
        await tables.intend(path, URL, "xz")
    # An add in flight has no size yet.
    assert await tables.usage() == (0, 0)
    for path in (HELLO, TWIN):
        await tables.stored(path, BucketNar(URL, "xz", FILE_HASH, (1 << 34) + 1))
    await tables.intend(LOST, "nar/2222.nar", "none")
    await tables.stored(LOST, BucketNar("nar/2222.nar", "none", FILE_HASH, 4096))
    # Two NAR objects and three narinfos.
    assert await tables.usage() == (5, (1 << 34) + 4096 + 4096 + 3 * 4096)


async def test_holders_name_each_stored_object_and_how_many_paths_it_has(store_db: LocalStoreDB) -> None:
    tables = store_db.bucket_nar
    for path in (HELLO, TWIN, LOST):
        await tables.intend(path, URL, "xz")
    for path in (HELLO, TWIN):
        await tables.stored(path, BucketNar(URL, "xz", FILE_HASH, 1 << 34))
    assert await tables.holders([HELLO, LOST]) == {HELLO: HeldObject(URL, 1 << 34, 3)}
    assert await tables.holders([]) == {}
