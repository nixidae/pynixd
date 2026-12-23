"""`HeldBySql.recorded_of_hashes` on both engines."""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pynixd_store.local_store_db import LocalStoreDB

COLD = "s3://cold"
OTHER = "s3://other"
HELLO_BASE = "/nix/store/00000000000000000000000000000002"
TWIN_BASE = "/nix/store/00000000000000000000000000000003"
HELLO = f"{HELLO_BASE}-hello"
TWIN = f"{TWIN_BASE}-twin_1.0"


async def test_a_hash_part_finds_the_recorded_path_of_that_store_alone(store_db: LocalStoreDB) -> None:
    held_by = store_db.held_by
    await held_by.record(COLD, [HELLO, TWIN], 100)
    await held_by.record(OTHER, [HELLO], 100)
    assert await held_by.recorded_of_hashes(COLD, [HELLO_BASE], 101) == {HELLO}
    assert await held_by.recorded_of_hashes(COLD, [HELLO_BASE, TWIN_BASE], 101) == {HELLO, TWIN}
    assert await held_by.recorded_of_hashes(OTHER, [TWIN_BASE], 101) == set()
    assert await held_by.recorded_of_hashes(COLD, [HELLO_BASE[:-1]], 101) == set()
    assert await held_by.recorded_of_hashes(COLD, [], 101) == set()


async def test_a_row_as_new_as_the_answer_stays(store_db: LocalStoreDB) -> None:
    """The path may have gone up after the bucket answered that it lacked it."""
    held_by = store_db.held_by
    await held_by.record(COLD, [HELLO], 100)
    assert await held_by.recorded_of_hashes(COLD, [HELLO_BASE], 100) == set()
    assert await held_by.recorded_of_hashes(COLD, [HELLO_BASE], 101) == {HELLO}
