"""The statements over `PynixdUnsynced` (`pynixd_store/sql/unsynced.py`) on both engines. nixidae/nixidae#2404."""

from __future__ import annotations

from contextlib import asynccontextmanager
from dataclasses import replace
from typing import TYPE_CHECKING

import pytest

from pynixd_store.register import Registration, RegistrationError

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

    from pynixd_store.database import Session
    from pynixd_store.local_store_db import LocalStoreDB

HELLO = "/nix/store/00000000000000000000000000000000-hello"
LIBC = "/nix/store/11111111111111111111111111111111-libc"
OTHER = "/nix/store/22222222222222222222222222222222-other"


def _registration(path: str, *references: str) -> Registration:
    return Registration(
        path=path,
        nar_hash=bytes(32),
        registration_time=1,
        deriver=None,
        nar_size=100,
        ultimate=False,
        sigs=(),
        ca=None,
        references=frozenset(references),
        derivation_outputs={},
    )


async def test_a_path_has_its_row_with_its_registration(store_db: LocalStoreDB) -> None:
    await store_db.nix.register_valid_paths([_registration(LIBC)])
    assert await store_db.unsynced.newest() is None
    await store_db.nix.register_valid_paths([_registration(HELLO, LIBC)], unsynced=[HELLO])
    assert await store_db.unsynced.paths() == [HELLO]
    assert await store_db.unsynced.count() == 1


async def test_a_refused_registration_leaves_no_row(store_db: LocalStoreDB) -> None:
    with pytest.raises(RegistrationError):
        await store_db.nix.register_valid_paths([_registration(HELLO, LIBC)], unsynced=[HELLO])
    assert await store_db.unsynced.count() == 0


async def test_a_step_keeps_the_rows_that_came_during_its_syncfs(store_db: LocalStoreDB) -> None:
    await store_db.nix.register_valid_paths([_registration(LIBC)], unsynced=[LIBC])
    newest = await store_db.unsynced.newest()
    assert newest is not None
    await store_db.nix.register_valid_paths([_registration(HELLO)], unsynced=[HELLO])
    await store_db.unsynced.synced(newest)
    assert await store_db.unsynced.paths() == [HELLO]


async def test_a_repair_during_a_syncfs_keeps_its_row(store_db: LocalStoreDB) -> None:
    """The repaired path keeps its old ``ValidPaths.id``, below the one that the step read."""
    await store_db.nix.register_valid_paths([_registration(LIBC)], unsynced=[LIBC])
    await store_db.nix.register_valid_paths([_registration(HELLO)], unsynced=[HELLO])
    newest = await store_db.unsynced.newest()
    assert newest is not None
    await store_db.nix.register_valid_paths([_registration(LIBC)], unsynced=[LIBC])
    await store_db.unsynced.synced(newest)
    assert await store_db.unsynced.paths() == [LIBC]


async def test_a_number_never_comes_back(store_db: LocalStoreDB) -> None:
    """A slow step deletes up to the number it read, after a faster process emptied the table."""
    await store_db.nix.register_valid_paths([_registration(LIBC)], unsynced=[LIBC])
    slow = await store_db.unsynced.newest()
    assert slow is not None
    await store_db.unsynced.synced(slow)
    await store_db.nix.register_valid_paths([_registration(HELLO)], unsynced=[HELLO])
    await store_db.unsynced.synced(slow)
    assert await store_db.unsynced.paths() == [HELLO]


async def test_a_row_of_a_path_that_is_gone_names_nothing(store_db: LocalStoreDB) -> None:
    await store_db.nix.register_valid_paths([_registration(LIBC)], unsynced=[LIBC])
    await store_db.nix.invalidate_path(LIBC)
    assert await store_db.unsynced.paths() == []
    newest = await store_db.unsynced.newest()
    assert newest is not None
    await store_db.unsynced.synced(newest)
    assert await store_db.unsynced.count() == 0


async def test_the_newest_path_comes_first_and_once(store_db: LocalStoreDB) -> None:
    """A referrer is checked before the path it refers to."""
    await store_db.nix.register_valid_paths([_registration(LIBC)], unsynced=[LIBC])
    await store_db.nix.register_valid_paths([_registration(HELLO, LIBC)], unsynced=[HELLO])
    await store_db.nix.register_valid_paths([_registration(LIBC)], unsynced=[LIBC])
    assert await store_db.unsynced.paths() == [HELLO, LIBC]


async def test_a_time_adds_the_paths_registered_since(store_db: LocalStoreDB) -> None:
    """What a marker of an older pynixd asks for: its paths have no row."""
    await store_db.nix.register_valid_paths([replace(_registration(LIBC), registration_time=50)])
    await store_db.nix.register_valid_paths([_registration(HELLO)], unsynced=[HELLO])
    await store_db.nix.register_valid_paths([replace(_registration(OTHER), registration_time=10)])
    assert await store_db.unsynced.paths(since=50) == [HELLO, LIBC]


async def test_a_step_deletes_in_small_transactions(store_db: LocalStoreDB, monkeypatch: pytest.MonkeyPatch) -> None:
    """A large delete would hold SQLite's one write lock for all of its rows."""
    paths = [f"/nix/store/{number:032d}-x" for number in range(1200)]
    await store_db.nix.register_valid_paths([_registration(path) for path in paths], unsynced=paths)
    newest = await store_db.unsynced.newest()
    assert newest is not None
    left: list[int] = []
    transaction = store_db.transaction

    @asynccontextmanager
    async def counted() -> AsyncIterator[Session]:
        async with transaction() as session:
            yield session
        left.append(await store_db.unsynced.count())

    monkeypatch.setattr(store_db, "transaction", counted)
    await store_db.unsynced.synced(newest)
    assert left == [700, 200, 0]


async def test_no_step_deletes_a_row_behind_the_barrier(store_db: LocalStoreDB) -> None:
    await store_db.nix.register_valid_paths([_registration(LIBC)], unsynced=[LIBC])
    newest = await store_db.unsynced.newest()
    assert newest is not None
    await store_db.unsynced.block()
    await store_db.unsynced.block()
    await store_db.unsynced.synced(newest)
    assert (await store_db.unsynced.blocked(), await store_db.unsynced.paths()) == (True, [LIBC])
    await store_db.unsynced.unblock()
    await store_db.unsynced.synced(newest)
    assert (await store_db.unsynced.blocked(), await store_db.unsynced.count()) == (False, 0)
