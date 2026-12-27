"""The statements over `PynixdLink` (`pynixd_store/sql/links.py`) on both engines. nixidae/nixidae#1937."""

from __future__ import annotations

import gc
import threading
from typing import TYPE_CHECKING

import anyio.to_thread

from pynixd_store import links_tables
from pynixd_store.db_migrations import LINK_TABLE
from pynixd_store.utils import nix32_decode, nix32_encode

if TYPE_CHECKING:
    import pytest

    from pynixd_store.local_store_db import LocalStoreDB

ONE = nix32_encode(bytes([1]) * 32)
TWO = nix32_encode(bytes([2]) * 32)
BIG_INODE = (1 << 62) + 7
"""Inode numbers use all 64 bits on some file systems; both engines keep one this large."""


async def test_a_row_names_the_entry_of_its_inode(store_db: LocalStoreDB) -> None:
    links = store_db.links
    await links.record([(5, ONE), (BIG_INODE, TWO)])
    assert await links.named([5, BIG_INODE, 99]) == {5: ONE, BIG_INODE: TWO}
    assert await links.count() == 2


async def test_a_new_entry_of_an_inode_takes_its_row(store_db: LocalStoreDB) -> None:
    links = store_db.links
    await links.record([(5, ONE)])
    await links.record([(5, TWO)])
    assert await links.named([5]) == {5: TWO}


async def test_forget_drops_only_a_row_that_still_names_the_entry(store_db: LocalStoreDB) -> None:
    """A placement may give the inode a new entry between the collector's unlink and its forget."""
    links = store_db.links
    await links.record([(5, TWO), (6, ONE)])
    await links.forget([(5, ONE), (6, ONE)])
    assert await links.named([5, 6]) == {5: TWO}


async def test_a_name_no_optimiser_made_gets_no_row(store_db: LocalStoreDB) -> None:
    links = store_db.links
    await links.record([(5, "unused"), (6, "z" * 52), (7, ONE)])
    assert await links.named([5, 6, 7]) == {7: ONE}


async def test_a_thread_records_a_whole_listing(store_db: LocalStoreDB) -> None:
    links = store_db.links
    await links.record([(5, ONE)])
    await anyio.to_thread.run_sync(links.record_all, iter([(5, ONE), (6, TWO), (BIG_INODE, ONE), (7, "unused")]))
    assert await links.named([5, 6, 7, BIG_INODE]) == {5: ONE, 6: TWO, BIG_INODE: ONE}


async def test_a_listing_converts_only_the_entries_with_no_row(
    store_db: LocalStoreDB, monkeypatch: pytest.MonkeyPatch
) -> None:
    """One missing row of a large store made each collection decode and write every row again (#2169)."""
    count = 200_000
    links = store_db.links
    async with store_db.transaction() as session:
        await session.executemany(
            session.sql.links.record, ({"inode": inode, "digest": bytes(32)} for inode in range(1, count))
        )
    decoded: list[str] = []

    def decode(name: str) -> bytes:
        decoded.append(name)
        return nix32_decode(name)

    monkeypatch.setattr(links_tables, "nix32_decode", decode)
    collections: list[int] = []

    def collected(phase: str, info: dict[str, int]) -> None:
        if phase == "start":
            collections.append(info["generation"])

    zero = nix32_encode(bytes(32))
    listing = ((inode, ONE if inode == count else zero) for inode in range(1, count + 1))
    gc.collect()
    gc.callbacks.append(collected)
    try:
        await anyio.to_thread.run_sync(links.record_all, listing)
    finally:
        gc.callbacks.remove(collected)

    assert decoded == [ONE]
    assert await links.named([1, count]) == {1: zero, count: ONE}
    assert await links.count() == count
    # A container per entry starts one for each few thousand entries.
    assert len(collections) < 10, collections


async def test_a_database_that_refuses_costs_rows_and_no_collection(store_db: LocalStoreDB) -> None:
    """The index only saves a listing of `.links`: an error here ended the collection that asked."""
    async with store_db.transaction() as session:
        await session.execute(f"DROP TABLE {LINK_TABLE}")
    links = store_db.links
    await links.record([(5, ONE)])
    await links.forget([(5, ONE)])
    await anyio.to_thread.run_sync(links.record_all, iter([(5, ONE)]))
    assert await links.named([5]) == {}
    assert await links.count() is None


async def test_a_collection_s_links_convert_off_the_loop(
    store_db: LocalStoreDB, monkeypatch: pytest.MonkeyPatch
) -> None:
    """nixidae/nixidae#2151: a collection's names and digests, converted on the loop, stalled it 3 s for each call."""
    on: set[int] = set()

    def spy(name: str) -> None:
        convert = getattr(links_tables, name)

        def call(rows: object) -> object:
            on.add(threading.get_ident())
            return convert(rows)

        monkeypatch.setattr(links_tables, name, call)

    spy("_rows")
    spy("_names")
    monkeypatch.setattr(links_tables, "_LOOP_ROWS", 2)
    monkeypatch.setattr(links_tables, "_TRANSACTION_ROWS", 2)
    entries = {inode: nix32_encode(bytes([inode]) * 32) for inode in range(1, 6)}
    links = store_db.links
    await links.record([*entries.items()])
    assert await links.named(entries) == entries
    await links.forget([*entries.items()])
    assert await links.count() == 0
    assert on, "nothing was converted"
    assert threading.get_ident() not in on
