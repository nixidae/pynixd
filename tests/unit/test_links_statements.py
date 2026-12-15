"""The statements over `PynixdLink` (`pynixd_store/sql/links.py`) on both engines. nixidae/nixidae#1937."""

from __future__ import annotations

from typing import TYPE_CHECKING

import anyio.to_thread

from pynixd_store.utils import nix32_encode

if TYPE_CHECKING:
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
    await anyio.to_thread.run_sync(links.record_all, iter([(5, TWO), (6, ONE), (7, "unused")]))
    assert await links.named([5, 6, 7]) == {5: TWO, 6: ONE}
