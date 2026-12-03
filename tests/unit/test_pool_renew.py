"""A reconnect renews a pool: it must not cut a transfer on a connection that already works.

On sg1 (2026-12-03) a node's store lost central to a restart and scheduled a reconnect. Before the reconnect's
backoff ended, a new connection to the restarted central was carrying a NAR. The reconnect closed every
connection, and the substitution failed with "348436 bytes read on a total of 1048576 expected bytes".
"""

from __future__ import annotations

import pytest

from pynixd.store.pool import ConnectionPool
from tests.unit.test_pool_lifetime import FakeConnection, make_pool


def _pool_with(busy: FakeConnection, idle: FakeConnection) -> ConnectionPool:
    pool = make_pool(300.0)
    pool.all_conns.extend([busy, idle])
    pool.idle_conns.append((idle, idle.opened_at))
    return pool


@pytest.mark.anyio
async def test_renew_closes_an_idle_connection_and_leaves_a_busy_one_running() -> None:
    busy, idle = FakeConnection("busy"), FakeConnection("idle")
    pool = _pool_with(busy, idle)

    await pool.renew()

    assert idle.closed
    assert not busy.closed
    assert pool.idle_conns == []


@pytest.mark.anyio
async def test_a_busy_connection_closes_when_it_comes_back_after_renew() -> None:
    busy, idle = FakeConnection("busy"), FakeConnection("idle")
    pool = _pool_with(busy, idle)

    async with pool._background.running():
        await pool.renew()
        await pool._give_back(busy)

    assert busy.closed
    assert busy not in pool.all_conns
    assert pool.idle_conns == []


@pytest.mark.anyio
async def test_a_connection_made_after_renew_is_kept() -> None:
    pool = make_pool(300.0)
    await pool.renew()
    fresh = FakeConnection("fresh")
    pool.all_conns.append(fresh)

    async with pool._background.running():
        await pool._give_back(fresh)

    assert not fresh.closed
    assert [conn for conn, _ in pool.idle_conns] == [fresh]
