"""`ConnectionPool.close` reports what it closes under a caller: a connection in use, and an idle one
that is dirty. The `left-connection` invariant (`tests/_conftest/invariants.py`) reads both."""

from __future__ import annotations

from collections.abc import MutableMapping
from typing import Any

import pytest
from structlog.testing import capture_logs

from pynixd.store.pool import CLOSING_DIRTY_IDLE, CLOSING_IN_USE
from tests.unit.test_pool_lifetime import FakeConnection, make_pool

pytestmark = pytest.mark.anyio


def _events(logs: list[MutableMapping[str, Any]]) -> list[object]:
    return [entry["event"] for entry in logs]


async def test_closing_under_a_caller_is_reported() -> None:
    pool = make_pool(300.0)
    async with pool.acquire() as conn:
        conn.op_log.append("wopQueryPathInfo")
        with capture_logs() as logs:
            await pool.close()
    [event] = [entry for entry in logs if entry["event"] == CLOSING_IN_USE]
    assert event["active"] == 1
    assert event["op_logs"] == ["wopQueryPathInfo"]


async def test_a_dirty_idle_connection_is_reported_at_close() -> None:
    pool = make_pool(300.0)
    conn = FakeConnection("idle")
    conn.dirty = True
    pool.all_conns.append(conn)
    pool.idle_conns.append((conn, 0.0))
    with capture_logs() as logs:
        await pool.close()
    assert _events(logs) == [CLOSING_DIRTY_IDLE]
    assert conn.closed


async def test_a_clean_close_reports_nothing() -> None:
    pool = make_pool(300.0)
    conn = FakeConnection("idle")
    pool.all_conns.append(conn)
    pool.idle_conns.append((conn, 0.0))
    with capture_logs() as logs:
        await pool.close()
    assert _events(logs) == []
