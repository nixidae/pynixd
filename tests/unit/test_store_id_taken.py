"""A store added at run time never takes the id of a store that serves already (nixidae/security#5).

A reverse builder names its own `store_id`. Registered by plain assignment, a builder named like a
configured store replaced it in dispatch, and its disconnect then removed the configured store.
"""

from __future__ import annotations

import pytest
import structlog.testing

from nix_daemon_protocol.ids import StoreId
from pynixd import Server
from tests.functional.mock_store import MockStore

SYSTEMS = {"x86_64-linux": set[str]()}


def _server(configured: MockStore) -> Server:
    return Server(
        stores={StoreId("local"): MockStore("local", feature_matrix=SYSTEMS), StoreId("builder"): configured},
        ssh_port=None,
        unix_path=None,
        stall_traceback_seconds=0,
    )


@pytest.mark.anyio
@pytest.mark.parametrize("taken", ["builder", "local"])
async def test_a_store_named_like_a_serving_one_is_refused(taken: str) -> None:
    configured = MockStore("builder", feature_matrix=SYSTEMS)
    with structlog.testing.capture_logs() as logs:
        async with _server(configured) as server:
            await server._stores_opened()
            local = server.ctx.stores[StoreId("local")]
            assert not await server.add_store(MockStore(taken, feature_matrix=SYSTEMS))
            assert server.ctx.stores[StoreId("builder")] is configured
            assert server.ctx.stores[StoreId("local")] is local
            await server.remove_store(StoreId("other"), drain_timeout=0, missing_ok=True)
            assert server.ctx.stores[StoreId("builder")] is configured
    assert [entry["store_id"] for entry in logs if entry["event"] == "store_id_taken"] == [taken]


@pytest.mark.anyio
async def test_a_removed_store_frees_its_id() -> None:
    async with _server(MockStore("builder", feature_matrix=SYSTEMS)) as server:
        await server._stores_opened()
        await server.remove_store(StoreId("builder"), drain_timeout=0)
        assert await server.add_store(MockStore("builder", feature_matrix=SYSTEMS))


@pytest.mark.anyio
async def test_a_free_id_is_added() -> None:
    async with _server(MockStore("builder", feature_matrix=SYSTEMS)) as server:
        await server._stores_opened()
        assert await server.add_store(MockStore("other", feature_matrix=SYSTEMS))
        assert StoreId("other") in server.ctx.stores
