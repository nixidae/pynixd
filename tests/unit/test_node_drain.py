"""The builds on a builder whose node goes have a limited time, and then start again elsewhere.

A node builder that is evicted from a cordoned node ended its builds first, for up to an hour. nixidae/nixidae#2199.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, cast

import anyio
import pytest

from nix_daemon_protocol.ids import LOCAL_STORE_ID, RequestId, StoreId
from pynixd.config import PynixdSettings
from pynixd.context import PynixdContext
from pynixd.provisioning.kubernetes import NodeCache
from pynixd.reverse_server import let_go, reverse_spec
from pynixd.scheduler import Scheduler
from pynixd.store.reverse import ReverseStore
from tests.functional.mock_store import MockStore
from tests.unit.test_local_build_slots import _options, _request

if TYPE_CHECKING:
    from pynixd.build_queue import QueuedBuild
    from pynixd.store import Store

type Manifest = dict[str, Any]  # the API server's JSON


def _node(name: str = "n1", *, cordoned: bool = False) -> Manifest:
    return {
        "metadata": {"name": name, "annotations": {}},
        "spec": {"unschedulable": cordoned},
        "status": {"conditions": [{"type": "Ready", "status": "True"}]},
    }


def _store(cache: NodeCache, node: str = "n1", store_id: str = "builder") -> ReverseStore:
    spec = reverse_spec({"systems": ["x86_64-linux"], "node": {"name": node}}, store_id)
    return ReverseStore(spec, cast("Any", object()), cache)


def _cache(*nodes: Manifest) -> NodeCache:
    cache = NodeCache()
    cache.replace(nodes, 0.0)
    return cache


@pytest.mark.anyio
async def test_the_time_counts_from_the_cordon_and_starts_again_after_an_uncordon() -> None:
    cache = _cache(_node())
    store = _store(cache)
    over = anyio.Event()

    async def wait() -> None:
        await store.node_gone_for(0.2)
        over.set()

    with anyio.fail_after(5):
        async with anyio.create_task_group() as tg:
            tg.start_soon(wait)
            await anyio.sleep(0.3)
            assert not over.is_set(), "it counted while the node took pods"
            cache.apply("MODIFIED", _node(cordoned=True))
            await anyio.sleep(0.05)
            cache.apply("MODIFIED", _node())
            await anyio.sleep(0.3)
            assert not over.is_set(), "it counted on after the uncordon"
            cache.apply("MODIFIED", _node(cordoned=True))
            await over.wait()


class _Leaving(MockStore):
    """A builder's store, whose node goes when the test says so."""

    def __init__(self) -> None:
        super().__init__("builder", feature_matrix={"x86_64-linux": set()})
        self.over = anyio.Event()

    async def node_gone_for(self, seconds: float) -> None:
        del seconds
        await self.over.wait()


async def _building(store: MockStore) -> tuple[Scheduler, QueuedBuild, anyio.CancelScope]:
    local = MockStore(LOCAL_STORE_ID, feature_matrix={"x86_64-linux": set()})
    stores: dict[StoreId, Store] = {LOCAL_STORE_ID: local, StoreId(store.store_id): store}
    scheduler = Scheduler(PynixdContext(settings=PynixdSettings(), _stores=stores))
    build_id, _ = await scheduler.queue.enqueue(
        _request("0"), from_goal_path=True, goal_request_id=RequestId(7), options=_options(1)
    )
    build = scheduler.queue.by_id[build_id]
    build.assigned_store_id = StoreId(store.store_id)
    worker = build.worker = anyio.CancelScope()
    return scheduler, build, worker


@pytest.mark.anyio
async def test_after_the_limit_the_build_goes_back_with_no_failure() -> None:
    store = _Leaving()
    scheduler, build, worker = await _building(store)

    with anyio.fail_after(5):
        async with anyio.create_task_group() as tg:
            tg.start_soon(let_go, scheduler, cast("ReverseStore", store), 600.0)
            await anyio.wait_all_tasks_blocked()
            assert not worker.cancel_called, "the build has its time"
            store.over.set()

    assert worker.cancel_called
    assert build.is_pending
    assert build.assigned_store_id is None
    assert (build.retries, build.store_failures) == (1, {})
    assert b"queued again" in build.log_bytes()


@pytest.mark.anyio
async def test_a_builder_on_a_node_that_stays_has_its_own_time() -> None:
    """An update of the DaemonSet: `drainSeconds` bounds it, on the builder's side."""
    store = _Leaving()
    scheduler, build, worker = await _building(store)
    left = anyio.Event()

    async def leave() -> None:
        await let_go(scheduler, cast("ReverseStore", store), 0.0)
        left.set()

    with anyio.fail_after(5):
        async with anyio.create_task_group() as tg:
            tg.start_soon(leave)
            await anyio.wait_all_tasks_blocked()
            assert not left.is_set()
            build.worker_ended(worker)
            await left.wait()

    assert not worker.cancel_called
    assert build.retries == 0
