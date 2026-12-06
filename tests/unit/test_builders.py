"""The scheduler keeps one builder for each id, for the builder's whole life (`pynixd/builders.py`)."""

from __future__ import annotations

from typing import TYPE_CHECKING

from nix_daemon_protocol.ids import LOCAL_STORE_ID, StoreId
from pynixd.builders import PodBuilder
from pynixd.config import BuildPodStoreSpec, PynixdSettings
from pynixd.context import PynixdContext
from pynixd.scheduler import Scheduler
from tests.functional.mock_store import MockStore

if TYPE_CHECKING:
    from pynixd.store import Store

REMOTE = StoreId("remote")


def _store(store_id: str) -> MockStore:
    return MockStore(store_id, feature_matrix={"x86_64-linux": set()})


def _scheduler() -> tuple[Scheduler, dict[StoreId, Store]]:
    stores: dict[StoreId, Store] = {LOCAL_STORE_ID: _store(LOCAL_STORE_ID), REMOTE: _store(REMOTE)}
    return Scheduler(PynixdContext(settings=PynixdSettings(), _stores=stores)), stores


def test_a_store_has_one_builder_over_every_read() -> None:
    scheduler, stores = _scheduler()
    builder = scheduler.stores[REMOTE]
    assert scheduler.stores[REMOTE] is builder
    assert builder.store is stores[REMOTE]
    assert builder.builds_into is stores[REMOTE]


def test_the_local_builder_builds_into_the_local_store() -> None:
    scheduler, stores = _scheduler()
    assert scheduler.local_builder is not None
    assert scheduler.stores[LOCAL_STORE_ID] is scheduler.local_builder
    assert scheduler.local_builder.builds_into is stores[LOCAL_STORE_ID]


def test_the_executor_knows_the_local_builder_by_identity() -> None:
    """`builder_options` and the signing condition ask `is local_builder`; a store in place of a builder never is."""
    scheduler, _ = _scheduler()
    assert scheduler.executor.local_builder is scheduler.stores[LOCAL_STORE_ID]


def test_another_store_object_under_an_id_is_another_builder() -> None:
    """The scheduler never hands a builder's drain or disk-full hold to a store it was not decided for."""
    scheduler, stores = _scheduler()
    builder = scheduler.stores[REMOTE]
    builder.draining = True
    again = stores[REMOTE] = _store(REMOTE)
    assert scheduler.stores[REMOTE] is not builder
    assert scheduler.stores[REMOTE].store is again
    assert not scheduler.stores[REMOTE].draining


def test_a_removed_store_drops_its_builder() -> None:
    scheduler, stores = _scheduler()
    builder = scheduler.stores[REMOTE]
    builder.draining = True
    del stores[REMOTE]
    assert REMOTE not in scheduler.stores
    stores[REMOTE] = _store(REMOTE)
    assert scheduler.stores[REMOTE] is not builder
    assert not scheduler.stores[REMOTE].draining


async def test_a_store_removed_and_added_again_gets_a_new_builder_that_takes_builds() -> None:
    """A reverse builder that dials in again is removed, then added (`reverse_server.py`); the drain is the old one's.

    No placement pass reads `stores` between the two, so only the removal itself can drop the builder.
    """
    scheduler, stores = _scheduler()
    old = scheduler.stores[REMOTE]
    await scheduler.drain_store(REMOTE, drain_timeout=0)
    del stores[REMOTE]
    scheduler.forget_store(REMOTE)
    again = stores[REMOTE] = _store(REMOTE)
    scheduler.on_store_added(again)
    builder = scheduler.allocator.stores[REMOTE]
    assert builder is not old
    assert not builder.draining


def test_the_allocator_ranks_the_builder_the_scheduler_holds() -> None:
    scheduler, stores = _scheduler()
    joined = stores[StoreId("joined")] = _store("joined")
    scheduler.on_store_added(joined)
    assert scheduler.allocator.stores[StoreId("joined")] is scheduler.stores[StoreId("joined")]


def test_a_build_pod_store_gets_a_pod_builder_the_executor_sends_to_pods() -> None:
    """A pod's outputs come in as a remote's: the builder builds into its own store, never the local one, or the
    executor's checks `is local_builder` sign nothing and pass the client's cores and post-build hook through."""
    scheduler, stores = _scheduler()
    pods = stores[StoreId("pods")] = BuildPodStoreSpec(templates=["buildpod"], central_host="10.0.0.1").to_store("pods")

    builder = scheduler.stores[StoreId("pods")]

    assert isinstance(builder, PodBuilder)
    assert builder.pods is pods
    assert builder.builds_into is not stores[LOCAL_STORE_ID]
    assert builder is not scheduler.executor.local_builder
    assert scheduler.executor._pods(builder) is builder  # noqa: SLF001 -- the dispatch is the unit under test
    assert scheduler.executor._pods(scheduler.stores[REMOTE]) is None  # noqa: SLF001 -- as above
