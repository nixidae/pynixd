"""The scheduler keeps one builder for each id, for the builder's whole life (`pynixd/builders.py`)."""

from __future__ import annotations

from typing import TYPE_CHECKING

from nix_daemon_protocol.ids import LOCAL_STORE_ID, StoreId
from pynixd.config import PynixdSettings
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


def test_a_reconnect_keeps_the_builder_and_swaps_its_store() -> None:
    """A reverse builder that dials in again is a new store object under the same id (`instance.py`)."""
    scheduler, stores = _scheduler()
    builder = scheduler.stores[REMOTE]
    again = stores[REMOTE] = _store(REMOTE)
    assert scheduler.stores[REMOTE] is builder
    assert builder.store is again


def test_a_reconnect_keeps_what_the_scheduler_decided_and_reads_the_new_machine() -> None:
    """A drain and a disk-full hold are the scheduler's and outlive the connection; what the machine says is new.

    The reverse spec comes from the new registration (`reverse_server.py`), so its features may differ.
    """
    scheduler, stores = _scheduler()
    builder = scheduler.stores[REMOTE]
    builder.draining = True
    builder.disk_full_until = 100.0
    again = stores[REMOTE] = MockStore(REMOTE, feature_matrix={"aarch64-linux": {"kvm"}})
    again.mandatory_features = frozenset({"kvm"})
    assert scheduler.stores[REMOTE] is builder
    assert builder.draining
    assert builder.disk_full_until == 100.0
    assert builder.feature_matrix == {"aarch64-linux": {"kvm"}}
    assert builder.mandatory_features == {"kvm"}
    assert not builder.supports_derivation("x86_64-linux", {"kvm"})
    assert builder.supports_derivation("aarch64-linux", {"kvm"})


def test_a_removed_store_drops_its_builder() -> None:
    scheduler, stores = _scheduler()
    builder = scheduler.stores[REMOTE]
    builder.draining = True
    del stores[REMOTE]
    assert REMOTE not in scheduler.stores
    stores[REMOTE] = _store(REMOTE)
    assert scheduler.stores[REMOTE] is not builder
    assert not scheduler.stores[REMOTE].draining


def test_the_allocator_ranks_the_builder_the_scheduler_holds() -> None:
    scheduler, stores = _scheduler()
    joined = stores[StoreId("joined")] = _store("joined")
    scheduler.on_store_added(joined)
    assert scheduler.allocator.stores[StoreId("joined")] is scheduler.stores[StoreId("joined")]
