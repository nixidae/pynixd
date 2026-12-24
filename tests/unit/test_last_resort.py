"""A borrowed builder builds what no other store can, and nothing else.

User, 2026-10-22: the nix-community aarch64 builders are "only used as a
last resort (for capability not offloading)". nixidae/nixidae#1018.
"""

from __future__ import annotations

import time

import pytest

from nix_daemon_protocol.ids import LOCAL_STORE_ID, StoreId
from pynixd.allocator import BuildAllocator, TelemetryStoreRanker
from pynixd.config import StoreRankingSettings
from pynixd.psi import DiskSpace, SystemHealth
from tests._conftest.placement import FakeBuild, FakeMonitor, FakeStore

DARWIN = StoreId("darwin-build-box")
GIB = 1024**3


class Store(FakeStore):
    def __init__(
        self, store_id: StoreId, systems: set[str], *, last_resort: bool = False, free: int = 100 * GIB
    ) -> None:
        disk = DiskSpace(free_bytes=free, total_bytes=100 * GIB)
        super().__init__(
            store_id, systems=systems, last_resort=last_resort, monitor=FakeMonitor(SystemHealth(disk=disk))
        )

    def supports_derivation(self, system: str, features: set[str]) -> bool:
        # Every machine takes `builtin`, as `machines.cc:42` says.
        return system == "builtin" or super().supports_derivation(system, features)


def _rank(platform: str, *, local_free: int = 100 * GIB, failed_on: set[StoreId] | None = None) -> list[StoreId]:
    build = FakeBuild.on(platform)
    build.failed_on = frozenset(failed_on or ())
    return _ranked(build, local_free=local_free)


def _ranked(build: FakeBuild, *, local_free: int = 100 * GIB, own_pods: bool = False) -> list[StoreId]:
    local = Store(LOCAL_STORE_ID, {"x86_64-linux"}, free=local_free)
    darwin = Store(DARWIN, {"aarch64-darwin"}, last_resort=True)
    darwin.own_pods = own_pods
    ranker = TelemetryStoreRanker(StoreRankingSettings())
    allocator = BuildAllocator({LOCAL_STORE_ID: local, DARWIN: darwin}, local, ranker)
    return [candidate.store_id for candidate in allocator.rank_stores(build, {})]


def test_builds_what_only_it_can() -> None:
    assert _rank("aarch64-darwin") == [DARWIN]


def test_takes_no_builtin_work_from_a_store_that_can_do_it() -> None:
    assert _rank("builtin") == [LOCAL_STORE_ID]


def test_a_full_regular_store_means_wait_not_move() -> None:
    """Capability, not load: the local store can build it, so the build waits."""
    assert _rank("builtin", local_free=GIB) == []


def test_takes_a_build_every_regular_store_failed() -> None:
    assert _rank("builtin", failed_on={LOCAL_STORE_ID}) == [DARWIN]


@pytest.mark.parametrize(
    ("leaves_machine", "wait_left", "own_pods", "stores"),
    [
        (False, None, True, [LOCAL_STORE_ID]),
        (False, 60.0, True, [LOCAL_STORE_ID]),
        (False, -1.0, True, [LOCAL_STORE_ID, DARWIN]),
        (True, None, True, [LOCAL_STORE_ID, DARWIN]),
        (False, -1.0, False, [LOCAL_STORE_ID]),
        (True, None, False, [LOCAL_STORE_ID]),
    ],
)
def test_only_build_pods_take_a_build_that_memory_keeps_off_the_regular_stores(
    leaves_machine: bool, wait_left: float | None, own_pods: bool, stores: list[StoreId]
) -> None:
    build = FakeBuild.on("builtin")
    build.leaves_machine = leaves_machine
    build.last_resort_from = None if wait_left is None else time.monotonic() + wait_left
    assert sorted(_ranked(build, own_pods=own_pods)) == sorted(stores)


AARCH64 = "aarch64-linux"
MACBOOK = StoreId("macbook")


def _rank_emulated(platform: str, *, native: bool = True) -> list[StoreId]:
    """The local store runs aarch64-linux under binfmt: last resort for that system only."""
    local = FakeStore(
        LOCAL_STORE_ID,
        systems={"x86_64-linux", AARCH64},
        last_resort_systems=frozenset({AARCH64}),
        monitor=FakeMonitor(SystemHealth(disk=DiskSpace(free_bytes=100 * GIB, total_bytes=100 * GIB))),
    )
    stores: dict[StoreId, FakeStore] = {LOCAL_STORE_ID: local}
    if native:
        stores[MACBOOK] = Store(MACBOOK, {AARCH64})
    allocator = BuildAllocator(stores, local, TelemetryStoreRanker(StoreRankingSettings()))
    return [candidate.store_id for candidate in allocator.rank_stores(FakeBuild.on(platform), {})]


def test_a_native_builder_takes_the_emulated_system() -> None:
    assert _rank_emulated(AARCH64) == [MACBOOK]


def test_the_emulated_system_builds_here_with_no_native_builder() -> None:
    assert _rank_emulated(AARCH64, native=False) == [LOCAL_STORE_ID]


def test_other_systems_rank_as_usual() -> None:
    assert _rank_emulated("x86_64-linux") == [LOCAL_STORE_ID]


def _rank_penalised(platform: str) -> list[StoreId]:
    """`dynhetz` takes aarch64-linux, but ranks under the MacBook for it alone."""
    dynhetz = Store(StoreId("dynhetz"), {"x86_64-linux", AARCH64})
    dynhetz.system_score_penalty = {AARCH64: 500.0}
    macbook = Store(MACBOOK, {AARCH64})
    local = Store(LOCAL_STORE_ID, {"x86_64-linux"})
    stores: dict[StoreId, FakeStore] = {LOCAL_STORE_ID: local, dynhetz.store_id: dynhetz, MACBOOK: macbook}
    allocator = BuildAllocator(stores, local, TelemetryStoreRanker(StoreRankingSettings()))
    return [candidate.store_id for candidate in allocator.rank_stores(FakeBuild.on(platform), {})]


def test_a_system_penalty_ranks_the_store_under_the_others() -> None:
    assert _rank_penalised(AARCH64) == [MACBOOK, StoreId("dynhetz")]


def test_a_system_penalty_leaves_other_systems_alone() -> None:
    assert _rank_penalised("x86_64-linux")[0] == StoreId("dynhetz")
