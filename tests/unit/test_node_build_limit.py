"""A label on a Kubernetes node lowers how many builds its builders run: docs/design/reserved-nodes.md."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, Final, cast

import pytest
from structlog.testing import capture_logs

from nix_daemon_protocol.ids import LOCAL_STORE_ID, StoreId
from pynixd import state as state_collector
from pynixd.build_queue import BuildQueue
from pynixd.builders import Builder
from pynixd.config import KubernetesSettings, PressureSettings, PynixdSettings
from pynixd.context import PynixdContext
from pynixd.pressure import BuildLimit
from pynixd.provisioning.kubernetes import KubernetesProvider, NodeCache
from pynixd.psi import MemInfo, PsiMetric, PsiSnapshot, SystemHealth
from pynixd.reverse_server import reverse_spec
from pynixd.store.reverse import ReverseStore
from pynixd_store.memory_model import MemoryModel
from tests._conftest.execution import queued
from tests._conftest.placement import FakeStore, FixedRanking, Spawned, fake_placer

if TYPE_CHECKING:
    from collections.abc import Mapping

    from pynixd.build_queue import QueuedBuild
    from pynixd.placement import Placer

type Manifest = dict[str, Any]  # the API server's JSON

LABEL: Final = "example.org/max-builds"
SYSTEM: Final = "aarch64-linux"


def _node(value: str | None, *, name: str = "n1") -> Manifest:
    return {
        "metadata": {"name": name, "labels": {} if value is None else {LABEL: value}},
        "status": {"conditions": [{"type": "Ready", "status": "True"}]},
    }


def _cache(*nodes: Manifest, label: str | None = LABEL) -> NodeCache:
    cache = KubernetesProvider(KubernetesSettings(templates={}, max_builds_label=label)).node_cache
    cache.replace(nodes, 0.0)
    return cache


def _reverse(cache: NodeCache | None, node: str | None = "n1") -> ReverseStore:
    registration: dict[str, object] = {"systems": [SYSTEM], "max_jobs": 4}
    if node is not None:
        registration["node"] = {"name": node}
    return ReverseStore(reverse_spec(registration, "builder"), cast("Any", object()), cache)


@pytest.mark.parametrize(
    ("value", "most"),
    [("1", 1), ("8", 8), (None, None), ("", 1), ("0", 1), ("-3", 1), ("1_0", 1), ("two", 1)],
)
def test_the_label_is_a_whole_number_and_any_other_value_counts_as_one(value: str | None, most: int | None) -> None:
    assert _reverse(_cache(_node(value))).most_builds == most


@pytest.mark.parametrize(
    "store",
    [
        pytest.param(_reverse(_cache(_node("1"), label=None)), id="no setting"),
        pytest.param(_reverse(_cache(_node("1", name="n2"))), id="another node"),
        pytest.param(_reverse(_cache(_node("1")), node=None), id="a builder that names no node"),
        pytest.param(_reverse(None), id="no cluster"),
    ],
)
def test_other_builders_have_no_such_limit(store: ReverseStore) -> None:
    assert store.most_builds is None
    assert store.build_slots == store.build_limit.limit


def test_the_label_follows_the_node_and_the_log_says_each_change_once() -> None:
    cache = _cache(_node("4"))
    builder = Builder(store := _reverse(cache), store)
    seen: list[int | None] = []
    cache.on_change = lambda: seen.append(builder.most_builds)

    with capture_logs() as logs:
        cache.apply("MODIFIED", _node("2"))
        cache.apply("MODIFIED", _node("2"))
        cache.apply("MODIFIED", _node("many"))
        cache.apply("DELETED", _node("many"))

    assert seen == [2, 1, None]
    assert [(entry["event"], entry["most_builds"]) for entry in logs] == [
        ("node_build_limit", 2),
        ("node_build_limit_invalid", 1),
        ("node_build_limit", None),
    ]


def test_the_state_shows_the_lower_number() -> None:
    cache = _cache(_node("2"))
    store = _reverse(cache)
    builder = Builder(store, store)
    ctx = PynixdContext(settings=PynixdSettings(), _stores={store.store_id: store})

    def shown() -> tuple[int, int]:
        rows = state_collector.collect(ctx, ["stores"]).stores
        assert rows is not None
        row = rows[store.store_id].limit
        assert row is not None
        return row.limit, row.ceiling

    assert shown() == (2, 2)
    assert builder.build_slots == 2, "what the provisioner counts"
    cache.apply("MODIFIED", _node("9"))
    assert shown() == (4, 4)


def _on_node(name: str, most: int | None) -> FakeStore:
    store = FakeStore(StoreId(name))
    store.node_name = "n1"
    store.most_builds = most
    return store


def _placer(queue: BuildQueue, spawned: Spawned, *stores: FakeStore) -> Placer[FakeStore]:
    central = FakeStore(LOCAL_STORE_ID, no_schedule=True)
    known = {store.store_id: store for store in (central, *stores)}
    return fake_placer(queue, FixedRanking.of(*stores), spawned, local=central, stores=known)


async def _builds(queue: BuildQueue, count: int) -> list[QueuedBuild]:
    return [await queued(queue, f"b{number}") for number in range(count)]


@pytest.mark.anyio
async def test_a_pass_starts_no_more_builds_than_the_label_says() -> None:
    queue, spawned = BuildQueue(), Spawned()
    placer = _placer(queue, spawned, store := _on_node("builder", 2))

    waiting = await placer.assign(await _builds(queue, 4), {})

    assert spawned.stores == [store.store_id] * 2
    assert len(waiting) == 2


@pytest.mark.anyio
async def test_a_label_below_what_runs_starts_nothing_until_the_count_is_under_it() -> None:
    queue, spawned = BuildQueue(), Spawned()
    placer = _placer(queue, spawned, store := _on_node("builder", 2))
    [build] = await _builds(queue, 1)

    for running in (5, 2):
        await placer.assign([build], {store.store_id: running})
        assert spawned.stores == []
    await placer.assign([build], {store.store_id: 1})

    assert spawned.stores == [store.store_id]


@pytest.mark.anyio
async def test_a_raised_label_starts_a_waiting_build_on_a_busy_node() -> None:
    """The build limit does not rise while the processors are busy, so the label must not have lowered it."""
    queue, spawned = BuildQueue(), Spawned()
    placer = _placer(queue, spawned, store := _on_node("builder", 1))
    busy = SystemHealth(
        psi=PsiSnapshot(cpu=PsiMetric(some_avg10=80.0), memory=PsiMetric(), io=PsiMetric()),
        meminfo=MemInfo(mem_total=64 * 2**20, mem_available=32 * 2**20),
        cores=8.0,
    )
    store.build_limit = BuildLimit("builder", 8, PressureSettings())
    store.build_limit.observe(busy, running=1, now=0.0)
    [build] = await _builds(queue, 1)

    await placer.assign([build], {store.store_id: 1})
    assert spawned.stores == []
    store.build_limit.observe(busy, running=1, now=60.0)
    store.most_builds = 8
    await placer.assign([build], {store.store_id: 1})

    assert spawned.stores == [store.store_id]


@pytest.mark.anyio
async def test_two_builders_of_one_node_share_the_label() -> None:
    """While a DaemonSet replaces its pod, the old builder still runs its builds beside the new one."""
    queue, spawned = BuildQueue(), Spawned()
    old, new = _on_node("old", 2), _on_node("new", 2)
    elsewhere = _on_node("elsewhere", None)
    elsewhere.node_name = "n2"
    placer = _placer(queue, spawned, new, elsewhere)
    placer.stores = lambda: {store.store_id: store for store in (old, new, elsewhere)}

    await placer.assign(await _builds(queue, 3), {old.store_id: 1, elsewhere.store_id: 5})

    assert spawned.stores == [new.store_id, elsewhere.store_id, elsewhere.store_id]


@pytest.mark.anyio
async def test_a_pass_reads_the_stores_no_more_often_for_more_nodes() -> None:
    """A walk over all stores for each candidate took 9.9 s of a pass with 100 nodes and 1000 waiting builds."""

    async def reads(nodes: int) -> int:
        queue = BuildQueue()
        stores = [_on_node(f"builder{number}", 1) for number in range(nodes)]
        for store in stores:
            store.node_name = f"node of {store.store_id}"
        placer = _placer(queue, Spawned(), *stores)
        known, asked = placer.stores(), 0

        def counted() -> Mapping[StoreId, FakeStore]:
            nonlocal asked
            asked += 1
            return known

        placer.stores = counted
        await placer.assign(await _builds(queue, 3), {store.store_id: 1 for store in stores})
        return asked

    assert await reads(2) == await reads(20)


@pytest.mark.anyio
@pytest.mark.parametrize(("most", "started"), [(2, 1), (1, 0), (None, 1)])
async def test_the_lane_for_small_builds_goes_no_higher_than_the_label(most: int | None, started: int) -> None:
    queue, spawned = BuildQueue(), Spawned()
    placer = _placer(queue, spawned, store := _on_node("builder", most))
    store.build_limit = BuildLimit("builder", 8, PressureSettings())
    store.build_limit.limit = 1
    [build] = await _builds(queue, 1)
    build.expected_duration, build.memory_model = 1000, MemoryModel(2**20, 0.0)

    await placer.assign([build], {store.store_id: 1})

    assert len(spawned.stores) == started
    assert (build.lane_since is not None) == bool(started)


@pytest.mark.anyio
async def test_a_node_at_its_label_is_no_demand_for_a_higher_build_limit() -> None:
    """Else the limit climbs while one build runs, and a removed label lets a crowd of builds start at once."""
    queue, spawned = BuildQueue(), Spawned()
    placer = _placer(queue, spawned, store := _on_node("builder", 1))
    noted: list[bool] = []
    store.build_limit.note_waiting = lambda: noted.append(True)  # type: ignore[method-assign]  # counts the calls
    [build] = await _builds(queue, 1)

    await placer.assign([build], {store.store_id: 1})
    assert (spawned.stores, noted) == ([], [])

    store.build_limit.limit = 1
    await placer.assign([build], {store.store_id: 1})
    assert noted == [True]
