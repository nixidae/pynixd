"""A build waits while each node that fits its pod takes no pods, and one that no node fits still fails.

With both nodes of a guest cluster cordoned, a build used its three attempts on the build pods within one second. It
stayed stuck when the nodes were back. nixidae/nixidae#2202.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, Final, cast

import pytest

from nix_daemon_protocol.ids import StoreId
from pynixd.allocator import BuildAllocator, TelemetryStoreRanker
from pynixd.build_queue import BuildQueue
from pynixd.builders import PodBuilder
from pynixd.config import BuildPodStoreSpec, KubernetesSettings, KubernetesTemplateSettings, StoreRankingSettings
from pynixd.exceptions import InfrastructureError
from pynixd.provisioning.kubernetes import KubernetesProvider, NodeCache
from pynixd.store.build_pod_parts import NoNodeNow
from tests._conftest.execution import queued
from tests._conftest.placement import FakeStore, Spawned, fake_placer

if TYPE_CHECKING:
    from pynixd.build_queue import QueuedBuild

type Manifest = dict[str, Any]  # the API server's JSON

PODS: Final = StoreId("pods")
ARM: Final = {"kubernetes.io/arch": "arm64"}
GPU: Final = {"key": "example.org/gpu", "effect": "NoSchedule"}


def _taint(name: str, effect: str = "NoSchedule") -> Manifest:
    return {"key": f"node.kubernetes.io/{name}", "effect": effect}


def _node(
    *taints: Manifest, labels: dict[str, str] = ARM, cordoned: bool = False, ready: bool = True, name: str = "n1"
) -> Manifest:
    return {
        "metadata": {"name": name, "labels": labels},
        "spec": {"unschedulable": cordoned, "taints": list(taints)},
        "status": {"conditions": [{"type": "Ready", "status": "True" if ready else "Unknown"}]},
    }


READY: Final = _node()
#: As the API server gives it: the node controller adds the taint a moment after `kubectl cordon` sets the field.
CORDONED: Final = _node(_taint("unschedulable"), cordoned=True)

AWAY: Final = [
    pytest.param(_node(cordoned=True), id="cordoned, before its taint"),
    pytest.param(CORDONED, id="cordoned"),
    pytest.param(
        _node(_taint("unreachable"), _taint("unreachable", "NoExecute"), ready=False), id="its kubelet is silent"
    ),
    pytest.param(_node(_taint("not-ready"), ready=False), id="starts"),
    pytest.param(_node(_taint("disk-pressure")), id="Ready, and short of disk"),
    pytest.param(_node({"key": "karpenter.sh/disrupted", "effect": "NoSchedule"}), id="Karpenter drains it"),
]


def _builder(*nodes: Manifest) -> tuple[PodBuilder, NodeCache]:
    store = BuildPodStoreSpec(templates=["arm"], central_host="10.0.0.1").to_store("pods")
    store.feature_matrix = {"x86_64-linux": set()}
    template = KubernetesTemplateSettings(pod={"spec": {"nodeSelector": ARM, "containers": []}})
    store.kubernetes = KubernetesProvider(KubernetesSettings(templates={"arm": template}))
    store.kubernetes.node_cache.replace(nodes, 0.0)
    return PodBuilder(store, store, None), store.kubernetes.node_cache


async def _pass(builder: PodBuilder, queue: BuildQueue, build: QueuedBuild, *others: FakeStore) -> list[StoreId]:
    """The stores one placement pass starts *build* on."""
    pods = cast("FakeStore", builder)
    stores = {PODS: pods, **{other.store_id: other for other in others}}
    local = FakeStore(StoreId("local"), systems=set())
    spawned = Spawned()
    ranking = BuildAllocator(stores, local, TelemetryStoreRanker(StoreRankingSettings()))
    await fake_placer(queue, ranking, spawned, local=local, stores=stores).assign([build], {})
    return spawned.stores


@pytest.mark.anyio
@pytest.mark.parametrize("away", AWAY)
async def test_a_build_waits_for_a_node_and_starts_when_it_is_back(away: Manifest) -> None:
    builder, nodes = _builder(away)
    queue = BuildQueue()
    build = await queued(queue)

    assert await _pass(builder, queue, build) == []
    assert not build.answer.done()
    assert build.store_failures == {}
    assert build.told_wait is not None
    assert "cordoned" in build.told_wait

    nodes.apply("MODIFIED", READY)
    assert await _pass(builder, queue, build) == [PODS]


@pytest.mark.anyio
async def test_another_store_takes_the_build_meanwhile() -> None:
    """A last resort too: with no node, the build pods cannot build it, as an unhealthy store cannot."""
    builder, _ = _builder(CORDONED)
    queue = BuildQueue()
    other = FakeStore(StoreId("borrowed"), last_resort=True)

    assert await _pass(builder, queue, await queued(queue), other) == [other.store_id]


@pytest.mark.anyio
@pytest.mark.parametrize(
    "nodes",
    [
        pytest.param([], id="no node"),
        pytest.param([_node(labels={})], id="another architecture"),
        pytest.param([_node(GPU)], id="a taint of the cluster's own"),
        pytest.param([_node(GPU, _taint("unschedulable"), cordoned=True)], id="the same, cordoned"),
    ],
)
async def test_a_pod_that_no_node_fits_is_an_attempt_that_fails(nodes: list[Manifest]) -> None:
    """A wait would never end: every arm64 node of one cluster had a taint (nixidae/nixidae#1560)."""
    builder, _ = _builder(*nodes)
    queue = BuildQueue()

    assert await _pass(builder, queue, await queued(queue)) == [PODS]
    with pytest.raises(InfrastructureError, match="no Ready node") as raised:
        await builder.pods.pick_template()
    assert not isinstance(raised.value, NoNodeNow)


@pytest.mark.anyio
async def test_a_store_that_has_seen_no_node_list_stays_a_candidate() -> None:
    """The attempt waits for the list, and fails with its error when none comes: placement would wait in silence."""
    builder, _ = _builder()
    assert builder.pods.kubernetes is not None
    builder.pods.kubernetes.node_cache = NodeCache()
    queue = BuildQueue()

    assert await _pass(builder, queue, await queued(queue)) == [PODS]


@pytest.mark.anyio
async def test_a_node_cordoned_after_the_placement_is_no_failure_of_the_store() -> None:
    builder, nodes = _builder(READY)
    nodes.apply("MODIFIED", CORDONED)

    with pytest.raises(NoNodeNow):
        await builder.pods.pick_template()


def test_only_a_change_that_placement_reads_runs_a_pass() -> None:
    """A kubelet writes its node's status every few minutes, and a watch lists every node again as often."""
    passes: list[None] = []
    cache = NodeCache(on_change=lambda: passes.append(None))

    cache.replace([READY], 0.0)
    assert len(passes) == 1
    cache.replace([READY], 1.0)
    heartbeat = {**READY, "status": {**READY["status"], "images": []}}
    cache.apply("MODIFIED", heartbeat)
    assert len(passes) == 1

    cache.apply("MODIFIED", CORDONED)
    cache.apply("DELETED", CORDONED)
    assert len(passes) == 3
