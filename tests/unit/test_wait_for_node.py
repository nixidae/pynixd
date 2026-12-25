"""No build starts on a node that takes no pods: not in a new build pod, and not on the builder that stays there.

A build waits while each node that fits its pod takes no pods, and one that no node fits still fails.

With both nodes of a guest cluster cordoned, a build used its three attempts on the build pods within one second. It
stayed stuck when the nodes were back. nixidae/nixidae#2202.

A node builder is a DaemonSet pod, which a cordon never removes: a build started there 0.9 s after it was asked for,
with every node cordoned. nixidae/nixidae#2199.
"""

from __future__ import annotations

from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, Final, cast

import pytest

from nix_daemon_protocol.ids import StoreId
from pynixd.allocator import BuildAllocator, TelemetryStoreRanker
from pynixd.build_queue import BuildQueue
from pynixd.builders import Builder, PodBuilder
from pynixd.config import (
    BuildPodStoreSpec,
    KubernetesSettings,
    KubernetesTemplateSettings,
    ReverseInitiatorSettings,
    StoreRankingSettings,
)
from pynixd.exceptions import InfrastructureError
from pynixd.provisioning.kubernetes import KubernetesProvider, NodeCache
from pynixd.reverse_client import ReverseInitiator
from pynixd.reverse_server import reverse_spec
from pynixd.store.build_pod_parts import NoNodeNow
from pynixd.store.reverse import ReverseStore
from tests._conftest.execution import queued
from tests._conftest.placement import FakeStore, Spawned, fake_placer

if TYPE_CHECKING:
    from pynixd.build_queue import QueuedBuild
    from pynixd.context import PynixdContext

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


async def _pass(builder: Builder, queue: BuildQueue, build: QueuedBuild, *others: FakeStore) -> list[StoreId]:
    """The stores one placement pass starts *build* on."""
    stores = {builder.store_id: cast("FakeStore", builder), **{other.store_id: other for other in others}}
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


def _node_builder(cache: NodeCache | None, tolerations: list[Manifest] | None = None, **reg: object) -> Builder:
    """The builder that central makes for a registration from node ``n1``."""
    node = {"node": {"name": "n1", "tolerations": tolerations or []}, **reg}
    spec = reverse_spec({"systems": ["x86_64-linux"], **node}, "builder-n1")
    store = ReverseStore(spec, cast("Any", object()), cache)
    return Builder(store, store)


@pytest.mark.anyio
@pytest.mark.parametrize("away", AWAY)
async def test_a_node_builder_gets_no_build_while_its_node_takes_no_pods(away: Manifest) -> None:
    _, nodes = _builder(away)
    builder = _node_builder(nodes)
    queue = BuildQueue()
    build = await queued(queue)

    assert await _pass(builder, queue, build) == []
    assert not build.answer.done()
    assert build.told_wait is not None
    assert "cordoned" in build.told_wait
    assert not builder.draining, "a drain is final, and a cordon is not"

    nodes.apply("MODIFIED", READY)
    assert await _pass(builder, queue, build) == [builder.store_id]


@pytest.mark.anyio
async def test_the_builder_of_another_node_takes_the_build() -> None:
    _, nodes = _builder(CORDONED)
    queue = BuildQueue()
    other = FakeStore(StoreId("builder-n2"))

    assert await _pass(_node_builder(nodes), queue, await queued(queue), other) == [other.store_id]


@pytest.mark.parametrize(
    ("node", "tolerations", "gets"),
    [
        pytest.param(_node(GPU), [{"key": GPU["key"], "operator": "Exists"}], True, id="a taint it tolerates"),
        pytest.param(_node(GPU), [], False, id="a taint it does not"),
        pytest.param(CORDONED, [{"operator": "Exists"}], False, id="cordoned, and it tolerates all"),
        pytest.param(_node(name="n2"), [], True, id="a node the watch has not seen"),
    ],
)
def test_the_builders_own_tolerations_count(node: Manifest, tolerations: list[Manifest], gets: bool) -> None:
    _, nodes = _builder(node)

    assert (_node_builder(nodes, tolerations).node_wait is None) is gets


@pytest.mark.parametrize("declared", [None, "n1", {"tolerations": []}, {"name": "n1", "tolerations": "all"}])
def test_a_builder_that_names_no_node_gets_builds(declared: object) -> None:
    """An older builder, or one outside the cluster, or one that sends something else."""
    _, nodes = _builder(CORDONED)

    assert _node_builder(nodes, node=declared).node_wait is None


def test_central_without_a_cluster_gives_each_builder_builds() -> None:
    assert _node_builder(None).node_wait is None


def test_a_builder_names_its_node_when_it_has_tolerations(monkeypatch: pytest.MonkeyPatch) -> None:
    """The setting is what turns it on: a pod of another kind may have the variable too."""
    monkeypatch.setenv("KUBE_NODE_NAME", "n1")
    ctx = SimpleNamespace(stores={}, local_store=SimpleNamespace(daemon_client=SimpleNamespace(systems=())))

    def named(settings: ReverseInitiatorSettings) -> object:
        initiator = ReverseInitiator(cast("PynixdContext", ctx), settings)
        return initiator._registration_info.get("node")  # noqa: SLF001 -- the registration is the unit

    assert named(ReverseInitiatorSettings()) is None
    assert named(ReverseInitiatorSettings(node_tolerations=[GPU])) == {"name": "n1", "tolerations": [GPU]}
    monkeypatch.delenv("KUBE_NODE_NAME")
    assert named(ReverseInitiatorSettings(node_tolerations=[])) is None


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
