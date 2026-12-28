"""A reserved node's builders get only the builds that ask for the node: docs/design/reserved-nodes.md.

nixidae/nixidae#2366: central gave a new node's builder an ordinary build 20 s after it registered.
"""

from __future__ import annotations

from typing import Any, Final, cast

import pytest

from nix_daemon_protocol.ids import LOCAL_STORE_ID, StoreId
from pynixd.build_queue import BuildQueue
from pynixd.coming_builders import ComingBuilders, matrix_supports
from pynixd.config import KubernetesSettings, ReverseInitiatorSettings
from pynixd.provisioning.kubernetes import KubernetesProvider, NodeCache
from pynixd.reverse_server import reverse_spec
from pynixd.store.reverse import ReverseStore
from tests._conftest.execution import queued
from tests._conftest.placement import FakeStore, FixedRanking, Spawned, fake_placer

type Manifest = dict[str, Any]  # the API server's JSON

LABEL: Final = "example.org/reserved"
SYSTEM: Final = "aarch64-linux"


def _node(value: str | None = None, *, name: str = "n1", cordoned: bool = False) -> Manifest:
    return {
        "metadata": {"name": name, "labels": {} if value is None else {LABEL: value}},
        "spec": {"unschedulable": cordoned},
        "status": {"conditions": [{"type": "Ready", "status": "True"}]},
    }


def _cache(*nodes: Manifest, label: str | None = LABEL) -> NodeCache:
    cache = KubernetesProvider(KubernetesSettings(templates={}, reserved_label=label)).node_cache
    cache.replace(nodes, 0.0)
    return cache


def _store(cache: NodeCache | None, node: str | None = "n1") -> ReverseStore:
    registration: dict[str, object] = {"systems": [SYSTEM], "system_features": ["big-parallel", "node-n1"]}
    if node is not None:
        registration["node"] = {"name": node}
    return ReverseStore(reverse_spec(registration, "builder"), cast("Any", object()), cache)


def test_a_reserved_node_takes_the_builds_that_ask_for_it_alone() -> None:
    store = _store(_cache(_node("true")))

    assert not store.supports_derivation(SYSTEM, None)
    assert not store.supports_derivation(SYSTEM, {"big-parallel"})
    assert store.supports_derivation(SYSTEM, {"node-n1"})
    assert store.supports_derivation(SYSTEM, {"node-n1", "big-parallel"})
    assert not store.supports_derivation(SYSTEM, {"node-n1", "kvm"})


@pytest.mark.parametrize(
    "store",
    [
        pytest.param(_store(_cache(_node())), id="no label"),
        pytest.param(_store(_cache(_node("false"))), id="another value"),
        pytest.param(_store(_cache(_node("true"), label=None)), id="no setting"),
        pytest.param(_store(_cache(_node("true", name="n2"))), id="another node"),
        pytest.param(_store(_cache(_node("true")), node=None), id="a builder that names no node"),
        pytest.param(_store(None), id="no cluster"),
    ],
)
def test_other_builders_take_each_build(store: ReverseStore) -> None:
    assert store.supports_derivation(SYSTEM, None)
    assert store.supports_derivation(SYSTEM, {"node-n1"})


def test_the_label_counts_at_once_and_on_a_cordoned_node_too() -> None:
    """Each change runs a pass, so a build that waits hears of it."""
    cache = _cache(_node())
    store = _store(cache)
    passes: list[bool] = []
    cache.on_change = lambda: passes.append(store.supports_derivation(SYSTEM, None))

    cache.apply("MODIFIED", _node("true"))
    cache.apply("MODIFIED", _node("true", cordoned=True))
    cache.apply("MODIFIED", _node())

    assert passes == [False, False, True]


def test_a_reserved_node_counts_for_no_build_pod() -> None:
    cache = _cache(_node("true"), _node(name="n2"), _node("true", name="n3", cordoned=True))

    assert (len(cache.ready()), len(cache.expected())) == (1, 1)


def test_a_build_waits_for_the_builder_of_a_reserved_node_only_when_it_asks_for_it() -> None:
    coming = ComingBuilders()
    coming.reserved = _cache(_node("true"), _node(name="n2")).reserved
    coming.remember(StoreId("a"), {SYSTEM: {"node-n1"}}, "n1")

    assert coming.coming(set()) == []
    [matrix] = coming.coming(set(), required={"node-n1"})
    assert matrix_supports(matrix, SYSTEM, {"node-n1"})

    coming.remember(StoreId("b"), {SYSTEM: {"node-n2"}}, "n2")
    assert coming.coming(set()) == [{SYSTEM: {"node-n2"}}]


@pytest.mark.anyio
async def test_a_build_that_only_a_reserved_node_could_take_fails_and_says_why() -> None:
    queue = BuildQueue()
    build = await queued(queue)
    reserved = FakeStore(StoreId("builder"), mandatory_features=frozenset({"node-n1"}))
    reserved.reserved_for = "node-n1"
    central = FakeStore(LOCAL_STORE_ID, no_schedule=True)
    spawned = Spawned()
    placer = fake_placer(
        queue,
        FixedRanking.of(),
        spawned,
        local=central,
        stores={LOCAL_STORE_ID: central, reserved.store_id: reserved},
    )

    await placer.assign([build], {})

    assert spawned.stores == []
    assert build.build_id not in placer.no_candidate, "the build still waits"
    assert build.answer.done()
    assert "'builder' is on a reserved node" in str(build.answer.result().result.error_msg)


def test_a_builder_offers_the_feature_of_its_node(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("KUBE_NODE_NAME", "n1")
    assert ReverseInitiatorSettings(system_features=["kvm"], node_tolerations=[]).offered_features == ["kvm", "node-n1"]
    assert ReverseInitiatorSettings(system_features=["kvm"]).offered_features == ["kvm"]

    monkeypatch.delenv("KUBE_NODE_NAME")
    assert ReverseInitiatorSettings(system_features=["kvm"], node_tolerations=[]).offered_features == ["kvm"]
