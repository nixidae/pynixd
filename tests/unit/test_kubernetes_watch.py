"""Central keeps the nodes and its build pods from one list and watch each, not one call per build.

sg1's central listed every node for each build and held a watch and a log for each build pod. At about 50 pods
the client's pool of 100 connections was full, and 174 of 200 refused builds said "listing nodes: no answer in
30 s" while the API server answered `kubectl` in 0.11 s (nixidae/nixidae#1827).
"""

from __future__ import annotations

import contextlib
import json
from typing import TYPE_CHECKING, Any

import anyio
import httpx
import kr8s
import pytest

from pynixd.config import KubernetesSettings
from pynixd.provisioning import kubernetes
from pynixd.provisioning.kubernetes import (
    BuildPodWatch,
    BuildPodWatches,
    KubernetesProvider,
    NodeCache,
    ReadyNode,
    failing,
    list_and_watch,
)
from pynixd.provisioning.provider import ProviderError

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Sequence

type Manifest = dict[str, Any]


def _node(name: str, *, ready: bool = True, labels: dict[str, str] | None = None) -> Manifest:
    return {
        "metadata": {"name": name, "labels": labels or {}},
        "status": {"conditions": [{"type": "Ready", "status": "True" if ready else "False"}]},
    }


def _pod(name: str, phase: str = "Running", **status: Any) -> Manifest:  # noqa: ANN401 -- the pod's status fields
    return {"metadata": {"name": name}, "spec": {"nodeName": "n1"}, "status": {"phase": phase, **status}}


@pytest.mark.anyio
async def test_the_node_cache_follows_the_list_and_each_change() -> None:
    cache = NodeCache()
    assert not cache.synced.is_set()

    cache.replace([_node("a", labels={"arch": "x86"}), _node("b", ready=False)], 0.0)
    assert cache.synced.is_set()
    assert cache.ready() == [ReadyNode({"arch": "x86"})]

    cache.apply("MODIFIED", _node("b", labels={"arch": "arm"}))
    cache.apply("DELETED", _node("a"))
    assert cache.ready() == [ReadyNode({"arch": "arm"})]


@pytest.mark.anyio
async def test_ready_nodes_waits_for_the_first_list_and_then_asks_nothing() -> None:
    """An empty answer before the first list would say no node takes a pod, and send the build elsewhere."""
    provider = KubernetesProvider(KubernetesSettings(templates={}))
    found: list[ReadyNode] = []

    async def ask() -> None:
        found.extend(await provider.ready_nodes())

    async with anyio.create_task_group() as group:
        group.start_soon(ask)
        await anyio.wait_all_tasks_blocked()
        assert found == []
        provider.node_cache.replace([_node("a")], 0.0)

    assert found == [ReadyNode({})]
    # No client: the answer came from the cache alone.
    assert provider._api is None


def _running(name: str) -> Manifest:
    return _pod(name, containerStatuses=[{"name": "pynixd", "state": {"running": {}}}])


@pytest.mark.anyio
async def test_each_change_reaches_its_own_pod_s_watch() -> None:
    watches = BuildPodWatches()
    mine = BuildPodWatch("pynixd")
    watches.register("mine", mine)

    watches.apply("ADDED", _running("other"))
    assert not mine.placed.is_set()

    watches.apply("MODIFIED", _running("mine"))
    assert mine.placed.is_set() and mine.settled.is_set() and mine.ran and not mine.ended.is_set()

    watches.apply("DELETED", _running("mine"))
    assert mine.ended.is_set() and mine.end is not None and mine.end.cause == "deleted"


@pytest.mark.anyio
async def test_a_list_ends_only_the_pods_made_before_it_was_asked() -> None:
    """A pod made after the list was asked is not in it; the watch that follows the list brings it."""
    watches = BuildPodWatches()
    old, new, unmade = BuildPodWatch("pynixd"), BuildPodWatch("pynixd"), BuildPodWatch("pynixd")
    watches.register("old", old)
    watches.register("new", new)
    watches.register("unmade", unmade)
    watches.created("old", _pod("old", "Pending"), at=10.0)
    watches.created("new", _pod("new", "Pending"), at=20.0)

    watches.replace([], asked=15.0)

    assert old.ended.is_set() and old.end is not None and old.end.cause == "deleted"
    assert not new.ended.is_set()
    assert not unmade.ended.is_set()


@pytest.mark.anyio
async def test_a_forgotten_pod_s_watch_hears_nothing_more() -> None:
    watches = BuildPodWatches()
    watch = BuildPodWatch("pynixd")
    watches.register("p", watch)
    watches.forget("p")

    watches.apply("DELETED", _running("p"))

    assert not watch.ended.is_set()


class _Answer:
    def __init__(self, body: Manifest | None = None, lines: Sequence[Manifest] = ()) -> None:
        self.body = body or {}
        self.lines = [json.dumps(line) for line in lines]

    def json(self) -> Manifest:
        return self.body

    async def aiter_lines(self) -> AsyncIterator[str]:
        for line in self.lines:
            yield line


class _Api:
    """kr8s' `Api.call_api` with each answer given in turn; after the last, a call waits for ever."""

    namespace = "builders"

    def __init__(self, answers: list[_Answer | Exception]) -> None:
        self.answers = answers
        self.asked: list[tuple[str, str | None, dict[str, str]]] = []

    @contextlib.asynccontextmanager
    async def call_api(
        self,
        method: str,
        *,
        url: str,
        namespace: str | None,
        params: dict[str, str],
        stream: bool = False,
        timeout: httpx.Timeout | None = None,
    ) -> AsyncIterator[_Answer]:
        del method, stream, timeout
        self.asked.append((url, namespace, dict(params)))
        if not self.answers:
            await anyio.sleep_forever()
        answer = self.answers.pop(0)
        if isinstance(answer, Exception):
            raise answer
        yield answer


def _listed(version: str, *names: str) -> _Answer:
    return _Answer({"metadata": {"resourceVersion": version}, "items": [_pod(name) for name in names]})


@pytest.mark.anyio
async def test_a_watch_lists_again_after_a_failure_and_after_an_expired_version(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(kubernetes, "_RELIST_SECONDS", 0.0)
    expired = {"type": "ERROR", "object": {"kind": "Status", "code": 410}}
    api = _Api(
        [
            httpx.ConnectError("refused"),
            _listed("1", "a"),
            _Answer(lines=[{"type": "MODIFIED", "object": _pod("a", "Succeeded")}, expired]),
            _listed("7", "b"),
        ]
    )
    lists: list[list[str]] = []
    changes: list[tuple[str, str]] = []
    second = anyio.Event()

    def replace(items: Sequence[Manifest], asked: float) -> None:
        del asked
        lists.append([item["metadata"]["name"] for item in items])
        if len(lists) == 2:
            second.set()

    async def client() -> Any:  # noqa: ANN401 -- a stand-in for kr8s' Api
        return api

    async with anyio.create_task_group() as group:
        group.start_soon(
            lambda: list_and_watch(
                client,
                what="build pods",
                url="pods",
                namespaced=True,
                selector="build=true",
                replace=replace,
                apply=lambda kind, pod: changes.append((kind, pod["metadata"]["name"])),
            )
        )
        with anyio.fail_after(5):
            await second.wait()
            await anyio.wait_all_tasks_blocked()
        group.cancel_scope.cancel()

    assert lists == [["a"], ["b"]]
    assert changes == [("MODIFIED", "a")]
    watched = [params for url, namespace, params in api.asked if params.get("watch") == "true"]
    assert [params["resourceVersion"] for params in watched] == ["1", "7"]
    assert {namespace for _, namespace, _ in api.asked} == {"builders"}
    assert all(params["labelSelector"] == "build=true" for _, _, params in api.asked)


@pytest.mark.anyio
async def test_a_full_pool_is_a_provider_error_that_says_so() -> None:
    """kr8s turns each httpx timeout into `APITimeoutError`; uncaught, it ended central."""
    full = "listing nodes: no free connection in the client's pool in 20 s"
    with pytest.raises(ProviderError, match=full), failing("listing nodes"):
        raise kr8s.APITimeoutError("Timeout while waiting for the Kubernetes API server") from httpx.PoolTimeout("full")
