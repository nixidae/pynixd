"""Kubernetes pods as builders: one pod per machine. nixidae/nixidae#1560.

The template is a pod manifest. The provider adds the name, the tags and the
join ticket, and nothing else: how pynixd reaches the pod (an image, a nixkube
store volume, the node's store) is the template's. The ticket goes in a Secret
the pod owns, mounted as a file the pod's pynixd reads as
``reverse_initiator.join_ticket``, so it shows in no pod spec and goes when the
pod goes.

A label value holds 63 characters of a small alphabet, and a tag value need
not fit. So one label marks the provider's pods and an annotation holds the
tags as JSON; :meth:`machines` filters by those.
"""

from __future__ import annotations

import contextlib
import copy
import datetime
import hashlib
import json
import math
import re
import time
from collections.abc import AsyncGenerator
from dataclasses import dataclass, field
from enum import StrEnum
from http import HTTPStatus
from typing import TYPE_CHECKING, Any, Final

import anyio

# httpx imports httpcore inside its transport's `__init__`, so kr8s' first client would load 178 modules on
# the event loop: 100-124 ms, measured 2026-11-21.
import httpcore  # noqa: F401 -- imported for that load, before the loop runs
import httpx
import kr8s
import kr8s.asyncio
import structlog
from kr8s.asyncio.objects import Pod

from pynixd_store.builder.runner import (
    LAUNCH_DIR,
    LAUNCHER,
    LAUNCHER_ANNOTATION,
    NETWORK_ANNOTATION,
    SANDBOX_ANNOTATION,
    SHELL_ANNOTATION,
    STORE_CLOSURE_PREFIX,
    RunnerInvocation,
)

from .provider import Machine, MachineState, NoCapacity, ProviderError

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Iterator, Mapping, Sequence

    from ..config import BuilderNode, KubernetesSettings, KubernetesTemplateSettings
    from ..pod_size import PodSize

log = structlog.get_logger(__name__)


def _lines(response: httpx.Response) -> AsyncGenerator[str]:
    """:meth:`response.aiter_lines`, which httpx types as an iterator with no :meth:`aclose`, though it is a generator."""
    lines = response.aiter_lines()
    if not isinstance(lines, AsyncGenerator):
        raise TypeError(f"httpx's aiter_lines gave {type(lines).__name__}, not a generator")
    return lines


MANAGED_LABEL: Final = "app.kubernetes.io/managed-by"
MANAGED_VALUE: Final = "pynixd"
TAGS_ANNOTATION: Final = "pynixd.nixidae.org/tags"
TRACEPARENT_ANNOTATION: Final = "pynixd.nixidae.org/traceparent"
"""A build pod's annotation: the W3C ``traceparent`` of the build attempt it runs, for readers of the pod."""
TICKET_KEY: Final = "ticket"
TICKET_VOLUME: Final = "pynixd-join-ticket"
_NAME_PREFIX: Final = "pynixd-"
_NAME_MAX: Final = 63
_HASH_CHARS: Final = 10

type Manifest = dict[str, Any]
"""A Kubernetes object as JSON: its schema is the API server's, not Python's."""


async def _call(api: kr8s.asyncio.Api, method: str, url: str, namespace: str, body: Manifest | None = None) -> Manifest:
    """One core ``v1`` call, its answer as plain JSON.

    Not kr8s' objects: each one converts its whole manifest to a python-box ``Box`` on the event loop, 2.2 ms for an
    8.6 KB pod against 0.04 ms for ``json.loads`` (nixidae/nixidae#1646).
    """
    content = None if body is None else json.dumps(body)
    async with api.call_api(method, version="v1", url=url, namespace=namespace, content=content) as response:
        answer: Manifest = response.json()
    return answer


def pod_name(tags: Mapping[str, str]) -> str:
    """A DNS-1123 label from the tags alone, so a launch whose answer was lost creates no second pod."""
    ordered = dict(sorted(tags.items()))
    digest = hashlib.sha256(json.dumps(ordered).encode()).hexdigest()[:_HASH_CHARS]
    readable = re.sub(r"[^a-z0-9-]+", "-", "-".join(ordered.values()).lower()).strip("-")
    room = _NAME_MAX - len(_NAME_PREFIX) - _HASH_CHARS - 1
    stem = readable[:room].strip("-")
    return f"{_NAME_PREFIX}{stem}-{digest}" if stem else f"{_NAME_PREFIX}{digest}"


def pod_manifest(template: KubernetesTemplateSettings, name: str, tags: Mapping[str, str]) -> Manifest:
    """The template's pod with its name, tags and the ticket volume. The template itself is left as it was."""
    pod: Manifest = copy.deepcopy(template.pod)
    pod["apiVersion"] = "v1"
    pod["kind"] = "Pod"
    metadata = pod.setdefault("metadata", {})
    metadata["name"] = name
    metadata.pop("generateName", None)
    metadata.setdefault("labels", {})[MANAGED_LABEL] = MANAGED_VALUE
    metadata.setdefault("annotations", {})[TAGS_ANNOTATION] = json.dumps(dict(sorted(tags.items())))
    spec = pod.setdefault("spec", {})
    # A builder that exits has ended; the provisioner launches the next one.
    spec.setdefault("restartPolicy", "Never")
    spec.setdefault("volumes", []).append({"name": TICKET_VOLUME, "secret": {"secretName": name, "defaultMode": 0o400}})
    containers: list[Manifest] = spec.get("containers") or []
    target = next((c for c in containers if c.get("name") == template.container), None)
    if template.container is None and containers:
        target = containers[0]
    if target is None:
        raise ValueError(f"kubernetes: the template has no container {template.container!r}")
    target.setdefault("volumeMounts", []).append(
        {"name": TICKET_VOLUME, "mountPath": str(template.ticket_dir), "readOnly": True}
    )
    return pod


def secret_manifest(name: str, pod_uid: str, user_data: str) -> Manifest:
    """The ticket, owned by the pod: deleting the pod deletes it."""
    return {
        "apiVersion": "v1",
        "kind": "Secret",
        "metadata": {
            "name": name,
            "labels": {MANAGED_LABEL: MANAGED_VALUE},
            "ownerReferences": [{"apiVersion": "v1", "kind": "Pod", "name": name, "uid": pod_uid}],
        },
        "type": "Opaque",
        "stringData": {TICKET_KEY: user_data},
    }


def _epoch(timestamp: str) -> float:
    return datetime.datetime.fromisoformat(timestamp).timestamp()


def _failure(status: Manifest) -> str:
    """Why a failed pod failed: the pod's reason, else its first terminated container's."""
    for container in status.get("containerStatuses") or []:
        terminated = (container.get("state") or {}).get("terminated")
        if terminated:
            reason = terminated.get("reason") or "exited"
            return f"container {container.get('name')} {reason} with exit {terminated.get('exitCode')}"
    return str(status.get("reason") or status.get("message") or "the pod failed")


def machine(pod: Manifest) -> Machine | None:
    """A machine from a pod; ``None`` for a pod with no tags."""
    metadata: Manifest = pod.get("metadata") or {}
    try:
        tags = json.loads((metadata.get("annotations") or {})[TAGS_ANNOTATION])
    except (KeyError, ValueError):
        return None
    if not isinstance(tags, dict):
        return None
    status: Manifest = pod.get("status") or {}
    phase = status.get("phase")
    error = None
    if phase == "Running":
        state = MachineState.RUNNING
    elif phase in {"Succeeded", "Failed"}:
        state = MachineState.ENDED
        error = None if phase == "Succeeded" else _failure(status)
    else:
        state = MachineState.PENDING
    # An eviction or a node drain sets it to the end of the grace period: the builder's notice.
    deletion = metadata.get("deletionTimestamp")
    return Machine(
        provider_id=str(metadata["name"]),
        state=state,
        tags={str(key): str(value) for key, value in tags.items()},
        notice=None if deletion is None else _epoch(str(deletion)),
        error=error,
    )


def _status_code(error: kr8s.ServerError) -> int | None:
    return None if error.response is None else error.response.status_code


def _quota(error: kr8s.ServerError) -> bool:
    """A refusal by a ResourceQuota: there is no room for a builder now, not a broken template."""
    return _status_code(error) == HTTPStatus.FORBIDDEN and "exceeded quota" in str(error)


_FAILURES: Final = (
    kr8s.ServerError,
    kr8s.NotFoundError,
    kr8s.ConnectionClosedError,
    kr8s.APITimeoutError,
    httpx.HTTPError,
    OSError,
)
"""What a kr8s call raises when the API server fails it, refuses it or is not there. kr8s raises httpx's own
errors for a transport failure, and :exc:`APITimeoutError` for each httpx timeout. A 403 on ``/version`` comes while a
new cluster's RBAC is not yet in place."""


REQUEST_SECONDS: Final = 30.0
"""How long one call waits for the API server. kr8s sets no timeout, so an unanswered request would hold the
provisioner's loop for ever."""

POOL_SECONDS: Final = 20.0
"""How long a call waits for a free connection in the client's pool, below :data:`REQUEST_SECONDS`: a full pool then
names itself. sg1: each build pod held two of the pool's 100 connections, and at about 50 pods every other call
answered "no answer in 30 s" while the API server answered ``kubectl`` in 0.11 s (nixidae/nixidae#1827)."""

CALL_TIMEOUT: Final = httpx.Timeout(None, pool=POOL_SECONDS)
"""Every call's timeout: only the wait for the pool. :func:`failing` bounds the rest. A log follow passes it too, as
kr8s' default there is 3600 s for each read, and a build that writes nothing for an hour is not a failure."""


@contextlib.contextmanager
def failing(what: str, seconds: float = REQUEST_SECONDS) -> Iterator[None]:
    """A failed or unanswered call as :exc:`ProviderError`, which the provisioner retries; any other exception ends
    pynixd."""
    try:
        with anyio.fail_after(seconds):
            yield
    except TimeoutError as error:
        raise ProviderError(f"kubernetes: {what}: no answer in {seconds:g} s") from error
    except _FAILURES as error:
        raise ProviderError(f"kubernetes: {what}: {_described(error)}") from error


def _described(error: Exception) -> str:
    """*error*'s text, or its class and HTTP status when it has none: an httpx transport error and an API server
    answer with no ``message`` both stringify to "" (nixidae/nixidae#1724)."""
    if isinstance(error.__cause__, httpx.PoolTimeout):
        return f"no free connection in the client's pool in {POOL_SECONDS:g} s"
    if text := str(error):
        return text
    response = error.response if isinstance(error, kr8s.ServerError) else None
    if response is None:
        return type(error).__name__
    return f"{type(error).__name__}, HTTP {response.status_code} {response.reason_phrase}"


WATCH_SECONDS: Final = 300
"""How long the API server keeps one watch open (``timeoutSeconds``). The client lists again after each."""
_RELIST_SECONDS: Final = 5.0
"""The wait before a list again after a failed list or watch."""

type Collection = Callable[[], Awaitable[kr8s.asyncio.Api]]


async def list_and_watch(
    client: Collection,
    *,
    what: str,
    url: str,
    namespace: str | None = None,
    namespaced: bool = False,
    selector: str | None = None,
    replace: Callable[[Sequence[Manifest], float], None],
    apply: Callable[[str, Manifest], None],
) -> None:
    """Keep a copy of a collection up to date, until cancelled: list it and give the items to *replace*, with
    the :func:`time.monotonic` of the moment the list was asked; then give each change to *apply*, from the list's
    resourceVersion. A failed call, an ``ERROR`` event (410 Gone among them) or a closed watch lists again.
    *namespaced* reads *namespace*, or the client's own when it is ``None``; else the collection is cluster-wide.

    Not kr8s' :meth:`watch`: after a 410 in the stream it watches again from the same expired version, and its list
    drops the list's own resourceVersion.
    """
    base = {"labelSelector": selector} if selector else {}
    while True:
        try:
            api = await client()
            scope = (namespace or api.namespace) if namespaced else None
            asked = time.monotonic()
            with failing(f"listing {what}"):
                async with api.call_api("GET", url=url, namespace=scope, params=dict(base)) as response:
                    listed: Manifest = response.json()
            replace(listed.get("items") or [], asked)
            params = {
                **base,
                "watch": "true",
                "resourceVersion": str((listed.get("metadata") or {}).get("resourceVersion") or ""),
                "allowWatchBookmarks": "true",
                "timeoutSeconds": str(WATCH_SECONDS),
            }
            # Past the server's own end of the watch: a connection that died with no close says nothing.
            with failing(f"watching {what}", seconds=WATCH_SECONDS + REQUEST_SECONDS):
                async with (
                    api.call_api(
                        "GET", url=url, namespace=scope, params=params, stream=True, timeout=CALL_TIMEOUT
                    ) as response,
                    contextlib.aclosing(_lines(response)) as lines,
                ):
                    async for line in lines:
                        if not line:
                            continue
                        event: Manifest = json.loads(line)
                        kind = event.get("type")
                        if kind == "ERROR":
                            log.info("kubernetes_watch_expired", what=what, status=event.get("object"))
                            break
                        if kind in {"ADDED", "MODIFIED", "DELETED"}:
                            apply(str(kind), event.get("object") or {})
        except (ProviderError, ValueError) as error:
            # ValueError: a body or an event that is not JSON.
            log.warning("kubernetes_watch_failed", what=what, error=str(error))
            await anyio.sleep(_RELIST_SECONDS)


def _name(manifest: Manifest) -> str:
    return str((manifest.get("metadata") or {}).get("name") or "")


_BUILDER_NODE_REFUSES: Final = "the node of each builder that can build it is cordoned, not Ready, or has a taint that the builder does not tolerate"


@dataclass(slots=True)
class NodeCache:
    """The cluster's nodes, as :func:`list_and_watch` keeps them."""

    nodes: dict[str, ClusterNode] = field(default_factory=dict)
    """By name."""
    synced: anyio.Event = field(default_factory=anyio.Event)
    """Set at the first list."""
    on_change: Callable[[], None] = lambda: None
    """Called when a node comes, goes, or takes other pods than before. The status that a kubelet writes every few
    minutes is no change."""
    version: int = 0
    """Counts the changes, so a reader can keep what it computed from :attr:`nodes`."""
    changed: anyio.Event = field(default_factory=anyio.Event)
    """Set at the next change, and then replaced: read it anew for each wait."""
    annotation: str | None = None
    """:attr:`KubernetesSettings.node_builds_annotation`."""
    annotated: dict[str, str] = field(default_factory=dict)
    """That annotation, on each node that has it."""
    reserved_label: str | None = None
    """:attr:`KubernetesSettings.reserved_label`."""
    max_builds_label: str | None = None
    """:attr:`KubernetesSettings.max_builds_label`."""

    def replace(self, nodes: Sequence[Manifest], asked: float) -> None:
        del asked
        self.annotated = {_name(node): value for node in nodes if (value := self._note(node)) is not None}
        self._set({_name(node): cluster_node(node) for node in nodes})
        self.synced.set()

    def apply(self, kind: str, node: Manifest) -> None:
        name = _name(node)
        self.annotated.pop(name, None)
        if kind != "DELETED" and (value := self._note(node)) is not None:
            self.annotated[name] = value
        others = {other: known for other, known in self.nodes.items() if other != name}
        self._set(others if kind == "DELETED" else {**others, name: cluster_node(node)})

    def _note(self, node: Manifest) -> str | None:
        annotations: Manifest = (node.get("metadata") or {}).get("annotations") or {}
        return None if self.annotation is None else annotations.get(self.annotation)

    def _set(self, nodes: dict[str, ClusterNode]) -> None:
        if nodes == self.nodes:
            return
        before = {name for name, node in self.nodes.items() if self._keeps(node)}
        labels_before = self._max_builds_labels()
        self.nodes = nodes
        self.version += 1
        now = {name for name, node in nodes.items() if self._keeps(node)}
        for name in sorted(before ^ now):
            log.info("node_reserved" if name in now else "node_not_reserved", node=name)
        labels = self._max_builds_labels()
        for name in sorted(labels_before.keys() | labels.keys()):
            if (value := labels.get(name)) == labels_before.get(name):
                continue
            if value is not None and _whole_number(value) is None:
                log.warning("node_build_limit_invalid", node=name, value=value, most_builds=1)
            else:
                log.info("node_build_limit", node=name, most_builds=self.most_builds(name))
        self.changed.set()
        self.changed = anyio.Event()
        self.on_change()

    def ready(self) -> list[ReadyNode]:
        """Each node that takes new build pods."""
        return [node.now for node in self.nodes.values() if node.now is not None and not self._keeps(node)]

    def refusal(self, builder: BuilderNode) -> str | None:
        """Why *builder* gets no new build: its node takes no pods now, or repels the builder's own. ``None`` too for a
        node the watch has not seen yet."""
        node = self.nodes.get(builder.name)
        if node is None or (node.now is not None and takes(PodPlacement("", {}, builder.tolerations), node.now)):
            return None
        return _BUILDER_NODE_REFUSES

    def reserved(self, name: str) -> bool:
        """Whether the node *name* keeps its builders for the builds that ask for it."""
        node = self.nodes.get(name)
        return node is not None and self._keeps(node)

    def most_builds(self, name: str) -> int | None:
        """The most builds the label of the node *name* lets its builders run, all together; ``None`` without one.

        A value that is no number counts as 1: somebody wanted fewer builds there.
        """
        node = self.nodes.get(name)
        value = None if node is None else self._max_builds_of(node)
        return None if value is None else _whole_number(value) or 1

    def _max_builds_of(self, node: ClusterNode) -> str | None:
        return None if self.max_builds_label is None else node.later.labels.get(self.max_builds_label)

    def _max_builds_labels(self) -> dict[str, str]:
        return {name: value for name, node in self.nodes.items() if (value := self._max_builds_of(node)) is not None}

    def _keeps(self, node: ClusterNode) -> bool:
        return self.reserved_label is not None and node.later.labels.get(self.reserved_label) == "true"

    def expected(self) -> list[ReadyNode]:
        """Every node that is not reserved, as it is when it takes pods."""
        return [node.later for node in self.nodes.values() if not self._keeps(node)]


def _whole_number(value: str) -> int | None:
    """*value* as a whole number from 1 up; ``None`` for any other text. ``int`` alone takes ``1_0`` for ten."""
    return int(value) or None if value.isascii() and value.isdecimal() else None


class KubernetesProvider:
    name = "kubernetes"

    def __init__(self, settings: KubernetesSettings) -> None:
        self._settings = settings
        self._api: kr8s.asyncio.Api | None = None
        self.node_cache = NodeCache(
            annotation=settings.node_builds_annotation,
            reserved_label=settings.reserved_label,
            max_builds_label=settings.max_builds_label,
        )
        self.build_pods = BuildPodWatches()

    async def _client(self) -> kr8s.asyncio.Api:
        if self._api is None:
            with failing("opening the API"):
                try:
                    api = await kr8s.asyncio.api(
                        kubeconfig=None if self._settings.kubeconfig is None else str(self._settings.kubeconfig),
                        context=self._settings.context,
                        namespace=self._settings.namespace,
                    )
                except ValueError as error:
                    # kr8s' word for no kubeconfig and no service account: a node not yet set up.
                    raise ProviderError(f"kubernetes: no API: {error}") from error
            # The setter, not a session argument: kr8s makes a new session at each re-authentication.
            api.timeout = CALL_TIMEOUT
            self._api = api
        return self._api

    async def watch_cluster(self) -> None:
        """Keep :attr:`node_cache` and :attr:`build_pods` up to date, until cancelled: one watch of the nodes and one of the build
        pods, for every store. Needs ``list`` and ``watch`` on nodes, cluster-wide, and on pods in the namespace."""
        async with anyio.create_task_group() as watching:
            watching.start_soon(self._watch_nodes)
            watching.start_soon(self._watch_build_pods)

    async def _watch_nodes(self) -> None:
        cache = self.node_cache
        await list_and_watch(self._client, what="nodes", url="nodes", replace=cache.replace, apply=cache.apply)

    async def _watch_build_pods(self) -> None:
        await list_and_watch(
            self._client,
            what="build pods",
            url="pods",
            namespace=self._settings.namespace,
            namespaced=True,
            selector=f"{MANAGED_LABEL}={MANAGED_VALUE},{BUILD_LABEL}=true",
            replace=self.build_pods.replace,
            apply=self.build_pods.apply,
        )

    def _namespace(self, api: kr8s.asyncio.Api) -> str:
        return self._settings.namespace or api.namespace

    def _template(self, name: str) -> KubernetesTemplateSettings:
        try:
            return self._settings.templates[name]
        except KeyError:
            raise ProviderError(f"kubernetes: no template {name!r}") from None

    async def launch(self, template: str, tags: Mapping[str, str], user_data: str) -> Machine:
        spec = self._template(template)
        api = await self._client()
        namespace = self._namespace(api)
        name = pod_name(tags)
        with failing(f"creating pod {name}"):
            try:
                pod = await _call(api, "POST", "pods", namespace, pod_manifest(spec, name, tags))
            except kr8s.ServerError as error:
                if _quota(error):
                    raise NoCapacity(f"kubernetes: {error}") from error
                if _status_code(error) != HTTPStatus.CONFLICT:
                    raise
                # A launch whose answer was lost made it: the same tags name the same pod.
                pod = await _call(api, "GET", f"pods/{name}", namespace)
        try:
            with failing(f"creating secret {name}"):
                try:
                    secret = secret_manifest(name, str(pod["metadata"]["uid"]), user_data)
                    await _call(api, "POST", "secrets", namespace, secret)
                except kr8s.ServerError as error:
                    if _status_code(error) != HTTPStatus.CONFLICT:
                        raise
        except ProviderError:
            # The provisioner records a failed launch with no pod to end, and a pod without its Secret waits
            # in Pending for ever.
            with contextlib.suppress(ProviderError):
                await self.terminate(name)
            raise
        found = machine(pod)
        if found is None:
            raise ProviderError(f"kubernetes: pod {name} lost its tags")
        return found

    async def terminate(self, provider_id: str) -> None:
        api = await self._client()
        with failing(f"deleting pod {provider_id}"):
            try:
                await _call(
                    api, "DELETE", f"pods/{provider_id}", self._namespace(api), {"propagationPolicy": "Background"}
                )
            except kr8s.ServerError as error:
                if _status_code(error) != HTTPStatus.NOT_FOUND:
                    raise

    async def machines(self, tags: Mapping[str, str]) -> list[Machine]:
        api = await self._client()
        with failing("listing pods"):
            pods = [
                pod
                async for pod in api.get(
                    "pods",
                    namespace=self._settings.namespace,
                    label_selector={MANAGED_LABEL: MANAGED_VALUE},
                    raw=True,
                )
            ]
        found = [one for pod in pods if isinstance(pod, dict) and (one := machine(pod)) is not None]
        return [one for one in found if all(one.tags.get(key) == value for key, value in tags.items())]

    async def converge(self, machines: Sequence[Machine]) -> float | None:
        del machines
        return None

    async def close(self) -> None:
        # kr8s keeps one client per argument set for the thread and has no close.
        self._api = None

    async def ready_nodes(self) -> list[ReadyNode]:
        """Each node that takes new pods, from the node watch (:meth:`watch_cluster`). Before its first list, it waits:
        an empty answer would say no node takes a pod."""
        with failing("listing nodes"):
            await self.node_cache.synced.wait()
        return self.node_cache.ready()

    async def annotate_node(self, node: str, key: str, value: str | None) -> None:
        """Set the annotation *key* of *node*, or remove it for ``None``. A node that is gone needs none."""
        api = await self._client()
        patch = json.dumps({"metadata": {"annotations": {key: value}}})
        with failing(f"annotating node {node}"):
            try:
                async with api.call_api(
                    "PATCH",
                    version="v1",
                    url=f"nodes/{node}",
                    content=patch,
                    headers={"Content-Type": "application/merge-patch+json"},
                ):
                    pass
            except kr8s.ServerError as error:
                if _status_code(error) != HTTPStatus.NOT_FOUND:
                    raise

    def build_pod_template(self, template: str) -> KubernetesTemplateSettings:
        """The template build pods of a store start from; :exc:`ProviderError` for a name the settings lack."""
        return self._template(template)

    async def start_build_pod(
        self,
        template: str,
        name: str,
        owner: BuildPodOwner,
        job: Mapping[str, str],
        farm: FarmVolume | None = None,
        *,
        priority_class: str | None = None,
        runner: RunnerFill | None = None,
        size: PodSize | None = None,
        traceparent: str = "",
    ) -> None:
        """A pod for one build of *owner*, with *job* in a Secret it owns (nixidae/nixidae#1560, spike).

        *priority_class* replaces the template's. *runner* fills the template's runner container. The pod has no
        tags, so :meth:`machines` and the provisioner never see it.
        """
        spec = self._template(template)
        api = await self._client()
        manifest = build_pod_manifest(
            spec, name, owner, farm, priority_class=priority_class, runner=runner, size=size, traceparent=traceparent
        )
        namespace = self._namespace(api)
        with failing(f"creating build pod {name}"):
            try:
                pod = await _call(api, "POST", "pods", namespace, manifest)
            except kr8s.ServerError as error:
                if _quota(error):
                    raise NoCapacity(f"kubernetes: {error}") from error
                raise
        self.build_pods.created(name, pod, time.monotonic())
        try:
            with failing(f"creating secret {name}"):
                await _call(
                    api, "POST", "secrets", namespace, job_secret_manifest(name, str(pod["metadata"]["uid"]), job)
                )
        except ProviderError:
            with contextlib.suppress(ProviderError):
                await self.terminate(name)
            raise

    def build_memory(self, template: str) -> int | None:
        """:func:`template_memory` of the template by name."""
        return template_memory(self._template(template))

    async def delete_left_build_pods(self, owner: BuildPodOwner) -> list[str]:
        """Delete the build pods of *owner*'s store that another run made, and name them. Their Secrets go
        with them."""
        api = await self._client()
        with failing(f"deleting the build pods earlier runs of store {owner.store} left"):
            names: list[str] = []
            async with contextlib.aclosing(
                api.get("pods", namespace=self._namespace(api), label_selector=owner.others(), raw=True)
            ) as listed:
                async for pod in listed:
                    if not isinstance(pod, dict):
                        raise ProviderError(f"kubernetes: listing pods answered {type(pod).__name__}")
                    names.append(_name(pod))
        for name in names:
            await self.terminate(name)
        return names

    @contextlib.contextmanager
    def watching(self, name: str, watch: BuildPodWatch) -> Iterator[None]:
        """Keep *watch* up to date with build pod *name* inside the block, from the build pod watch
        (:meth:`watch_cluster`). Enter it before :meth:`start_build_pod`, so no change of the new pod is missed.

        No limit of its own: a pod waits for room and builds for as long as its deadline lets it.
        """
        self.build_pods.register(name, watch)
        try:
            yield
        finally:
            self.build_pods.forget(name)

    async def follow_build_pod(self, name: str, container: str) -> AsyncGenerator[str]:
        """The container's log lines, until the container ends. Only for a container that started: a pod that
        waits for room, as a low-priority pod does on a full cluster, answers a log request with 400."""
        api = await self._client()
        # The pod's own object, with no read: a read is one more call per build.
        pod = Pod({"metadata": {"name": name, "namespace": self._namespace(api)}}, api=api)
        # As long as the build: the pod's `activeDeadlineSeconds` bounds it.
        with failing(f"reading the log of build pod {name}", seconds=math.inf):
            async with contextlib.aclosing(pod.logs(container=container, follow=True, timeout=CALL_TIMEOUT)) as lines:
                async for line in lines:
                    yield line


BUILD_LABEL: Final = "pynixd.nixidae.org/build"
BUILD_STORE_LABEL: Final = "pynixd.nixidae.org/build-store"
BUILD_RUN_LABEL: Final = "pynixd.nixidae.org/build-run"
_LABEL_VALUE: Final = re.compile(r"[A-Za-z0-9]([A-Za-z0-9_.-]{0,61}[A-Za-z0-9])?")
JOB_VOLUME: Final = "pynixd-job"
JOB_DIR: Final = "/run/pynixd-job"


def build_store_label(store_id: str) -> str:
    """The label value that marks a store's build pods: the store's id, or a digest of an id no label can hold."""
    if _LABEL_VALUE.fullmatch(store_id):
        return store_id
    return hashlib.sha256(store_id.encode()).hexdigest()[:_HASH_CHARS]


SAFE_TO_EVICT: Final = "cluster-autoscaler.kubernetes.io/safe-to-evict"


@dataclass(frozen=True, slots=True)
class OwnerPod:
    """Central's own pod. The garbage collector deletes the build pods that name it once it is gone."""

    name: str
    uid: str

    def reference(self) -> Manifest:
        # Its controller, as central starts the build again in another pod: `kubectl drain` refuses a pod with no
        # controller without `--force` (`unreplicatedFilter` in `kubectl/pkg/drain/filters.go`).
        return {"apiVersion": "v1", "kind": "Pod", "name": self.name, "uid": self.uid, "controller": True}


@dataclass(frozen=True, slots=True)
class BuildPodOwner:
    """Who made a build pod: a store of one central, in one run of its process. A label holds each."""

    store: str
    run: str
    """New in each process: a pod of another run can never report, as its key died with that process."""
    pod: OwnerPod | None = None
    """Central's pod, when central runs in one. A restart in the same pod keeps it, so the sweep stays."""

    def labels(self) -> dict[str, str]:
        return {
            MANAGED_LABEL: MANAGED_VALUE,
            BUILD_LABEL: "true",
            BUILD_STORE_LABEL: build_store_label(self.store),
            BUILD_RUN_LABEL: self.run,
        }

    def others(self) -> str:
        """The selector of the store's pods that another run made."""
        mine = self.labels()
        run = mine.pop(BUILD_RUN_LABEL)
        return ",".join([*(f"{key}={value}" for key, value in mine.items()), f"{BUILD_RUN_LABEL}!={run}"])


@dataclass(frozen=True, slots=True)
class BuildPodEnd:
    exit_code: int | None
    """None when the container never ran, or the pod went before the kubelet wrote it."""
    message: str
    """The container's termination message: the build's result, or empty."""
    cause: str
    """Why the pod ended: ``PreemptionByScheduler``, ``Evicted``, ``DeadlineExceeded``, or the container's reason."""

    @property
    def disrupted(self) -> bool:
        return self.cause in DISRUPTIONS


KILL_REPORT_SECONDS: Final = 3.0
"""How long the kubelet may take to say why a container ended. It looks once a second."""
DISRUPTIONS: Final = frozenset(
    {
        "PreemptionByScheduler",
        "EvictionByEvictionAPI",
        "DeletionByTaintManager",
        "TerminationByKubelet",
        "DeletionByPodGC",
        "Evicted",
    }
)
"""Why Kubernetes takes a pod for its own reasons: the ``DisruptionTarget`` reasons, and the kubelet's
node-pressure ``Evicted``. A build pod ended so did nothing wrong."""


@dataclass(slots=True)
class BuildPodWatch:
    """What one watch of a build pod has seen (:meth:`KubernetesProvider._watch_build_pods`).

    The reason for an end is kept from each change, not read at the end: a pod can be gone by then. Measured:
    the scheduler preempted a build pod at 23:05:10, the kubelet killed it at 23:05:11, and a read at 23:05:23
    found nothing.
    """

    container: str
    placed: anyio.Event = field(default_factory=anyio.Event)
    """The scheduler put the pod on a node, or the pod ended."""
    settled: anyio.Event = field(default_factory=anyio.Event)
    """The container started, or the pod ended without it: its log can be read, or never will be."""
    ended: anyio.Event = field(default_factory=anyio.Event)
    ran: bool = False
    end: BuildPodEnd | None = None
    cause: str | None = None
    """The last reason seen for the pod's end (:func:`pod_end`)."""
    unschedulable: str | None = None
    """The scheduler's last word on why no node takes the pod: its ``PodScheduled`` condition's message."""
    never_placed: bool = False
    """:meth:`unplaced` ended the pod: no node took it in time."""
    out_of_memory: anyio.Event = field(default_factory=anyio.Event)
    """The kernel ended a container of the pod at its memory limit."""

    def saw(self, pod: Manifest) -> None:
        """One state of the pod. The log ends when the container exits, and the kubelet writes the container's
        end after that (measured: a crash read as still running), so the end waits for that state."""
        if self.ended.is_set():
            return
        if (pod.get("spec") or {}).get("nodeName"):
            self.placed.set()
        if _out_of_memory(pod):
            self.out_of_memory.set()
        for condition in (pod.get("status") or {}).get("conditions") or []:
            if condition.get("type") == "PodScheduled" and condition.get("status") == "False":
                self.unschedulable = str(condition.get("message") or condition.get("reason") or "")
        ending = pod_end(pod)
        self.cause = ending or self.cause
        if _started(pod, self.container):
            self.ran = True
            self.settled.set()
        terminated = _terminated(pod, self.container)
        if terminated is None and ending is None:
            return
        exit_code = (terminated or {}).get("exitCode")
        self._end(
            BuildPodEnd(
                exit_code=exit_code if isinstance(exit_code, int) else None,
                message=str((terminated or {}).get("message") or ""),
                cause=ending or str((terminated or {}).get("reason") or "exited"),
            )
        )

    async def killed_for_memory(self) -> bool:
        """Whether the kernel ended a container at its limit; asked after a failure, which comes before the kubelet's word."""
        with anyio.move_on_after(KILL_REPORT_SECONDS):
            await self.out_of_memory.wait()
        return self.out_of_memory.is_set()

    def gone(self) -> None:
        self._end(BuildPodEnd(exit_code=None, message="", cause=self.cause or "deleted"))

    def unplaced(self, seconds: float) -> None:
        """No node took the pod in *seconds*: end it, unless the scheduler placed it. A pod that no node can take
        waits for one for ever, and its ``activeDeadlineSeconds`` counts only from its start on a node."""
        if self.placed.is_set():
            return
        why = self.unschedulable or "the scheduler gave no reason"
        self.never_placed = True
        self._end(BuildPodEnd(exit_code=None, message="", cause=f"no node took it in {seconds:g} s ({why})"))

    def _end(self, end: BuildPodEnd) -> None:
        if self.ended.is_set():
            return
        self.end = end
        self.placed.set()
        self.settled.set()
        self.ended.set()


@dataclass(slots=True)
class _Registered:
    watch: BuildPodWatch
    created: float | None = None
    """The :func:`time.monotonic` at which the pod's create returned."""


@dataclass(slots=True)
class BuildPodWatches:
    """Each build pod's watch, by pod name, fed by one list and watch of every build pod (:func:`list_and_watch`).

    One watch per pod held one of the client's pool connections for the pod's life (nixidae/nixidae#1827).
    """

    watches: dict[str, _Registered] = field(default_factory=dict)

    def register(self, name: str, watch: BuildPodWatch) -> None:
        self.watches[name] = _Registered(watch)

    def created(self, name: str, pod: Manifest, at: float) -> None:
        """The create of pod *name* returned *pod* at *at*."""
        if (registered := self.watches.get(name)) is not None:
            registered.created = at
            registered.watch.saw(pod)

    def forget(self, name: str) -> None:
        self.watches.pop(name, None)

    def replace(self, pods: Sequence[Manifest], asked: float) -> None:
        """A list asked at *asked*. A pod it lacks is gone only when its create returned before that: a pod made
        later is in the watch that follows the list."""
        listed = {_name(pod): pod for pod in pods}
        for name, registered in list(self.watches.items()):
            if (pod := listed.get(name)) is not None:
                registered.watch.saw(pod)
            elif registered.created is not None and registered.created < asked:
                registered.watch.gone()

    def apply(self, kind: str, pod: Manifest) -> None:
        if (registered := self.watches.get(_name(pod))) is None:
            return
        registered.watch.saw(pod)
        if kind == "DELETED":
            registered.watch.gone()


def _container_state(pod: Manifest, container: str) -> Manifest:
    for status in (pod.get("status") or {}).get("containerStatuses") or []:
        if status.get("name") == container:
            state: Manifest = status.get("state") or {}
            return state
    return {}


def _out_of_memory(pod: Manifest) -> bool:
    statuses: list[Manifest] = (pod.get("status") or {}).get("containerStatuses") or []
    return any(
        ((status.get("state") or {}).get("terminated") or {}).get("reason") == "OOMKilled" for status in statuses
    )


def _terminated(pod: Manifest, container: str) -> Manifest | None:
    terminated: Manifest | None = _container_state(pod, container).get("terminated")
    return terminated


def _started(pod: Manifest, container: str) -> bool:
    return bool({"running", "terminated"} & _container_state(pod, container).keys())


def pod_end(pod: Manifest) -> str | None:
    """Why the pod ended or is ending, or None while it may still run.

    The scheduler and the kubelet mark a pod they remove with a ``DisruptionTarget`` condition before they
    delete it: its reason says preemption or eviction. A pod past ``activeDeadlineSeconds`` fails with
    ``DeadlineExceeded`` and never runs a container that waits.
    """
    status: Manifest = pod.get("status") or {}
    for condition in status.get("conditions") or []:
        if condition.get("type") == "DisruptionTarget" and condition.get("status") == "True":
            return str(condition.get("reason") or "DisruptionTarget")
    if status.get("phase") in {"Failed", "Succeeded"}:
        return str(status.get("reason") or status.get("phase"))
    return None


_STORE_PATH: Final = re.compile(r"/nix/store/[0-9a-df-np-sv-z]{32}-[A-Za-z0-9+\-._?=]+")
FARM_PRESENTATION: Final = {"presentation": "farm"}
"""nixkube's CSI attribute for one read-only bind per closure path (``nixkube/pkgs/nixkube/src/presentation.py``)."""
RUNNER_STORE_ATTRIBUTE: Final = "runnerStore"
TRACEPARENT_ATTRIBUTE: Final = "traceparent"
"""A farm volume's attribute: the build attempt's ``traceparent``, which nixkube's ``NodePublishVolume`` receives
and opens its span under (nixkube :data:`tracing.TRACEPARENT_ATTRIBUTE`). nixidae/nixidae#1654."""
"""nixkube's CSI attribute for the runner's own store in the farm: the closure of this path's references, at the
runner's chroot (:attr:`RunnerSandboxSpec.root`)."""
STORE_VOLUME_ANNOTATION: Final = "nixkube.nixidae.org/store-volume"
"""On a template's pod: nixkube's NRI plugin gives each container a writable ``/nix`` on this emptyDir, a farm of the
paths in :data:`NRI_PATHS_ANNOTATION` (nixkube ``nri/pod_store.py``). The farm's binds stay out of the node's mount table,
which a CSI farm's reach: nixidae/nixidae#1832."""
NRI_PATHS_ANNOTATION: Final = "nixkube/pod"
"""Not nixkube's ``nixkube/pod@<system>``: the API server refuses ``@`` in an annotation key (measured). The template's
``kubernetes.io/arch`` selector fixes the node's system instead."""


class FarmRoute(StrEnum):
    """How a template's pod gets its farm ``/nix``."""

    CSI = "csi"
    """The template's CSI volume, with the farm root in its attributes."""
    NRI = "nri"
    """nixkube's NRI plugin, on the emptyDir :data:`STORE_VOLUME_ANNOTATION` names, with the root in an annotation."""


def template_store_paths(template: KubernetesTemplateSettings) -> frozenset[str]:
    """Every store path the template's pod names: what its containers run, and what a farm ``/nix`` must hold.

    nixkube reads a pod the same way (:func:`extract_store_paths`). A path inside another names that one.
    """
    return frozenset(_STORE_PATH.findall(json.dumps(template.pod)))


def node_selector(template: KubernetesTemplateSettings) -> dict[str, str]:
    """The labels a node needs for the template's pod: its ``nodeSelector``."""
    return dict((template.pod.get("spec") or {}).get("nodeSelector") or {})


def pod_tolerations(template: KubernetesTemplateSettings) -> list[Manifest]:
    """The template pod's ``tolerations``."""
    return list((template.pod.get("spec") or {}).get("tolerations") or [])


@dataclass(frozen=True, slots=True)
class ReadyNode:
    """A node that takes new pods: its labels, and the taints a pod must tolerate to land there."""

    labels: Mapping[str, str]
    taints: tuple[Manifest, ...] = ()
    reasons: Mapping[str, str] = field(default_factory=dict)
    """Why a label of the node says no, by the label: the annotation ``<label>-error``, as ``nixkube/userns-error``."""


@dataclass(frozen=True, slots=True)
class PodPlacement:
    """What of a template decides which nodes its pod can land on."""

    template: str
    selector: Mapping[str, str]
    tolerations: Sequence[Manifest] = ()


_REPELLING: Final = frozenset({"NoSchedule", "NoExecute"})
"""The taint effects that keep a pod off a node. ``PreferNoSchedule`` only steers the scheduler."""


def _labels(node: Manifest) -> dict[str, str]:
    return dict((node.get("metadata") or {}).get("labels") or {})


def _reasons(node: Manifest) -> dict[str, str]:
    annotations: Mapping[str, str] = (node.get("metadata") or {}).get("annotations") or {}
    return {label: reason for label in _labels(node) if (reason := annotations.get(f"{label}-error"))}


def _repelling(node: Manifest) -> tuple[Manifest, ...]:
    return tuple(t for t in (node.get("spec") or {}).get("taints") or [] if t.get("effect") in _REPELLING)


def ready_node(node: Manifest) -> ReadyNode | None:
    """A node that takes new pods, or ``None`` for one that is not Ready or is cordoned."""
    if (node.get("spec") or {}).get("unschedulable"):
        return None
    conditions: list[Manifest] = (node.get("status") or {}).get("conditions") or []
    if not any(c.get("type") == "Ready" and c.get("status") == "True" for c in conditions):
        return None
    return ReadyNode(labels=_labels(node), taints=_repelling(node), reasons=_reasons(node))


_PASSING_TAINTS: Final = (
    "node.kubernetes.io/",
    "node.cloudprovider.kubernetes.io/",
    "karpenter.sh/disrupted",
    "karpenter.sh/unregistered",
    "ToBeDeletedByClusterAutoscaler",
)
"""How the key starts of a taint that says how a node is now, not what it is for. Kubernetes sets the first kind on a
node that is cordoned, not Ready or short of a resource."""


@dataclass(frozen=True, slots=True)
class ClusterNode:
    """A node of the cluster, whether it takes pods or not."""

    now: ReadyNode | None
    """``None`` for a node that takes no new pods."""
    later: ReadyNode
    """The node when it takes pods: without the taints of :data:`_PASSING_TAINTS`."""


def cluster_node(node: Manifest) -> ClusterNode:
    taints = tuple(t for t in _repelling(node) if not str(t.get("key") or "").startswith(_PASSING_TAINTS))
    return ClusterNode(now=ready_node(node), later=ReadyNode(_labels(node), taints, _reasons(node)))


def tolerates(toleration: Manifest, taint: Manifest) -> bool:
    """Whether *toleration* tolerates *taint*, as ``ToleratesTaint`` (k8s ``pkg/apis/core/v1/helper/helpers.go``).

    An empty effect matches every effect; an empty key with ``Exists`` matches every taint.
    """
    if (effect := toleration.get("effect")) and effect != taint.get("effect"):
        return False
    if (key := toleration.get("key")) and key != taint.get("key"):
        return False
    match toleration.get("operator") or "Equal":
        case "Exists":
            return True
        case "Equal":
            return bool(key) and (toleration.get("value") or "") == (taint.get("value") or "")
        case _:
            return False


def takes(placement: PodPlacement, node: ReadyNode) -> bool:
    """Whether the scheduler can put the pod on *node*: its labels satisfy the selector, and the pod tolerates
    each of its taints. Affinity and room are the scheduler's: a pod can still wait on a node this takes."""
    return all(node.labels.get(key) == value for key, value in placement.selector.items()) and all(
        any(tolerates(toleration, taint) for toleration in placement.tolerations) for taint in node.taints
    )


def first_placeable(placements: Sequence[PodPlacement], nodes: Sequence[ReadyNode]) -> str | None:
    """The first template some node takes a pod of, or ``None``."""
    for placement in placements:
        if any(takes(placement, node) for node in nodes):
            return placement.template
    return None


def why_none(placements: Sequence[PodPlacement], nodes: Sequence[ReadyNode]) -> str:
    """Why :func:`first_placeable` found none, for a person: the labels that no node has, and what the nodes say of them."""
    if not nodes:
        return "no node is Ready and takes new pods"
    wanted = {pair for placement in placements for pair in placement.selector.items()}
    missing = sorted((key, value) for key, value in wanted if all(node.labels.get(key) != value for node in nodes))
    if not missing:
        return "none matches the nodeSelector and tolerates its taints"
    said = "none has the label " + ", or ".join(f"{key}={value}" for key, value in missing)
    reasons = sorted({f"{key}: {node.reasons[key]}" for key, _ in missing for node in nodes if key in node.reasons})
    return f"{said} ({'; '.join(reasons)})" if reasons else said


def farm_volume(pod: Manifest, volume: str) -> Manifest:
    """The pod's CSI volume *volume*; :exc:`ValueError` when it has none of that name."""
    for entry in (pod.get("spec") or {}).get("volumes") or []:
        if entry.get("name") == volume and "csi" in entry:
            found: Manifest = entry
            return found
    raise ValueError(f"kubernetes: the template has no CSI volume {volume!r} for a build's farm")


def farm_route(pod: Manifest, volume: str) -> FarmRoute:
    """How *pod* gets its farm: by NRI when it names a store volume, else by its CSI volume *volume*. :exc:`ValueError`
    for a store volume that is no emptyDir of the pod, or no CSI volume *volume*."""
    store = ((pod.get("metadata") or {}).get("annotations") or {}).get(STORE_VOLUME_ANNOTATION)
    if store is None:
        farm_volume(pod, volume)
        return FarmRoute.CSI
    volumes: list[Manifest] = (pod.get("spec") or {}).get("volumes") or []
    if not any(entry.get("name") == store and "emptyDir" in entry for entry in volumes):
        raise ValueError(f"kubernetes: the template's {STORE_VOLUME_ANNOTATION} names no emptyDir {store!r}")
    return FarmRoute.NRI


@dataclass(frozen=True, slots=True)
class FarmVolume:
    """A build's farm: the template's CSI volume *volume* points at *root* for each node system of *systems*.
    *runner_root*, for a runner pod, is the path whose references make the runner's store: *runner_paths*, which
    the NRI route names to nixkube directly, so the runner's store holds no root of central's."""

    volume: str
    root: str
    systems: frozenset[str]
    runner_root: str | None = None
    runner_paths: frozenset[str] = frozenset()


@dataclass(frozen=True, slots=True)
class RunnerPod:
    """A template's runner container, which its annotation names, and the store path of its build shell, which
    Nix's sandbox holds as a ``sandbox-paths`` entry's. *launched*: nixkube binds :data:`LAUNCHER` in the runner, and the
    builder runs through it."""

    container: str
    shell: str | None = None
    launched: bool = False


def runner_pod(template: KubernetesTemplateSettings) -> RunnerPod | None:
    """The template's runner, or ``None`` for a template without one; :exc:`ValueError` for a runner that cannot be."""
    pod = template.pod
    annotations: Manifest = (pod.get("metadata") or {}).get("annotations") or {}
    container = annotations.get(SANDBOX_ANNOTATION)
    if not container:
        return None
    shell = None
    if (file := annotations.get(SHELL_ANNOTATION)) is not None:
        if (found := _STORE_PATH.match(str(file))) is None:
            raise ValueError(f"kubernetes: the template's {SHELL_ANNOTATION} {file!r} is not in the store")
        shell = found.group()
    runner = next((c for c in (pod.get("spec") or {}).get("containers") or [] if c.get("name") == container), None)
    if runner is None:
        raise ValueError(f"kubernetes: the template's {SANDBOX_ANNOTATION} names no container {container!r}")
    launched = LAUNCHER_ANNOTATION in annotations
    if launched and STORE_VOLUME_ANNOTATION not in annotations:
        raise ValueError(f"kubernetes: the template's {LAUNCHER_ANNOTATION} needs nixkube's NRI store route")
    return RunnerPod(container=container, shell=shell, launched=launched)


@dataclass(frozen=True, slots=True)
class RunnerFill:
    """What central writes into a build pod's runner container."""

    container: str
    invocation: RunnerInvocation
    network: bool
    """A fixed-output build: the runner keeps the pod's network."""
    launched: bool = False
    """:attr:`RunnerPod.launched`: the builder runs through :data:`LAUNCHER`."""


_QUANTITY: Final = re.compile(r"(\d+(?:\.\d+)?)([KMGT]i?|k)?")
_UNITS: Final = {None: 1, "k": 1000} | {
    f"{letter}{binary}": (1024 if binary else 1000) ** power
    for power, letter in enumerate("KMGT", 1)
    for binary in ("", "i")
}


def quantity_bytes(quantity: str) -> int:
    """A Kubernetes memory quantity, such as ``1Gi``."""
    if (found := _QUANTITY.fullmatch(quantity)) is None:
        raise ValueError(f"kubernetes: {quantity!r} is no memory quantity")
    return int(float(found[1]) * _UNITS[found[2]])


def template_memory(template: KubernetesTemplateSettings) -> int | None:
    """The memory in bytes that the template requests for the container that builds."""
    runner = runner_pod(template)
    building = runner.container if runner is not None else template.build_container or template.container
    containers: list[Manifest] = (template.pod.get("spec") or {}).get("containers") or []
    for container in containers:
        if building is None or container.get("name") == building:
            asked = ((container.get("resources") or {}).get("requests") or {}).get("memory")
            return None if asked is None else quantity_bytes(str(asked))
    return None


def build_pod_manifest(
    template: KubernetesTemplateSettings,
    name: str,
    owner: BuildPodOwner,
    farm: FarmVolume | None = None,
    *,
    priority_class: str | None = None,
    runner: RunnerFill | None = None,
    size: PodSize | None = None,
    traceparent: str = "",
) -> Manifest:
    """The template's pod for one build of *owner*: no tags, *owner*'s labels, and the job Secret at :data:`JOB_DIR`
    in its container. *size*'s requests replace the template's on the container the build runs in.
    *traceparent*, when not empty, goes on the pod and on its farm volume, so nixkube's spans join the build's.

    With *farm*, the pod asks nixkube for a farm of the build's root path: in its CSI volume, or by annotation
    for nixkube's NRI plugin (:func:`farm_route`). nixkube keys the path by the node's system, not the derivation's: an
    i686 build on an x86_64 node reads the x86_64 key.
    """
    pod: Manifest = copy.deepcopy(template.pod)
    if farm is not None and farm_route(pod, farm.volume) is FarmRoute.NRI:
        annotations = pod.setdefault("metadata", {}).setdefault("annotations", {})
        annotations[NRI_PATHS_ANNOTATION] = farm.root
        if farm.runner_root is not None:
            if runner is None or not farm.runner_paths:
                raise ValueError("kubernetes: a runner store on nixkube's NRI route needs the runner and its paths")
            # Its own store, of these alone, as Nix's sandbox: the pod's closure annotation is the controller's.
            annotations[STORE_CLOSURE_PREFIX + runner.container] = " ".join(sorted(farm.runner_paths))
    elif farm is not None:
        csi = farm_volume(pod, farm.volume)["csi"]
        csi["volumeAttributes"] = {
            **(csi.get("volumeAttributes") or {}),
            **dict.fromkeys(sorted(farm.systems), farm.root),
            **FARM_PRESENTATION,
            **({} if farm.runner_root is None else {RUNNER_STORE_ATTRIBUTE: farm.runner_root}),
            **({TRACEPARENT_ATTRIBUTE: traceparent} if traceparent else {}),
        }
    pod["apiVersion"] = "v1"
    pod["kind"] = "Pod"
    metadata = pod.setdefault("metadata", {})
    metadata["name"] = name
    metadata.pop("generateName", None)
    metadata.setdefault("labels", {}).update(owner.labels())
    if traceparent:
        metadata.setdefault("annotations", {})[TRACEPARENT_ANNOTATION] = traceparent
    if owner.pod is not None:
        others: list[Manifest] = metadata.get("ownerReferences") or []
        # The API server refuses a second controller.
        metadata["ownerReferences"] = [*({**one, "controller": False} for one in others), owner.pod.reference()]
    # Else Cluster Autoscaler keeps the node of a running build, for the pod's emptyDir. An eviction costs a new start.
    metadata.setdefault("annotations", {}).setdefault(SAFE_TO_EVICT, "true")
    spec = pod.setdefault("spec", {})
    spec["restartPolicy"] = "Never"
    if priority_class is not None:
        # The admission controller fills `priority` from the class name, and refuses a pod that sets both.
        spec["priorityClassName"] = priority_class
        spec.pop("priority", None)
    spec.setdefault("volumes", []).append({"name": JOB_VOLUME, "secret": {"secretName": name, "defaultMode": 0o400}})
    containers: list[Manifest] = spec.get("containers") or []
    target = next((c for c in containers if c.get("name") == template.container), None)
    if template.container is None and containers:
        target = containers[0]
    if target is None:
        raise ValueError(f"kubernetes: the template has no container {template.container!r}")
    target.setdefault("volumeMounts", []).append({"name": JOB_VOLUME, "mountPath": JOB_DIR, "readOnly": True})
    if runner is not None:
        builder = next((c for c in containers if c.get("name") == runner.container), None)
        if builder is None:
            raise ValueError(f"kubernetes: the template has no runner container {runner.container!r}")
        # The template's own fields go: the builder gets Nix's environment and nothing besides.
        builder.update(runner.invocation.container_fields())
        if runner.launched:
            builder["command"] = [LAUNCHER, LAUNCH_DIR, "--", *builder["command"]]
        builder.pop("envFrom", None)
        annotations = metadata.setdefault("annotations", {})
        annotations[SANDBOX_ANNOTATION] = runner.container
        if runner.network:
            annotations[NETWORK_ANNOTATION] = "true"
        else:
            annotations.pop(NETWORK_ANNOTATION, None)
    if size is not None:
        building = runner.container if runner is not None else template.build_container
        builder = target if building is None else next((c for c in containers if c.get("name") == building), None)
        if builder is None:
            raise ValueError(f"kubernetes: the template has no build container {building!r}")
        requests = builder.setdefault("resources", {}).setdefault("requests", {})
        if size.cpu_millis is not None:
            requests["cpu"] = f"{size.cpu_millis}m"
        if size.memory_bytes is not None:
            requests["memory"] = str(size.memory_bytes)
        if size.limited:
            builder["resources"].setdefault("limits", {})["memory"] = requests["memory"]
    return pod


def job_secret_manifest(name: str, pod_uid: str, job: Mapping[str, str]) -> Manifest:
    manifest = secret_manifest(name, pod_uid, "")
    manifest["stringData"] = dict(job)
    return manifest
