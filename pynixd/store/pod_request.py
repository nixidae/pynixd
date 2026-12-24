"""Tell the Kubernetes scheduler what the builds inside this pod hold (nixidae/nixidae#1544).

A pod that builds many derivations asks for the same memory whatever it builds, so the scheduler fills the node beside
it. :func:`follow` patches the memory request of a placeholder pod on the node in place (``pods/resize``, Kubernetes
1.33): its base, and what the builds hold in steps. Not pynixd's own pod: an ordinary pod that does not fit preempts a
pod of low priority, and every build in it (measured, ``tests/kubernetes_builders/reserve.py``). It sets no limit: the
builds' own is :mod:`the floor <pynixd_store.builder.memory_floor>`.
"""

from __future__ import annotations

import os
import time
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Final

import anyio
import anyio.to_thread
import kr8s.asyncio
import structlog

from pynixd_store.builder import cgroup
from pynixd_store.builder.memory_floor import held

from ..provisioning.kubernetes import REQUEST_SECONDS, failing, quantity_bytes
from ..provisioning.provider import ProviderError

if TYPE_CHECKING:
    from pathlib import Path

    from ..config import PodRequestSettings
    from ..provisioning.kubernetes import Manifest

SAMPLE_SECONDS: Final = 1.0
RETRY_SECONDS: Final = 5.0
"""The wait after a refused or unanswered call: a DaemonSet makes a new placeholder in seconds."""
RECHECK_SECONDS: Final = 10.0
"""How often to look, while builds hold memory, whether the placeholder and the builders are still the same pods."""
MIB: Final = 1024 * 1024

IGNORED_BYTES: Final = 32 * MIB
"""With no build, the cgroup still held 160 KiB of kernel memory, and that alone asked for a whole step."""

_log = structlog.get_logger(__name__)


def wanted_mib(held_bytes: int, base_mib: int, step_mib: int) -> int:
    """The base, and what the builds hold rounded up to whole steps, after :data:`IGNORED_BYTES`."""
    return base_mib + -(-max(0, held_bytes - IGNORED_BYTES) // (step_mib * MIB)) * step_mib


@dataclass(frozen=True, slots=True)
class Room:
    """What the pods of the node say: the placeholder, and whether another builder uses it too."""

    placeholder: str
    asks_mib: int
    older: bool = False
    """An older builder is still there: it leaves, and its last builds may run for an hour."""
    newer: bool = False
    """A newer builder is ready, so this one leaves."""


def read_room(placeholders: list[Manifest], builders: list[Manifest], me: str | None, container: str) -> Room | None:
    """The room of the builder pod *me*; ``None`` with no placeholder that stays."""
    room = next((pod for pod in placeholders if not pod["metadata"].get("deletionTimestamp")), None)
    if room is None:
        return None
    asks = next(it["resources"]["requests"]["memory"] for it in room["spec"]["containers"] if it["name"] == container)
    here = {pod["metadata"]["name"]: pod for pod in builders if pod.get("status", {}).get("phase") == "Running"}
    mine = here.pop(me, None) if me is not None else None
    return Room(
        placeholder=str(room["metadata"]["name"]),
        asks_mib=quantity_bytes(str(asks)) // MIB,
        older=mine is not None and any(_age(pod) < _age(mine) for pod in here.values()),
        newer=mine is not None and any(_age(pod) > _age(mine) and _ready(pod) for pod in here.values()),
    )


def _age(pod: Manifest) -> tuple[str, str]:
    return str(pod["metadata"]["creationTimestamp"]), str(pod["metadata"]["name"])


def _ready(pod: Manifest) -> bool:
    return any(it["type"] == "Ready" and it["status"] == "True" for it in pod["status"].get("conditions", []))


@dataclass(slots=True)
class Follower:
    """When to patch: a rise at once, a fall once it has lasted, so a run of small builds is not a run of patches.

    While a new builder replaces an old one, both hold memory and one placeholder stands for both. The new one asks for
    its own builds and for what the old one asked, until the old pod is gone. The old one writes no more.
    """

    lower_after: float
    base: int = 1
    asked: int | None = None
    """The MiB the pod asks for; ``None`` until the first patch, as a restarted container finds its last one."""
    pod: str | None = None
    others: int = 0
    """The MiB that an older builder's builds hold."""
    leaves: bool = False
    """A newer builder writes the request."""
    _lower_since: float | None = field(default=None, init=False)

    def sees(self, room: Room) -> None:
        if self.pod is None and room.older:
            self.others = max(0, room.asks_mib - self.base)
        elif self.pod == room.placeholder and room.older and self.asked is not None and room.asks_mib > self.asked:
            self.others += room.asks_mib - self.asked
            self.asked = room.asks_mib
        if not room.older:
            self.others = 0
        if room.placeholder != self.pod:
            self.pod, self.asked = room.placeholder, None
        self.leaves = room.newer

    @property
    def watches(self) -> bool:
        """Whether a change of the node's pods matters now, though the builds here do not change."""
        return self.leaves or self.others > 0 or (self.asked is not None and self.asked > self.base)

    def next(self, wanted: int, now: float) -> int | None:
        """The request to write now, or ``None``."""
        if self.asked is None or wanted > self.asked:
            self._lower_since = None
            return wanted
        if wanted == self.asked:
            self._lower_since = None
            return None
        if self._lower_since is None:
            self._lower_since = now
        return wanted if now - self._lower_since >= self.lower_after else None

    def wrote(self, asked: int) -> None:
        self.asked = asked
        self._lower_since = None


async def _pods(api: kr8s.asyncio.Api, selector: str, node: str) -> list[Manifest]:
    query = {"labelSelector": selector, "fieldSelector": f"spec.nodeName={node}"}
    with failing(f"finding the pods {selector}", seconds=REQUEST_SECONDS):
        async with api.call_api("GET", version="v1", url="pods", namespace=api.namespace, params=query) as response:
            pods: list[Manifest] = response.json().get("items") or []
    return pods


async def _look(api: kr8s.asyncio.Api, settings: PodRequestSettings, node: str) -> Room:
    builders = [] if settings.builders is None else await _pods(api, settings.builders, node)
    placeholders = await _pods(api, settings.selector, node)
    room = read_room(placeholders, builders, os.environ.get("KUBE_POD_NAME"), settings.container)
    if room is None:
        raise ProviderError(f"kubernetes: no pod {settings.selector} on {node}")
    return room


async def _patch(api: kr8s.asyncio.Api, pod: str, container: str, mib: int) -> None:
    body = {"spec": {"containers": [{"name": container, "resources": {"requests": {"memory": f"{mib}Mi"}}}]}}
    with failing(f"resizing pod {pod}", seconds=REQUEST_SECONDS):
        async with api.call_api(
            "PATCH",
            version="v1",
            url=f"pods/{pod}/resize",
            namespace=api.namespace,
            json=body,
            headers={"Content-Type": "application/strategic-merge-patch+json"},
        ):
            pass


def _held(builds: Path) -> int:
    return held(builds).kept


async def follow(settings: PodRequestSettings) -> None:
    """Patch the placeholder's memory request as the builds grow and shrink, until cancelled.

    The pod's service account needs ``list`` on ``pods`` and ``patch`` on ``pods/resize``. Without them, or without the
    API server, the request stays as it is and the builds go on.
    """
    node = os.environ.get("KUBE_NODE_NAME")
    if node is None:
        _log.warning("pod_request_off", reason="KUBE_NODE_NAME is not set")
        return
    builds = await anyio.to_thread.run_sync(cgroup.builds)
    if builds is None:
        _log.warning("pod_request_off", reason="no delegated cgroup with a memory controller")
        return
    follower = Follower(settings.lower_after, settings.base_mb)
    api: kr8s.asyncio.Api | None = None
    looked: float | None = None
    while True:
        own = wanted_mib(await anyio.to_thread.run_sync(_held, builds), settings.base_mb, settings.step_mb)
        now = time.monotonic()
        try:
            if api is None:
                api = await _open()
            # A preempted placeholder comes back with its base request and another name. Before each write too: a
            # write by a builder that leaves would hide what the new one holds.
            if (
                looked is None
                or (follower.watches and now - looked >= RECHECK_SECONDS)
                or (not follower.leaves and follower.next(own + follower.others, now) is not None)
            ):
                follower.sees(await _look(api, settings, node))
                looked = now
            asked = None if follower.leaves else follower.next(own + follower.others, now)
            if asked is not None and follower.pod is not None:
                await _patch(api, follower.pod, settings.container, asked)
        except ProviderError as error:
            _log.warning("pod_request_failed", pod=follower.pod, request_mib=own + follower.others, error=str(error))
            looked = None
            await anyio.sleep(RETRY_SECONDS)
            continue
        if asked is not None:
            _log.debug("pod_request", pod=follower.pod, request_mib=asked, others_mib=follower.others)
            follower.wrote(asked)
        await anyio.sleep(SAMPLE_SECONDS)


async def _open() -> kr8s.asyncio.Api:
    with failing("opening the API"):
        try:
            return await kr8s.asyncio.api()
        except ValueError as error:
            raise ProviderError(f"kubernetes: no API: {error}") from error
