"""Whom the kubelet evicts when builds inside a DaemonSet's pod leave the node short of memory. nixidae/nixidae#1544.

The same builds, the same store, two priority classes. ``node`` is ``system-node-critical``, as nixkube's node pod is:
the kubelet never evicts such a pod, so it takes the next one. ``ds`` is below every ordinary pod. The kubelet's
threshold is raised over the floor of ``ds`` for this phase, so both kinds cross it.
"""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, Any, Final, cast

import anyio
import yaml
from builders import client, host_load, write
from k8s_api import cluster
from kr8s.asyncio.objects import Node, Pod
from memory import bystander

if TYPE_CHECKING:
    import kr8s.asyncio
    from vivarium_runner import Machine, Machines

CONFIG: Final = "/var/lib/kubelet/config.yaml"
EVICT_BELOW_MIB: Final = 2560
HELD: Final = 4
"""Builds of 1 GiB at once: the node of 7 GiB has less than the threshold left."""
BUILD_SECONDS: Final = 120
"""A builder that is evicted again and again never ends them. Whom the kubelet took is what counts."""


async def threshold(cp: Machine, memory: str) -> None:
    text = await cp.files.read_text(CONFIG)
    # The kubelet's own configuration, passed through.
    config: dict[str, Any] = yaml.safe_load(text)  # type: ignore[no-untyped-call]  # PyYAML ships no type hints
    config["evictionHard"] = {"memory.available": memory}
    config["evictionPressureTransitionPeriod"] = "5s"
    changed: str = yaml.safe_dump(config)  # type: ignore[no-untyped-call]  # PyYAML ships no type hints
    await cp.files.write_text(CONFIG, changed)
    await cp.units.restart("kubelet", wait=120)


async def settled(api: kr8s.asyncio.Api) -> None:
    """The node has no taint that keeps an ordinary pod away: not for memory, and not for a kubelet that is down."""
    with anyio.fail_after(180):
        while True:
            node = await Node.get("cp", api=api)
            raw = cast("dict[str, Any]", node.raw)  # kr8s types `raw` as a Box
            if not raw["spec"].get("taints"):
                return
            await anyio.sleep(1)


async def evicted(api: kr8s.asyncio.Api) -> list[str]:
    """The pods that the kubelet evicted, the first one first. A DaemonSet replaces its pod, so only the events tell."""
    found = []
    async for event in api.get("events", namespace="default", field_selector="reason=Evicted"):
        raw = cast("dict[str, Any]", event.raw)  # type: ignore[union-attr]  # an event is no string here; `raw` is a Box
        found.append((raw["firstTimestamp"], raw["involvedObject"]["name"]))
    return [name for _at, name in sorted(found)]


async def test(vms: Machines) -> None:
    cp, settings = vms.cp, vms.settings
    api = await cluster(vms)
    rows: list[dict[str, Any]] = []  # Any: a measurement
    for kind in ("node", "ds"):
        await settled(api)
        async for old in api.get("pods", namespace="default", field_selector="metadata.name=bystander"):
            if isinstance(old, Pod):
                await old.delete()
                await old.wait("delete", timeout=60)
        other = bystander(settings)
        other.api = api
        await other.create()
        await other.wait("condition=Ready", timeout=120)
        before = await evicted(api)
        await threshold(cp, f"{EVICT_BELOW_MIB}Mi")
        await settled(api)
        outcome = "built"
        try:
            await client(cp, settings, kind, "hold", HELD, timeout=BUILD_SECONDS)
        except Exception as error:  # noqa: BLE001 -- a build the eviction ended is a result
            outcome = str(error)[-200:]
        await threshold(cp, "100Mi")
        await anyio.sleep(10)
        gone = [name for name in await evicted(api) if name not in before]
        rows.append({"kind": kind, "evicted": gone, "builds": outcome, "host_load": host_load()})
        print(f"[test] {json.dumps(rows[-1])}")
        await write(vms, "evict", rows)
        await _ready(api, f"builder-{kind}")
    by_kind = {row["kind"]: row["evicted"] for row in rows}
    if any(name.startswith("builder-node") for name in by_kind["node"]) or not by_kind["node"]:
        raise AssertionError(f"the kubelet did not pass over the critical builder: {by_kind}")
    if not by_kind["ds"] or not by_kind["ds"][0].startswith("builder-ds"):
        raise AssertionError(f"the kubelet took another pod before the builder that held the memory: {by_kind}")


async def _ready(api: kr8s.asyncio.Api, app: str) -> None:
    with anyio.fail_after(120):
        while True:
            async for pod in api.get("pods", namespace="default", label_selector=f"app={app}"):
                if not isinstance(pod, Pod):
                    raise TypeError(pod)
                status = cast("dict[str, Any]", pod.raw).get("status", {})  # kr8s types `raw` as a Box
                if status.get("phase") == "Running":
                    return
            await anyio.sleep(1)
