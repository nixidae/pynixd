"""Whom the kubelet evicts when builds inside a DaemonSet's pod leave the node short of memory. nixidae/nixidae#1544.

The same builds, the same store, two priority classes. ``node`` is ``system-node-critical``, as nixkube's node pod is:
the kubelet never evicts such a pod, so it takes the next one. ``ds`` is below every ordinary pod. The kubelet's
threshold is raised over the floor of ``ds`` for this phase, so both kinds cross it.
"""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, Any, Final, cast

import anyio
from builders import client, host_load, write
from k8s_api import cluster
from kr8s.asyncio.objects import Pod
from memory import bystander, pods

if TYPE_CHECKING:
    import kr8s.asyncio
    from vivarium_runner import Machine, Machines

CONFIG: Final = "/var/lib/kubelet/config.yaml"
EVICT_BELOW_MIB: Final = 2560
HELD: Final = 4
"""Builds of 1 GiB at once: the node of 7 GiB has less than the threshold left."""


async def threshold(cp: Machine, memory: str) -> None:
    await cp.succeed(
        f"""printf 'evictionHard:\\n  memory.available: "{memory}"\\nevictionPressureTransitionPeriod: 5s\\n' > /tmp/evict;"""
        f" grep -v '^evictionHard:\\|^  memory.available:\\|^evictionPressureTransitionPeriod:' {CONFIG} > /tmp/kubelet;"
        f" cat /tmp/kubelet /tmp/evict > {CONFIG}; systemctl restart kubelet"
    )


async def evicted(api: kr8s.asyncio.Api) -> set[str]:
    return {name for name, (_restarts, reason) in (await pods(api)).items() if reason == "Evicted"}


async def test(vms: Machines) -> None:
    cp, settings = vms.cp, vms.settings
    api = await cluster(vms)
    rows: list[dict[str, Any]] = []  # Any: a measurement
    for kind in ("node", "ds"):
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
        outcome = "built"
        try:
            await client(cp, settings, kind, "hold", HELD, timeout=300)
        except Exception as error:  # noqa: BLE001 -- a build the eviction ended is a result
            outcome = str(error)[-200:]
        await threshold(cp, "100Mi")
        await anyio.sleep(10)
        gone = await evicted(api) - before
        rows.append({"kind": kind, "evicted": sorted(gone), "builds": outcome, "host_load": host_load()})
        print(f"[test] {json.dumps(rows[-1])}")
        await write(vms, "evict", rows)
        await _ready(api, f"builder-{kind}")
    by_kind = {row["kind"]: row["evicted"] for row in rows}
    if any(name.startswith("builder-node") for name in by_kind["node"]) or not by_kind["node"]:
        raise AssertionError(f"the kubelet did not pass over the critical builder: {by_kind}")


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
