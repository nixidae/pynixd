"""How the memory of builds inside one pod reaches the scheduler: in-place resize against a placeholder pod.

A DaemonSet's pod asks for 128 MiB whatever it builds, so the scheduler fills the node beside it. Two ways to tell it:
patch the pod's own requests (``pods/resize``), or make a pod that only holds the room. nixidae/nixidae#1544.
"""

from __future__ import annotations

import json
import time
from typing import TYPE_CHECKING, Any, Final, cast

import anyio
from builders import host_load, median, write
from k8s_api import cluster
from kr8s.asyncio.objects import DaemonSet, Node, Pod

if TYPE_CHECKING:
    import kr8s.asyncio
    from vivarium_runner import Machines

ROUNDS: Final = 5
POLL: Final = 0.02
BASE_MIB: Final = 128
SMALL_STEP_MIB: Final = 1024


def status(pod: Pod) -> dict[str, Any]:  # Any: a pod's status
    return dict(cast("dict[str, Any]", pod.raw).get("status", {}))  # kr8s types `raw` as a Box


def requested(pod: Pod) -> str:
    """What the kubelet has given the container."""
    return str(status(pod)["containerStatuses"][0].get("allocatedResources", {}).get("memory"))


async def builder(api: kr8s.asyncio.Api) -> Pod:
    async for pod in api.get("pods", label_selector="app=builder-ds"):
        if isinstance(pod, Pod):
            return pod
    raise AssertionError("no builder-ds pod")


async def resize(api: kr8s.asyncio.Api, pod: Pod, mib: int) -> float:
    """Ask for *mib* and answer the seconds of the API call."""
    patch = {"spec": {"containers": [{"name": "pynixd", "resources": {"requests": {"memory": f"{mib}Mi"}}}]}}
    began = time.monotonic()
    async with api.call_api(
        "PATCH",
        version="v1",
        namespace="default",
        url=f"pods/{pod.name}/resize",
        content=json.dumps(patch),
        headers={"Content-Type": "application/strategic-merge-patch+json"},
    ) as response:
        response.raise_for_status()
    return time.monotonic() - began


def waiting(name: str, mib: int, image: str) -> Pod:
    return Pod(
        {
            "metadata": {"name": name, "namespace": "default"},
            "spec": {
                "terminationGracePeriodSeconds": 0,
                "containers": [
                    {
                        "name": "hold",
                        "image": image,
                        "imagePullPolicy": "Never",
                        "command": ["sleep", "100000"],
                        "resources": {"requests": {"memory": f"{mib}Mi"}},
                    }
                ],
            },
        }
    )


async def until(check: Any, timeout: float = 60) -> float:  # Any: an async predicate over a refreshed pod
    began = time.monotonic()
    with anyio.fail_after(timeout):
        # The seconds are the measurement: a watch adds its own delay to them.
        while not await check():
            await anyio.sleep(POLL)
    return time.monotonic() - began


async def test(vms: Machines) -> None:
    api = await cluster(vms)
    pod = await builder(api)
    restarts = status(pod)["containerStatuses"][0]["restartCount"]
    calls, taken = [], []
    for step in range(ROUNDS):
        mib = BASE_MIB + (step % 2 + 1) * SMALL_STEP_MIB
        wanted = {f"{mib}Mi", f"{mib // 1024}Gi"}
        calls.append(await resize(api, pod, mib))

        async def given(wanted: set[str] = wanted) -> bool:
            await pod.refresh()
            return requested(pod) in wanted

        taken.append(calls[-1] + await until(given))
    node = await Node.get(vms.cp.name, api=api)
    room = int(str(node.raw["status"]["allocatable"]["memory"]).removesuffix("Ki")) // 1024

    # The scheduler counts the new request: a pod that would fit beside 128 MiB does not fit beside the resized one.
    big = BASE_MIB + room * 3 // 4
    await resize(api, pod, big)
    await anyio.sleep(1)
    late = waiting("late", room // 2, vms.settings["image"])
    late.api = api
    await late.create()

    async def refused() -> bool:
        await late.refresh()
        return any(c.get("reason") == "Unschedulable" for c in status(late).get("conditions", []))

    refused_after = await until(refused)
    # Give the room back: the waiting pod starts.
    await resize(api, pod, BASE_MIB)

    async def runs() -> bool:
        await late.refresh()
        return status(late).get("phase") == "Running"

    admitted_after = await until(runs, 120)

    # More than the node has left: does the kubelet refuse, and what does the pod keep?
    await resize(api, pod, big)
    await anyio.sleep(3)
    await pod.refresh()
    conditions = [c for c in status(pod)["conditions"] if c["type"].startswith("PodResize")]
    kept = requested(pod)
    await late.delete()
    given_later = await until(lambda: _is_given(pod, big), 120)
    await resize(api, pod, BASE_MIB)

    daemon_set = await DaemonSet.get("builder-ds", api=api)
    await anyio.sleep(2)
    await pod.refresh()
    held = []
    for step in range(ROUNDS):
        balloon = waiting(f"balloon-{step}", SMALL_STEP_MIB, vms.settings["image"])
        balloon.api = api
        began = time.monotonic()
        await balloon.create()

        async def placed(balloon: Pod = balloon) -> bool:
            await balloon.refresh()
            return status(balloon).get("phase") == "Running"

        await until(placed)
        held.append(time.monotonic() - began)
        await balloon.delete()
    row = {
        "resize_call_seconds": median(calls),
        "resize_given_seconds": median(taken),
        "placeholder_running_seconds": median(held),
        "pod_refused_after": round(refused_after, 2),
        "pod_started_after_release": round(admitted_after, 2),
        "resize_over_the_room": {"conditions": conditions, "kept": kept, "given_after_release": round(given_later, 2)},
        "restarts": status(pod)["containerStatuses"][0]["restartCount"] - restarts,
        "updated_pods": daemon_set.raw["status"].get("updatedNumberScheduled"),
        "host_load": host_load(),
    }
    print(f"[test] {json.dumps(row)}")
    await write(vms, "reserve", [row])
    if row["restarts"]:
        raise AssertionError("a resize of the requests restarted the builder, and its builds with it")


async def _is_given(pod: Pod, mib: int) -> bool:
    await pod.refresh()
    return requested(pod) == f"{mib}Mi"
