"""How the memory of builds inside one pod reaches the scheduler: in-place resize against a placeholder pod.

A DaemonSet's pod asks for 128 MiB whatever it builds, so the scheduler fills the node beside it. Two ways to tell it:
patch the pod's own requests (``pods/resize``), or make a pod that only holds the room. nixidae/nixidae#1544.
"""

from __future__ import annotations

import json
import time
from functools import partial
from typing import TYPE_CHECKING, Any, Final, cast

import anyio
from builders import client, host_load, median, write
from k8s_api import cluster
from kr8s.asyncio.objects import DaemonSet, Node, Pod

if TYPE_CHECKING:
    import kr8s.asyncio
    from vivarium_runner import Machines

ROUNDS: Final = 5
POLL: Final = 0.02
BASE_MIB: Final = 128
SMALL_STEP_MIB: Final = 1024
HOLD_MIB: Final = 1024
"""What the `hold` workload keeps for 15 s."""


def status(pod: Pod) -> dict[str, Any]:  # Any: a pod's status
    return dict(cast("dict[str, Any]", pod.raw).get("status", {}))  # kr8s types `raw` as a Box


def requested(pod: Pod) -> str:
    """What the kubelet has given the container."""
    return str(status(pod)["containerStatuses"][0].get("allocatedResources", {}).get("memory"))


async def builder(api: kr8s.asyncio.Api, app: str) -> Pod:
    async for pod in api.get("pods", label_selector=f"app={app}"):
        if isinstance(pod, Pod):
            return pod
    raise AssertionError(f"no {app} pod")


async def resize(api: kr8s.asyncio.Api, pod: Pod, mib: int, container: str = "pynixd") -> float:
    """Ask for *mib* and answer the seconds of the API call."""
    patch = {"spec": {"containers": [{"name": container, "resources": {"requests": {"memory": f"{mib}Mi"}}}]}}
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
    pod = await builder(api, "builder-dstmp")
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
    # Its class may take no other pod's place, so this shows the scheduler's count and not a preemption.
    late.raw["spec"]["priorityClassName"] = "pynixd-build"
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

    daemon_set = await DaemonSet.get("builder-dstmp", api=api)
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
    follows = await followed(vms, api)
    restarted = status(pod)["containerStatuses"][0]["restartCount"] - restarts
    lost = {app: await preempted(vms, api, app, room) for app in ("builder-room", "builder-dstmp")}
    row = {
        "preempted": lost,
        **follows,
        "resize_call_seconds": median(calls),
        "resize_given_seconds": median(taken),
        "placeholder_running_seconds": median(held),
        "pod_refused_after": round(refused_after, 2),
        "pod_started_after_release": round(admitted_after, 2),
        "resize_over_the_room": {"conditions": conditions, "kept": kept, "given_after_release": round(given_later, 2)},
        "restarts": restarted,
        "updated_pods": daemon_set.raw["status"].get("updatedNumberScheduled"),
        "host_load": host_load(),
    }
    print(f"[test] {json.dumps(row)}")
    await write(vms, "reserve", [row])
    if row["restarts"]:
        raise AssertionError("a resize of the requests restarted the builder, and its builds with it")
    if not lost["builder-dstmp"]["resized_pod_lost"]:
        raise AssertionError("the control: a builder that asks for its builds' memory itself was not preempted")


async def followed(vms: Machines, api: kr8s.asyncio.Api) -> dict[str, float]:
    """How long after a build takes memory its builder asks the scheduler for it, and gives it back."""
    pod = await builder(api, "builder-room")

    async def asks(at_least: int, at_most: int) -> bool:
        await pod.refresh()
        said = cast("dict[str, Any]", pod.raw)["spec"]["containers"][0]["resources"]["requests"]["memory"]
        mib = int(said.removesuffix("Gi")) * 1024 if said.endswith("Gi") else int(said.removesuffix("Mi"))
        return at_least <= mib <= at_most

    times = {}
    async with anyio.create_task_group() as building:
        building.start_soon(partial(client, vms.cp, vms.settings, "ds", "hold", 1))
        times["follow_rise_seconds"] = round(await until(partial(asks, HOLD_MIB, 2 * HOLD_MIB)), 2)
    pod = await builder(api, "builder-room")
    times["follow_fall_seconds"] = round(await until(partial(asks, 1, 1)), 2)
    return times


async def preempted(vms: Machines, api: kr8s.asyncio.Api, app: str, room: int) -> dict[str, float | bool]:
    """An ordinary pod that does not fit beside the request of *app*'s pod: who goes, and how soon the pod runs."""
    pod = await builder(api, app)
    await resize(api, pod, room * 3 // 4, "pynixd" if app != "builder-room" else "room")
    await anyio.sleep(1)
    ordinary = waiting(f"ordinary-{app}", room // 2, vms.settings["image"])
    ordinary.api = api
    began = time.monotonic()
    await ordinary.create()

    async def runs() -> bool:
        await ordinary.refresh()
        return status(ordinary).get("phase") == "Running"

    await until(runs, 120)
    took = round(time.monotonic() - began, 2)
    gone = not await pod.exists()
    if not gone:
        # A preempted pod exists until its grace period ends, and `exists` does not read it again.
        await pod.refresh()
        gone = "deletionTimestamp" in cast("dict[str, Any]", pod.raw)["metadata"]
    await ordinary.delete()
    return {"ordinary_pod_runs_after": took, "resized_pod_lost": gone}


async def _is_given(pod: Pod, mib: int) -> bool:
    await pod.refresh()
    return requested(pod) == f"{mib}Mi"
