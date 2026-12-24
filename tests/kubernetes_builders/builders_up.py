"""The DaemonSets, and one build on every kind of builder. nixidae/nixidae#1544."""

from __future__ import annotations

import json

import anyio
from builders import KINDS, client
from k8s_api import cluster
from kr8s.asyncio.objects import DaemonSet, Pod, new_class
from vivarium_k8s import apply, wait_rolled_out
from vivarium_runner import Machines

PriorityClass = new_class("PriorityClass", version="scheduling.k8s.io/v1", namespaced=False, plural="priorityclasses")


async def test(vms: Machines) -> None:
    cp, settings = vms.cp, vms.settings
    api = await cluster(vms)
    # Below every ordinary pod, so the kubelet evicts a builder first; its own builds are its own to end.
    await PriorityClass(
        {"metadata": {"name": "pynixd-builder"}, "value": -1000, "preemptionPolicy": "Never"}, api=api
    ).create()
    await cp.wait_for_unit("pynixd-node-stores.service", timeout=600)
    for manifest in json.loads(await anyio.Path(settings["daemonSetFile"]).read_text()):
        applied = await apply(api, manifest)
        if not isinstance(applied, DaemonSet):
            raise TypeError(applied)
        await wait_rolled_out(applied, cp)
    for kind in KINDS:
        first = await client(cp, settings, kind, "small", 1, timeout=600)
        print(f"[test] {kind}: the first build took {first.seconds} s, and began after {first.started}")
    # pynixd moved the container's processes into a leaf below its cgroup, where a kubelet's exec probe also goes.
    async for pod in api.get("pods", label_selector="app=builder-ds"):
        if not isinstance(pod, Pod):
            raise TypeError(pod)
        said = await pod.exec([f"{settings['busybox']}/bin/cat", "/proc/self/cgroup"], container="pynixd")
        print(f"[test] an exec in the DaemonSet's pod runs in {said.stdout.decode().strip()}")
    scopes = (await cp.succeed("find /sys/fs/cgroup -name builds -type d")).stdout.split()
    for scope in scopes:
        print(f"[test] {scope} memory.max {(await cp.succeed(f'cat {scope}/memory.max')).stdout.strip()}")
    if len(scopes) < 1 + len(settings["daemonSets"]):
        raise AssertionError(f"a builder with a memory floor has no cgroup for its builds: {scopes}")
