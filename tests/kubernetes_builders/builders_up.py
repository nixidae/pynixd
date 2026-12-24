"""The DaemonSets, and one build on every kind of builder. nixidae/nixidae#1544."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, Any

import anyio
from builders import KINDS, Timed, client
from k8s_api import cluster
from kr8s.asyncio.objects import DaemonSet, Pod, new_class
from vivarium_k8s import apply, wait_rolled_out
from vivarium_runner import Machine, MachineError, Machines

if TYPE_CHECKING:
    from collections.abc import Mapping

PriorityClass = new_class("PriorityClass", version="scheduling.k8s.io/v1", namespaced=False, plural="priorityclasses")


async def first_build(cp: Machine, settings: Mapping[str, Any], kind: str) -> Timed:  # Any: a test's settings
    """A build once a builder of *kind* is registered: its pod runs a few seconds before, and nothing says when."""
    with anyio.fail_after(120):
        while True:
            try:
                return await client(cp, settings, kind, "small", 1, timeout=600)
            except MachineError as error:
                if "missing system features" not in str(error):
                    raise
            await anyio.sleep(1)


async def test(vms: Machines) -> None:
    cp, settings = vms.cp, vms.settings
    api = await cluster(vms)
    # Below every ordinary pod, so the kubelet evicts a builder first; its own builds are its own to end. The
    # placeholder is below the builder: an ordinary pod that does not fit takes its place.
    for name, value in (("pynixd-builder", -1000), ("pynixd-room", -1001)):
        await PriorityClass({"metadata": {"name": name}, "value": value, "preemptionPolicy": "Never"}, api=api).create()
    await cp.wait_for_unit("pynixd-node-stores.service", timeout=600)
    for manifest in json.loads(await anyio.Path(settings["daemonSetFile"]).read_text()):
        applied = await apply(api, manifest)
        if isinstance(applied, DaemonSet):
            await wait_rolled_out(applied, cp)
    for kind in KINDS:
        first = await first_build(cp, settings, kind)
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
