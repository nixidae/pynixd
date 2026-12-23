"""What the ha-build-pods phases share: the pair up on the cluster, and the build pods a build ran on."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

import anyio
from ha_helpers import NODES, holder
from k8s_api import BUILD_PODS, cluster
from kr8s.asyncio.objects import Pod
from takeover_ha import Rig, Takeover, client_store_started, survives

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

    import kr8s.asyncio
    from vivarium_runner import Machine, Machines

POD_GONE_SECONDS = 60
"""A sweep retries each few seconds, and a pod ends in its grace period of 5 s."""


async def up(vms: Machines, timeout: float) -> tuple[Machine, Machine]:
    """Both instances and the client running, and the client's store for the pair started."""
    for name in NODES:
        await vms[name].succeed("systemctl start --no-block pynixd.service")
    await vms.cp.wait_for_unit("pynixd.service")
    active, standby = await holder(vms, timeout)
    # STORE_START_BACKOFF's ceiling, past the time the pair took to come up.
    await client_store_started(vms.cp, timeout + 60)
    return active, standby


def rig(vms: Machines, timeout: float) -> Rig:
    """``cp`` sends each build, and its kernel runs the processes of each build pod."""
    return Rig(client=vms.cp, builder=vms.cp, start=lambda: up(vms, timeout))


async def build_pods(api: kr8s.asyncio.Api) -> set[str]:
    """The names of the build pods that exist now."""
    found: set[str] = set()
    async for pod in api.get(Pod, label_selector=BUILD_PODS):
        assert isinstance(pod, Pod), pod
        found.add(pod.name)
    return found


async def none_left(api: kr8s.asyncio.Api) -> None:
    """Until every build pod is gone: each holder deletes its own, and a new holder deletes the old one's."""
    with anyio.fail_after(POD_GONE_SECONDS):
        while left := await build_pods(api):
            print(f"[test] build pods left: {sorted(left)}")
            await anyio.sleep(2)


@dataclass(frozen=True, slots=True)
class PodTakeover:
    """What one build across a takeover showed, with the build pods it ran on."""

    takeover: Takeover
    pods: frozenset[str]
    """Every build pod that existed while the build ran."""

    def say(self, name: str) -> str:
        return f"{self.takeover.say(name)}, on the build pods {sorted(self.pods)}"


async def across(
    vms: Machines, name: str, failure: Callable[[Machine], Awaitable[None]], timeout: float
) -> PodTakeover:
    """:func:`takeover_ha.survives` on a build pod, then every build pod gone."""
    api = await cluster(vms)
    seen: set[str] = set()

    async def sample() -> None:
        while True:
            seen.update(await build_pods(api))
            await anyio.sleep(0.5)

    async with anyio.create_task_group() as sampling:
        sampling.start_soon(sample)
        takeover = await survives(vms, name, failure, timeout, rig(vms, timeout))
        sampling.cancel_scope.cancel()
    await none_left(api)
    return PodTakeover(takeover=takeover, pods=frozenset(seen))
