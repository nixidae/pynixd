"""Control: a restart of the standby mid-build. The standby sweeps no pod, so the build runs once on one pod.

A standby that swept as it started would delete the holder's running pod, and the build would run twice.
"""

from __future__ import annotations

import shlex

import anyio
from cloud_helpers import feature_drv, until
from daemon_helpers import PYNIXD, as_tester
from ha_helpers import holder, probe, takeover_bound
from k8s_api import cluster
from pods_ha import build_pods, none_left, up
from takeover_ha import BUILD_SECONDS, build_pids
from vivarium_runner import Machine, Machines

NAME = "standby-restart"


async def standby_again(vm: Machine, vms: Machines) -> bool:
    """Whether *vm* answers as a standby: alive, not ready."""
    return await probe(vm, vms, "/healthz") == 200 and await probe(vm, vms, "/readyz") == 503


async def realise(cp: Machine, drv: str) -> None:
    await as_tester(cp, f"nix-store --realise {drv}", timeout=900)


async def test(vms: Machines) -> None:
    cp = vms.cp
    bound = takeover_bound(vms)
    api = await cluster(vms)
    active, standby = await up(vms, bound)
    drv, out = await feature_drv(
        cp, vms.settings, NAME, f": takeover-{NAME}; ${{bb}}/bin/sleep {BUILD_SECONDS}; echo {NAME} > $out"
    )
    pids: set[int] = set()
    pods: set[str] = set()

    async def sample() -> None:
        while True:
            pids.update(await build_pids(cp, NAME))
            pods.update(await build_pods(api))
            await anyio.sleep(0.5)

    async with anyio.create_task_group() as sampling:
        sampling.start_soon(sample)
        async with anyio.create_task_group() as building:
            building.start_soon(realise, cp, drv)

            async def running() -> bool:
                return bool(await build_pids(cp, NAME))

            await until(running, 300)
            before = await standby.units.main_pid(PYNIXD)
            # Not restart_and_wait: the unit stays activating until its process holds the lease.
            await standby.units.restart(PYNIXD)

            async def back() -> bool:
                return await standby.units.main_pid(PYNIXD) not in (before, 0) and await standby_again(standby, vms)

            await until(back, bound)
            print(f"[test] the standby {standby.name} restarted while the build ran")
        sampling.cancel_scope.cancel()
    now_active, _ = await holder(vms, bound)
    assert now_active is active, f"{now_active.name} holds the lease, not {active.name}"
    assert (await cp.execute(f"nix-store --check-validity {shlex.quote(out)}")).returncode == 0, (
        f"the client lacks {out} after its build returned"
    )
    assert len(pids) == 1, f"the build ran in the processes {sorted(pids)}, not in one"
    assert len(pods) == 1, f"the build ran on the build pods {sorted(pods)}, not on one"
    await none_left(api)
    print(f"[test] the build ran once, on the one build pod {next(iter(pods))}")
