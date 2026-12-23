"""Both instances stop in the middle of a build: the client's build fails, in about its ``unreachable_wait``.

The control of the other phases: with no instance to take over, the same build must fail, and not hang.
"""

from __future__ import annotations

import time

import anyio
from cloud_helpers import feature_drv, until
from daemon_helpers import attempt
from ha_helpers import NODES, takeover_bound
from takeover_ha import BUILD_SECONDS, build_pids, up
from vivarium_runner import Machines

# A reconnect after the deadline and a session's teardown.
SLACK = 60


async def test(vms: Machines) -> None:
    await up(vms, takeover_bound(vms))
    wait = float(vms.settings["unreachableWait"])
    drv, _out = await feature_drv(
        vms.client, vms.settings, "down", f": takeover-down; ${{bb}}/bin/sleep {BUILD_SECONDS}; echo down > $out"
    )
    result: tuple[int, str] | None = None
    started = 0.0

    async def build() -> None:
        nonlocal result
        result = await attempt(vms.client, f"nix-store --realise {drv}", timeout=wait + 4 * SLACK)

    async with anyio.create_task_group() as tg:
        tg.start_soon(build)

        async def running() -> bool:
            return bool(await build_pids(vms.builder, "down"))

        await until(running, 120)
        started = time.monotonic()
        for name in NODES:
            await vms[name].succeed("systemctl kill --signal=KILL pynixd.service && systemctl stop pynixd.service")
    took = time.monotonic() - started
    for name in NODES:
        await vms[name].succeed("systemctl start --no-block pynixd.service")
    assert result is not None
    status, stderr = result
    assert status != 0, "the build succeeded with both instances down"
    assert took < wait + SLACK, f"the build failed {took:.1f} s after both stopped, past unreachable_wait {wait} s"
    print(f"[test] with both instances down the build failed {took:.1f} s later: {stderr.strip().splitlines()[-1:]}")
