"""The client starts while no instance is ready: its store's start fails, and a build sent then waits for the pair.

The case of a client that starts during a takeover. The start of ``ha`` fails for want of a connection (haproxy
accepts and closes), so placement holds the build up to ``unreachable_wait`` while the restart loop starts the
store again. nixidae/nixidae#1901.
"""

from __future__ import annotations

import time

import anyio
from cloud_helpers import feature_drv, until
from daemon_helpers import PYNIXD, as_tester, restart_and_wait, stop_and_wait
from ha_helpers import NODES, takeover_bound
from takeover_ha import last_start_event, up
from vivarium_runner import Machines

# Seconds the pair stays down after the build is sent: past a pass or two, inside the client's unreachable_wait.
DOWN = 15


async def test(vms: Machines) -> None:
    client = vms.client
    await up(vms, takeover_bound(vms))
    for name in NODES:
        await stop_and_wait(vms[name])
    await restart_and_wait(client)

    async def failed() -> bool:
        return await last_start_event(client) == "store_start_failed"

    await until(failed, 60)
    drv, out = await feature_drv(client, vms.settings, "cold-start", "echo cold-start > $out")
    sent = 0.0

    async def build() -> None:
        await as_tester(client, f"nix-store --realise {drv}", timeout=300)

    async with anyio.create_task_group() as tg:
        tg.start_soon(build)
        sent = time.monotonic()
        await anyio.sleep(DOWN)
        for name in NODES:
            await vms[name].units.start(PYNIXD)
    took = time.monotonic() - sent
    assert (await client.execute(f"nix-store --check-validity {out}")).returncode == 0, f"the client lacks {out}"
    print(f"[test] a build sent while the client's store failed its start returned {took:.1f} s later")
