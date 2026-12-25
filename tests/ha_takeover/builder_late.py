"""The builder dials the new holder only after a build for it came: the build waits, then succeeds.

The new holder knows the builder's platform from the store database (docs/design/builder-platforms.md), so the
build queues. Without the seed (``remember_platforms = 0``) it fails at once with "missing system features": the
race ``cold-start`` lost on 2026-12-24.
"""

from __future__ import annotations

import time

import anyio
from cloud_helpers import feature_drv
from daemon_helpers import PYNIXD, as_tester, stop_and_wait
from ha_helpers import holder, takeover_bound
from takeover_ha import running_log, up
from vivarium_runner import Machines

# Seconds the build waits with no builder: past several scheduler passes.
LATE = 15


async def test(vms: Machines) -> None:
    bound = takeover_bound(vms)
    active, _standby = await up(vms, bound)
    await stop_and_wait(vms.builder)
    await stop_and_wait(active)
    new, _ = await holder(vms, bound)
    assert any("builder_platforms_seeded" in line for line in await running_log(new)), "the new holder seeded nothing"
    drv, out = await feature_drv(vms.client, vms.settings, "builder-late", "echo builder-late > $out")
    sent = 0.0

    async def build() -> None:
        await as_tester(vms.client, f"nix-store --realise {drv}", timeout=300)

    async with anyio.create_task_group() as tg:
        tg.start_soon(build)
        sent = time.monotonic()
        await anyio.sleep(LATE)
        await vms.builder.units.start(PYNIXD)
    took = time.monotonic() - sent
    await active.units.start(PYNIXD)
    assert (await vms.client.execute(f"nix-store --check-validity {out}")).returncode == 0, f"the client lacks {out}"
    print(f"[test] a build sent {LATE} s before its builder dialled the new holder returned {took:.1f} s later")
