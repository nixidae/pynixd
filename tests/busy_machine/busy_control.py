"""With a minimum score of 0 builds on a busy machine find no store, though the machine runs none."""

from __future__ import annotations

from busy_helpers import built, drvs, every_core_busy, start_builds, waits
from cloud_helpers import until
from vivarium_runner import Machines

BUILDS = 12
"""More than one: the host may take processor time from the guest, which reads as idle time and lets a build start."""


async def test(vms: Machines) -> None:
    vm, settings = vms.minimum, vms.settings
    builds = await drvs(vm, settings, "busy", BUILDS, "echo > $out")
    async with every_core_busy(vm, settings):
        await start_builds(vm, "build-busy", [drv for drv, _ in builds])

        async def held() -> bool:
            seen = await waits(vm)
            print(f"[test] {dict(seen)}")
            return seen["no_store"] > 0 and seen["building"] == 0

        await until(held, 60)

    async def done() -> bool:
        return await built(vm, [out for _, out in builds])

    await until(done, 180)
