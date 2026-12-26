"""A build runs on a machine whose processors other work keeps busy, while that work goes on."""

from __future__ import annotations

from busy_helpers import BUSY_CPU_PRESSURE, built, cpu_pressure, drvs, every_core_busy, start_builds, waits
from cloud_helpers import until
from vivarium_runner import Machines


async def test(vms: Machines) -> None:
    vm, settings = vms.shipped, vms.settings
    builds = await drvs(vm, settings, "busy", 3, "echo > $out")
    async with every_core_busy(vm, settings):
        for number, (drv, out) in enumerate(builds):
            await start_builds(vm, f"build-busy-{number}", [drv])

            async def done(out: str = out) -> bool:
                seen = await waits(vm)
                assert not seen["no_store"], f"the only store is no candidate for a build: {dict(seen)}"
                return await built(vm, [out])

            await until(done, 60)
        pressure = await cpu_pressure(vm)
        assert pressure >= BUSY_CPU_PRESSURE, f"the machine was not busy while the builds ran: {pressure}"
    print(f"[test] {len(builds)} builds ran one after the other at a CPU pressure of {pressure} %")
