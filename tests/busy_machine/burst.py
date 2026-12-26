"""An idle machine starts a build for each of its processors at once, and the others wait for its build limit."""

from __future__ import annotations

from busy_helpers import built, gated_drvs, open_gate, start_builds, waits
from cloud_helpers import until
from vivarium_runner import Machines


async def test(vms: Machines) -> None:
    vm, settings = vms.shipped, vms.settings
    cores = int(settings["cores"])
    builds = await gated_drvs(vm, settings, 3 * cores)
    await start_builds(vm, "burst", [drv for drv, _ in builds])

    async def one_per_core() -> bool:
        seen = await waits(vm)
        print(f"[test] {dict(seen)}")
        assert not seen["no_store"], f"the only store is no candidate for a build: {dict(seen)}"
        return seen["building"] >= cores

    await until(one_per_core, 60)
    await open_gate(vm, settings)

    async def all_built() -> bool:
        return await built(vm, [out for _, out in builds])

    await until(all_built, 120)
    print(f"[test] {cores} of {len(builds)} builds ran at once on {cores} processors, then the rest")
