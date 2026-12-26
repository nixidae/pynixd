"""With a minimum score of 0 the same burst leaves processors free, and its builds find no store."""

from __future__ import annotations

import anyio
from busy_helpers import built, gated_drvs, open_gate, start_builds, waits
from cloud_helpers import until
from vivarium_runner import Machines


async def test(vms: Machines) -> None:
    vm, settings = vms.minimum, vms.settings
    cores = int(settings["cores"])
    builds = await gated_drvs(vm, settings, 3 * cores)
    await start_builds(vm, "burst", [drv for drv, _ in builds])

    async def held() -> bool:
        seen = await waits(vm)
        return seen["building"] > 0 and seen["no_store"] > 0

    await until(held, 60)
    # The gate stays shut, so nothing ends: what runs after some samples of the monitor is all that ever runs.
    await anyio.sleep(10)
    seen = await waits(vm)
    print(f"[test] {dict(seen)}")
    assert 0 < seen["building"] < cores, f"a minimum of 0 did not hold the burst back: {dict(seen)}"
    assert seen["no_store"] == len(builds) - seen["building"]
    await open_gate(vm, settings)

    async def all_built() -> bool:
        return await built(vm, [out for _, out in builds])

    await until(all_built, 180)
