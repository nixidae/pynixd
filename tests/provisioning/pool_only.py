"""A build that the controller can do runs on a machine of the pool when its client says so. nixidae/nixidae#2410.

The build needs no feature, so the controller would take it at once: the control, with `pynixd-pool` alone, shows that.
`pynixd-pool-only` keeps it off the controller, and it waits for a machine.
"""

from __future__ import annotations

import json
import time

from cloud_helpers import feature_expression, pool_instances
from vivarium_runner import Machines

STEER = "pynix build --store daemon --option pynixd-pool big"


async def test(vms: Machines) -> None:
    cloud, controller = vms.cloud, vms.controller
    assert cloud is not None
    before = {one["id"] for one in await pool_instances(controller)}

    for name in ("control", "only"):
        expression = feature_expression(vms.settings, f"pool-{name}", f"echo {name} > $out", "")
        await controller.files.write_text(f"/root/pool-{name}.nix", expression)
    await controller.succeed(f"{STEER} --file /root/pool-control.nix", timeout=120)
    assert {one["id"] for one in await pool_instances(controller)} == before, "the free controller did not build it"
    print("[test] a build that names the pool runs on the free controller")

    started = time.monotonic()
    built = await controller.succeed(
        f"{STEER} --option pynixd-pool-only true --file /root/pool-only.nix 2>/root/only.err", timeout=600
    )
    path = json.loads(built.stdout)["outputs"]["out"]
    assert (await controller.files.read_text(path)).strip() == "only"
    [launched] = [one for one in await pool_instances(controller) if one["id"] not in before]
    builder = await cloud.wait_running(launched["id"])
    await builder.succeed(f"nix-store --check-validity {path}")
    said = await controller.files.read_text("/root/only.err")
    assert "waits for a machine of pool 'big'" in said, said
    print(f"[test] a build for the pool only launched {launched['id']} in {time.monotonic() - started:.0f} s")

    await cloud.wait_ended(launched["id"], timeout=180)
