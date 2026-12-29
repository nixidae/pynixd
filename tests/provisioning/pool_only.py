"""A build that the controller can do runs on a machine of the pool when its client says so. nixidae/nixidae#2410.

The build needs no feature, so the controller would take it at once: the control, with `pynixd-pool` alone, shows that.
`pynixd-pool-only` keeps it off the controller, and it waits for a machine.
"""

from __future__ import annotations

import json
import re
import time

import anyio
from cloud_helpers import feature_expression, pool_instances, rows
from vivarium_runner import Machines

STEER = "pynix build --store daemon --option pynixd-pool big"
EXPECTED = re.compile(
    r"waits for a machine of pool 'big': one started at [0-9:]{8} UTC, and should take builds about \d+ seconds after"
)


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

    await controller.files.write_text("/root/only.err", "")
    known = {row["id"] for row in await rows(controller)}
    told_after: list[float] = []

    async def told() -> bool | None:
        return True if EXPECTED.search(await controller.files.read_text("/root/only.err")) else None

    async def read_while_it_boots() -> None:
        """nixidae/nixidae#2407: the client reads the time when it helps, before the machine is there."""
        await controller.until("the client to read when the machine comes", told, 60, poll=0.2)
        [row] = [row for row in await rows(controller) if row["id"] not in known]
        assert row["registeredAtMs"] is None, f"the machine joined before the client read of it: {row}"
        told_after.append(time.monotonic() - started)

    started = time.monotonic()
    async with anyio.create_task_group() as group:
        group.start_soon(read_while_it_boots)
        built = await controller.succeed(
            f"{STEER} --option pynixd-pool-only true --file /root/pool-only.nix 2>/root/only.err", timeout=600
        )
    print(f"[test] the client read when the machine should come {told_after[0]:.1f} s after it asked")
    path = json.loads(built.stdout)["outputs"]["out"]
    assert (await controller.files.read_text(path)).strip() == "only"
    [launched] = [one for one in await pool_instances(controller) if one["id"] not in before]
    builder = await cloud.wait_running(launched["id"])
    await builder.succeed(f"nix-store --check-validity {path}")
    said = await controller.files.read_text("/root/only.err")
    assert len(EXPECTED.findall(said)) == 1, said
    steps = ("pynixd asks for one now", "one started at ", "a machine of pool 'big' takes the build now")
    assert [said.count(step) for step in steps] == [1, 1, 1], said
    assert sorted(steps, key=said.index) == list(steps), said
    print(f"[test] a build for the pool only launched {launched['id']} in {time.monotonic() - started:.0f} s")

    await cloud.wait_ended(launched["id"], timeout=180)
