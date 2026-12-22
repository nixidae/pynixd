"""What the builder-takeover phases share: a build only the builder takes, and its run across a failure."""

from __future__ import annotations

from typing import TYPE_CHECKING

import anyio
from cloud_helpers import feature_drv, until
from daemon_helpers import as_tester

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

    from vivarium_runner import Machine, Machines

BUILD_SECONDS = 25
"""Long enough that each failure lands while the build runs."""


async def running(builder: Machine, name: str) -> bool:
    """Whether the build of *name* runs on *builder*: its script names it in its command line."""
    return await builder.count_processes(f"takeover-{name}") > 0


async def valid(vm: Machine, path: str) -> bool:
    return (await vm.execute(f"nix-store --check-validity {path}")).returncode == 0


async def kill_pynixd(builder: Machine) -> None:
    """End the builder's pynixd and every build in its cgroup at once, as a pod's death does."""
    await builder.succeed("systemctl kill --signal=KILL pynixd.service")


async def survives(vms: Machines, name: str, failure: Callable[[Machines], Awaitable[None]]) -> None:
    """A build that only the builder takes runs there, *failure* ends it, and the client's build still succeeds.

    The build must start on the builder a second time after the failure: the client retried it there.
    """
    client, builder = vms.client, vms.builder
    # A phase that failed before its failure ended may have left the builder stopped.
    await builder.succeed("systemctl start pynixd.service")
    await builder.wait_for_unit("pynixd.service")
    drv, out = await feature_drv(
        client, vms.settings, name, f": takeover-{name}; ${{bb}}/bin/sleep {BUILD_SECONDS}; echo {name} > $out"
    )

    async def build() -> None:
        await as_tester(client, f"nix-store --realise {drv}", timeout=900)

    async with anyio.create_task_group() as tg:
        tg.start_soon(build)
        await until(lambda: running(builder, name), 120)
        await failure(vms)

        async def stopped() -> bool:
            return not await running(builder, name)

        await until(stopped, 30)
        await until(lambda: running(builder, name), 600)
    assert await valid(client, out), f"the client lacks {out} after its build returned"
