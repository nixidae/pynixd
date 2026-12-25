"""What the ha-builder-takeover phases share: the pair up with the builder on the holder, and a build across a takeover."""

from __future__ import annotations

import shlex
import time
from dataclasses import dataclass
from typing import TYPE_CHECKING

import anyio
from cloud_helpers import feature_drv, until
from daemon_helpers import PYNIXD, as_tester, kill_and_keep_down, stop_and_wait
from ha_helpers import NODES, holder

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

    from vivarium_runner import Machine, Machines

BUILD_SECONDS = 25
"""Long enough that the takeover lands while the build runs."""


@dataclass(frozen=True, slots=True)
class Takeover:
    """What one build across a takeover showed."""

    takeover: float
    """Seconds from the failure to a new holder's ``/readyz`` 200."""
    returned: float
    """Seconds from the new holder's readiness to the client's build returning."""
    runs: int
    """How many processes ran the build on the builder: 1 if it ran on, 2 if it ran again."""

    def say(self, name: str) -> str:
        how = "ran on" if self.runs == 1 else f"ran {self.runs} times"
        return (
            f"{name}: the new holder was ready {self.takeover:.1f} s after the failure, the build {how} "
            f"and returned {self.returned:.1f} s later"
        )


async def running_log(vm: Machine) -> list[str]:
    """The journal lines of the pynixd process that runs on *vm* now, not of the ones before it."""
    invocation = (await vm.units.info(PYNIXD))["InvocationID"]
    done = await vm.execute(f"journalctl -o cat -u {PYNIXD} _SYSTEMD_INVOCATION_ID={invocation}")
    return done.stdout.splitlines()


async def registrations(vm: Machine) -> int:
    """How many times the running pynixd on *vm* registered the builder through its reverse acceptor."""
    return sum("reverse_store_added" in line and '"builder"' in line for line in await running_log(vm))


async def has_builder(vm: Machine, timeout: float) -> None:
    async def registered() -> bool:
        return await registrations(vm) > 0

    await until(registered, timeout)


async def last_start_event(client: Machine) -> str:
    """The last start event of the client's store ``ha`` in the running pynixd, or ``""``."""
    events = [
        event
        for line in await running_log(client)
        if '"ha"' in line
        for event in ("store_start_failed", "store_start_recovered")
        if event in line
    ]
    return events[-1] if events else ""


async def client_store_started(client: Machine, timeout: float) -> None:
    """Until the client's store ``ha`` is started: its last start event is not a failure.

    The client starts at boot, before any instance is ready, so the first starts of ``ha`` fail. ``cold_start``
    is the phase that sends a build then.
    """

    async def started() -> bool:
        return await last_start_event(client) != "store_start_failed"

    await until(started, timeout)


async def up(vms: Machines, timeout: float) -> tuple[Machine, Machine]:
    """Both instances, the builder and the client running, the builder registered with the holder, and the
    client's store for the pair started."""
    for name in NODES:
        await vms[name].units.start(PYNIXD)
    for vm in (vms.builder, vms.client):
        await vm.units.wait(PYNIXD)
    active, standby = await holder(vms, timeout)
    await has_builder(active, timeout)
    # STORE_START_BACKOFF's ceiling, past the time the pair took to come up.
    await client_store_started(vms.client, timeout + 60)
    return active, standby


async def build_pids(builder: Machine, name: str) -> set[int]:
    """The processes on *builder* that run the build *name*: its script names it in its command line."""
    marker = f"takeover-{name}"
    return {one["pid"] for one in await builder.processes() if marker in one["cmdline"]}


@dataclass(frozen=True, slots=True)
class Rig:
    """Where a build across a takeover runs."""

    client: Machine
    """The pynixd that sends the build to the pair."""
    builder: Machine
    """The machine whose processes run the build: the builder, or the node of a build pod."""
    start: Callable[[], Awaitable[tuple[Machine, Machine]]]
    """Brings the pair up, ready to build, and answers the holder and the standby."""


async def survives(
    vms: Machines,
    name: str,
    failure: Callable[[Machine], Awaitable[None]],
    timeout: float,
    rig: Rig | None = None,
) -> Takeover:
    """A build only the builder takes starts through the holder, *failure* ends the holder, and the build succeeds.

    *timeout* bounds a takeover. The old holder starts again after it, as a new pod. *rig* defaults to the guests
    ``client`` and ``builder`` of ``tests.ha-builder-takeover``.
    """
    if rig is None:
        rig = Rig(client=vms.client, builder=vms.builder, start=lambda: up(vms, timeout))
    client, builder = rig.client, rig.builder
    active, standby = await rig.start()
    drv, out = await feature_drv(
        client, vms.settings, name, f": takeover-{name}; ${{bb}}/bin/sleep {BUILD_SECONDS}; echo {name} > $out"
    )
    pids: set[int] = set()
    returned_at = 0.0

    async def sample() -> None:
        while True:
            pids.update(await build_pids(builder, name))
            await anyio.sleep(0.5)

    async def build() -> None:
        nonlocal returned_at
        await as_tester(client, f"nix-store --realise {drv}", timeout=900)
        returned_at = time.monotonic()

    async with anyio.create_task_group() as sampling:
        sampling.start_soon(sample)
        async with anyio.create_task_group() as building:
            building.start_soon(build)

            async def running() -> bool:
                return bool(await build_pids(builder, name))

            await until(running, 120)
            failed_at = time.monotonic()
            await failure(active)
            new, _old = await holder(vms, timeout)
            ready_at = time.monotonic()
            await active.units.start(PYNIXD)
        sampling.cancel_scope.cancel()
    assert new is standby, f"{new.name} took over, not the standby {standby.name}"
    assert (await client.execute(f"nix-store --check-validity {shlex.quote(out)}")).returncode == 0, (
        f"the client lacks {out} after its build returned"
    )
    return Takeover(takeover=ready_at - failed_at, returned=returned_at - ready_at, runs=len(pids))


async def stop(vm: Machine) -> None:
    """A clean stop of *vm*'s pynixd, as a rollout ends a pod."""
    await stop_and_wait(vm)


async def kill(vm: Machine) -> None:
    """SIGKILL of *vm*'s pynixd, which stays down, as a lost node does."""
    await kill_and_keep_down(vm)
