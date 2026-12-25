"""A reload (a hand-over) of the holder: refused for the lease, a restart instead, and never two holders.

A successor says ready only once it holds the lease, and its predecessor gives the lease up only when it exits,
after the drain that the ready starts. So pynixd refuses a hand-over on a store with a lease, and ``pynixd
handover`` restarts the unit. The restart releases the lease; the restarted process or the standby on the other
node takes it. The phase says which did. Without the refusal the successor failed to bind the HTTP port, and the
reload failed with the old process still serving.
"""

from __future__ import annotations

import time

import anyio
from cloud_helpers import until
from daemon_helpers import PYNIXD
from ha_helpers import NODES, add_text, holder, reads, ready, takeover_bound
from vivarium_runner import Machines


async def test(vms: Machines) -> None:
    active, standby = await holder(vms, takeover_bound(vms))
    path = await add_text(active, "before-handover")
    before = await active.units.main_pid(PYNIXD)
    both: list[float] = []
    started = time.monotonic()

    async def sample() -> None:
        while True:
            if all([await ready(vms[name], vms) for name in NODES]):
                both.append(time.monotonic() - started)
            await anyio.sleep(0.2)

    async def replaced() -> bool:
        return await active.units.main_pid(PYNIXD) not in (0, before)

    async with anyio.create_task_group() as sampling:
        sampling.start_soon(sample)
        await active.units.reload(PYNIXD)
        await until(replaced, takeover_bound(vms))
        new, _other = await holder(vms, takeover_bound(vms))
        took = time.monotonic() - started
        sampling.cancel_scope.cancel()
    journal = (await active.execute(f"journalctl -u {PYNIXD} -o cat --no-pager")).stdout
    assert "the store database has a lease" in journal, "the old process did not refuse the hand-over for the lease"
    assert both == [], f"two instances answered ready at once, {both[0]:.1f} s into the reload"
    assert await reads(new, vms, path, "before-handover"), f"{new.name} does not read {path}, added before it"
    winner = "the restarted process" if new is active else f"the standby on {standby.name}"
    print(
        f"[test] a reload of {active.name} was refused for the lease and restarted; {winner} holds it {took:.1f} s later"
    )
