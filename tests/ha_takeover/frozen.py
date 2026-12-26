"""A frozen holder: the builder registers with the new holder soon after the takeover.

A frozen process keeps its connections open and answers nothing, so the builder learns of it only through its
keepalive. The builder here runs with ``ttl / 3`` x 3 (nixidae/nixidae#2216), so it dials again about one ``ttl``
after the freeze. At pynixd's own 15 s x 4 it dialled about 60 s after, measured in nixkube's central-ha.
"""

from __future__ import annotations

import signal
import time

from cloud_helpers import until
from daemon_helpers import PYNIXD
from ha_helpers import holder, lease_settings, reset, takeover_bound
from takeover_ha import registrations, up
from vivarium_runner import Machine, Machines


async def _lease_lost_exits(vm: Machine) -> int:
    return len(await vm.units.messages(PYNIXD, "status=75/"))


async def test(vms: Machines) -> None:
    ttl = lease_settings(vms)["ttl"]
    bound = takeover_bound(vms)
    active, standby = await up(vms, bound)
    before = await registrations(standby)
    exits = await _lease_lost_exits(active)
    pid = await active.units.main_pid(PYNIXD)
    await active.proc.signal(pid, signal.SIGSTOP)
    frozen_at = time.monotonic()
    try:
        new, _old = await holder(vms, bound)
        ready_at = time.monotonic()
        assert new is standby, f"{new.name} took over, not the standby {standby.name}"

        async def registered() -> bool:
            return await registrations(new) > before

        await until(registered, 120)
        registered_at = time.monotonic()
    finally:
        await active.proc.signal(pid, signal.SIGCONT)

    async def exited() -> bool:
        return await _lease_lost_exits(active) > exits

    await until(exited, 60)
    late = registered_at - ready_at
    print(
        f"[test] the new holder was ready {ready_at - frozen_at:.1f} s after the freeze, and the builder registered "
        f"with it {late:.1f} s after that"
    )
    await reset(vms)
    # The keepalive ends the link one ttl after the freeze, before the takeover ends; then a dial and a backoff.
    assert late < ttl + 5, f"the builder registered with the new holder {late:.1f} s after it was ready"
