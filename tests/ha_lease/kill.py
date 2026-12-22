"""SIGKILL of the holder: the other takes over within ttl + grace and reads each path the first added.

The killed instance stays down until the takeover, as a lost node does. Started again by systemd after
``RestartSec``, it would compete for the lease and might win it back, which proves no takeover.
"""

from __future__ import annotations

import time

from ha_helpers import add_text, holder, reads, takeover_bound
from vivarium_runner import Machines


async def test(vms: Machines) -> None:
    active, standby = await holder(vms, takeover_bound(vms))
    path = await add_text(active, "before-kill")
    await active.succeed("systemctl kill --signal=KILL pynixd.service && systemctl stop pynixd.service")
    started = time.monotonic()
    new, _old = await holder(vms, takeover_bound(vms))
    took = time.monotonic() - started
    await active.succeed("systemctl start --no-block pynixd.service")
    assert new is standby, f"{new.name} took over, not the standby {standby.name}"
    assert await reads(new, vms, path, "before-kill"), f"{new.name} does not read {path}, which {active.name} added"
    print(f"[test] {new.name} took over {took:.1f} s after the kill and reads {path}")
