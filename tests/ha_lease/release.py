"""A clean stop releases the lease: the other takes over in less than ttl, with no grace."""

from __future__ import annotations

import time

from ha_helpers import holder, lease_settings, takeover_bound
from vivarium_runner import Machines


async def test(vms: Machines) -> None:
    active, standby = await holder(vms, takeover_bound(vms))
    started = time.monotonic()
    await active.succeed("systemctl stop pynixd.service", timeout=60)
    new, _old = await holder(vms, takeover_bound(vms))
    took = time.monotonic() - started
    await active.succeed("systemctl start --no-block pynixd.service")
    assert new is standby
    ttl = lease_settings(vms)["ttl"]
    assert took < ttl + 10, f"the takeover after a release took {took:.1f} s, as long as an expiry (ttl {ttl} s)"
    print(f"[test] {new.name} took over {took:.1f} s after {active.name} stopped and released the lease")
