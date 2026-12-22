"""The holder loses PostgreSQL: it stops serving by its local deadline, and the other takes over.

The control (``control``) turns the local deadline off: the cut holder then stays ready past the takeover, and two
instances answer as active at once.
"""

from __future__ import annotations

import time

from cloud_helpers import until
from ha_helpers import exited_with, holder, lease_settings, ready, reset, set_knobs, takeover_bound
from vivarium_runner import Machines


async def test(vms: Machines) -> None:
    control = bool(vms.settings["control"])
    active, standby = await holder(vms, takeover_bound(vms))
    if control:
        await set_knobs(active, local_deadline=False)
        await active.succeed("systemctl restart --no-block pynixd.service")
        active, standby = await holder(vms, takeover_bound(vms))
        await set_knobs(active, local_deadline=False)
        await active.succeed("systemctl restart --no-block pynixd.service")
        active, standby = await holder(vms, takeover_bound(vms))
    fleet = vms.segment("fleet")
    # The holder still answers its own probes: the cut is between it and PostgreSQL, not the agent channel.
    await fleet.cut(active.name)
    started = time.monotonic()
    try:
        ttl = lease_settings(vms)["ttl"]
        if control:
            await until(lambda: ready(standby, vms), takeover_bound(vms))
            assert await ready(active, vms), "control: the cut holder should still claim to be ready"
            print("[test] control: with no local deadline the cut holder stays ready beside the new holder")
            return

        async def unready() -> bool:
            return not await ready(active, vms)

        await until(unready, ttl + 5)
        stopped = time.monotonic() - started
        await until(lambda: exited_with(active, 75), 30)
        await until(lambda: ready(standby, vms), takeover_bound(vms))
        assert stopped < ttl + 3, f"the cut holder stopped serving {stopped:.1f} s after the cut, past its ttl {ttl}"
        print(f"[test] the cut holder stopped serving {stopped:.1f} s after the cut and exited 75")
    finally:
        await fleet.restore(active.name)
        await reset(vms)
