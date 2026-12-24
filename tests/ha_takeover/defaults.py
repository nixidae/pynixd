"""SIGKILL of the holder in the middle of a build at pynixd's own lease periods: the client's build succeeds.

The other phases run with short periods. At the defaults a hard takeover takes ttl + grace, 25 s, which the
client's ``unreachable_wait`` must outlast.
"""

from __future__ import annotations

from daemon_helpers import stop_and_wait
from ha_helpers import NODES, default_periods, reset
from takeover_ha import kill, survives
from vivarium_runner import Machines

# ttl 15 + grace 10 at pynixd's defaults, plus a store open and a readiness poll.
TAKEOVER = 15 + 10 + 30


async def test(vms: Machines) -> None:
    for name in NODES:
        await stop_and_wait(vms[name])
        await default_periods(vms[name])
    try:
        seen = await survives(vms, "defaults", kill, TAKEOVER)
    finally:
        await reset(vms)
    assert seen.takeover < TAKEOVER
    print(f"[test] {seen.say('defaults')}")
