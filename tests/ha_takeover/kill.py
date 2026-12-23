"""SIGKILL of the holder in the middle of a build: the standby takes over and the client's build succeeds."""

from __future__ import annotations

from ha_helpers import takeover_bound
from takeover_ha import kill, survives
from vivarium_runner import Machines


async def test(vms: Machines) -> None:
    seen = await survives(vms, "kill", kill, takeover_bound(vms))
    print(f"[test] {seen.say('kill')}")
