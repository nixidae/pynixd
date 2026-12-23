"""SIGKILL of the holder mid-build: the new holder deletes the old build pod and builds on a pod of its own."""

from __future__ import annotations

from ha_helpers import takeover_bound
from pods_ha import across
from takeover_ha import kill
from vivarium_runner import Machines


async def test(vms: Machines) -> None:
    seen = await across(vms, "kill", kill, takeover_bound(vms))
    print(f"[test] {seen.say('kill')}")
