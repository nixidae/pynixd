"""A clean stop of the holder mid-build: the build runs again on a pod of the new holder."""

from __future__ import annotations

from ha_helpers import takeover_bound
from pods_ha import across
from takeover_ha import stop
from vivarium_runner import Machines


async def test(vms: Machines) -> None:
    seen = await across(vms, "release", stop, takeover_bound(vms))
    print(f"[test] {seen.say('release')}")
