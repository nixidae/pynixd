"""The builder registers with both controllers at once: `reverse_initiator` and `more_reverse_initiators`."""

from __future__ import annotations

from lrs_helpers import wait_for
from vivarium_runner import Machines


async def test(vms: Machines) -> None:
    for vm in (vms.controller, vms.hub, vms.builder):
        await vm.wait_for_unit("pynixd.service")
    await wait_for(vms.controller, "reverse_store_added", 0)
    await wait_for(vms.hub, "reverse_store_added", 0)
    print("[test] the builder registered with controller and hub")
