"""Both receivers dial in and register with the sender."""

from __future__ import annotations

from vivarium_runner import Machines


async def test(vms: Machines) -> None:
    for vm in (vms.sender, vms.receiver, vms.plain):
        await vm.units.wait("pynixd.service")
    for store_id in ("receiver", "plain"):
        await vms.sender.units.wait_message(
            "pynixd", f'reverse_store_added.*"{store_id}"|"{store_id}".*reverse_store_added', timeout=120
        )
    print("[test] receiver and plain registered with the sender")
