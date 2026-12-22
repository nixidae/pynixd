"""Both receivers dial in and register with the sender."""

from __future__ import annotations

from vivarium_runner import Machines


async def test(vms: Machines) -> None:
    for vm in (vms.sender, vms.receiver, vms.plain):
        await vm.wait_for_unit("pynixd.service")
    for store_id in ("receiver", "plain"):
        await vms.sender.wait_until_succeeds(
            f"journalctl -u pynixd -o cat | grep -F reverse_store_added | grep -qF '\"{store_id}\"'", timeout=120
        )
    print("[test] receiver and plain registered with the sender")
