"""A build that needs the feature runs on the builder, never on the client's own store."""

from __future__ import annotations

from cloud_helpers import feature_drv
from daemon_helpers import as_tester
from takeover_helpers import valid
from vivarium_runner import Machines


async def test(vms: Machines) -> None:
    for vm in (vms.client, vms.builder):
        await vm.wait_for_unit("pynixd.service")
    drv, out = await feature_drv(vms.client, vms.settings, "ready", "echo ready > $out")
    await as_tester(vms.client, f"nix-store --realise {drv}", timeout=300)
    assert await valid(vms.builder, out), "the builder did not build it"
    print("[test] the builder took a build of the feature")
