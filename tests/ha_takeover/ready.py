"""A build of the feature goes client -> holder -> builder, and the holder keeps its output in the bucket."""

from __future__ import annotations

from cloud_helpers import feature_drv
from daemon_helpers import as_tester
from ha_helpers import reads, takeover_bound
from takeover_ha import up
from vivarium_runner import Machines


async def test(vms: Machines) -> None:
    active, _standby = await up(vms, takeover_bound(vms))
    drv, out = await feature_drv(vms.client, vms.settings, "ready", "echo ready > $out")
    await as_tester(vms.client, f"nix-store --realise {drv}", timeout=300)
    assert (await vms.builder.execute(f"nix-store --check-validity {out}")).returncode == 0, (
        "the builder did not build it"
    )
    assert await reads(active, vms, out, "ready"), f"the holder {active.name} does not serve {out} from the bucket"
    print(f"[test] the builder took a build of the feature through the holder {active.name}")
