"""A build goes client -> holder -> build pod, the holder keeps its output in the bucket, and deletes the pod."""

from __future__ import annotations

from cloud_helpers import feature_drv
from daemon_helpers import as_tester
from ha_helpers import reads, takeover_bound
from k8s_api import cluster
from pods_ha import none_left, up
from vivarium_runner import Machines


async def test(vms: Machines) -> None:
    active, standby = await up(vms, takeover_bound(vms))
    drv, out = await feature_drv(vms.cp, vms.settings, "ready", "echo ready > $out")
    await as_tester(vms.cp, f"nix-store --realise {drv}", timeout=600)
    journal = (await active.succeed("journalctl --unit pynixd.service --output cat")).stdout
    assert any("build_pod_started" in line and drv in line for line in journal.splitlines()), (
        f"the holder {active.name} started no build pod for {drv}"
    )
    standby_journal = (await standby.succeed("journalctl --unit pynixd.service --output cat")).stdout
    assert "build_pod_started" not in standby_journal, f"the standby {standby.name} started a build pod"
    assert await reads(active, vms, out, "ready"), f"the holder {active.name} does not serve {out} from the bucket"
    await none_left(await cluster(vms))
    print(f"[test] a build pod of the holder {active.name} built {out}, and the holder deleted the pod")
