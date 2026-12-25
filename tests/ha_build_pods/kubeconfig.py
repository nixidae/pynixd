"""The pair gets the cluster's admin kubeconfig. In a cluster, central's pod gets a service account instead."""

from __future__ import annotations

from ha_helpers import NODES
from vivarium_runner import Machines


async def test(vms: Machines) -> None:
    path = vms.settings["kubeconfig"]
    config = await vms.cp.files.read_bytes(path)
    for name in NODES:
        await vms[name].files.write_bytes(path, config, mode=0o600)
    print(f"[test] {' and '.join(NODES)} have {path}")
