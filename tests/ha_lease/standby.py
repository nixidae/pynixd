"""One instance holds the lease and is ready; the other waits, healthy and not ready, and serves no store."""

from __future__ import annotations

from ha_helpers import holder, probe, takeover_bound
from vivarium_runner import Machines


async def test(vms: Machines) -> None:
    for name in ("a", "b"):
        await vms[name].succeed("systemctl start --no-block pynixd.service")
    active, standby = await holder(vms, takeover_bound(vms) + 60)
    assert await probe(standby, vms, "/healthz") == 200, "a standby answers its liveness probe"
    assert await probe(standby, vms, "/readyz") == 503
    # The standby's store is not open: it migrated nothing and answers no client.
    assert (await standby.execute("systemctl is-active pynixd.service")).stdout.strip() == "activating"
    print(f"[test] {active.name} holds the lease; {standby.name} waits as a standby")
