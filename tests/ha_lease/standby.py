"""One instance holds the lease and is ready; the other waits, healthy and not ready, and serves no store."""

from __future__ import annotations

import time

from ha_helpers import holder, probe, takeover_bound
from vivarium_runner import Machines

STOP_BOUND = 10.0
"""A stopped standby leaves its wait at once; systemd's 90 s stop timeout would show a wait that ignores the stop."""


async def test(vms: Machines) -> None:
    for name in ("a", "b"):
        await vms[name].succeed("systemctl start --no-block pynixd.service")
    active, standby = await holder(vms, takeover_bound(vms) + 60)
    assert await probe(standby, vms, "/healthz") == 200, "a standby answers its liveness probe"
    assert await probe(standby, vms, "/readyz") == 503
    # The standby's store is not open: it migrated nothing and answers no client.
    assert (await standby.execute("systemctl is-active pynixd.service")).stdout.strip() == "activating"
    print(f"[test] {active.name} holds the lease; {standby.name} waits as a standby")

    started = time.monotonic()
    await standby.succeed("systemctl stop pynixd.service", timeout=STOP_BOUND + 30)
    stopped = time.monotonic() - started
    show = (await standby.succeed("systemctl show pynixd.service -p ExecMainStatus -p Result")).stdout
    assert "ExecMainStatus=0" in show and "Result=success" in show, show
    assert stopped < STOP_BOUND, f"the standby took {stopped:.1f} s to stop"
    await standby.succeed("journalctl -u pynixd.service --no-pager -o cat | grep -q standby_stopped")
    print(f"[test] {standby.name} stopped as a standby in {stopped:.1f} s, exit 0")

    await standby.succeed("systemctl start --no-block pynixd.service")
    assert await holder(vms, takeover_bound(vms) + 60) == (active, standby), "the holder keeps the lease"
