"""One instance holds the lease and is ready; the other waits, healthy and not ready, and serves no store."""

from __future__ import annotations

import time

from daemon_helpers import PYNIXD, stop_and_wait
from ha_helpers import holder, probe, takeover_bound
from vivarium_runner import Machines

STOP_BOUND = 10.0
"""A stopped standby leaves its wait at once; systemd's 90 s stop timeout would show a wait that ignores the stop."""


async def test(vms: Machines) -> None:
    for name in ("a", "b"):
        await vms[name].units.start(PYNIXD)
    active, standby = await holder(vms, takeover_bound(vms) + 60)
    assert await probe(standby, vms, "/healthz") == 200, "a standby answers its liveness probe"
    assert await probe(standby, vms, "/readyz") == 503
    # The standby's store is not open: it migrated nothing and answers no client.
    assert await standby.units.state(PYNIXD) == "activating"
    print(f"[test] {active.name} holds the lease; {standby.name} waits as a standby")

    started = time.monotonic()
    await stop_and_wait(standby, timeout=STOP_BOUND + 30)
    stopped = time.monotonic() - started
    show = await standby.units.info(PYNIXD)
    assert (show["ExecMainStatus"], show["Result"]) == ("0", "success"), show
    assert stopped < STOP_BOUND, f"the standby took {stopped:.1f} s to stop"
    assert await standby.units.messages(PYNIXD, "standby_stopped"), f"{standby.name} did not log its stop"
    print(f"[test] {standby.name} stopped as a standby in {stopped:.1f} s, exit 0")

    await standby.units.start(PYNIXD)
    assert await holder(vms, takeover_bound(vms) + 60) == (active, standby), "the holder keeps the lease"
