"""The builder's address goes silent mid-build for 75 s, then a new pynixd answers on it.

This is a pod that Kubernetes deletes: no FIN and no RST reach the client, so only its SSH keepalives (15 s x 4)
find the connection dead, and a new connection waits for the link. The client's build succeeds.
"""

from __future__ import annotations

import anyio
from daemon_helpers import start_and_wait, stop_and_wait
from takeover_helpers import kill_pynixd, survives
from vivarium_runner import Machines

SILENT_SECONDS = 75


async def vanish(vms: Machines) -> None:
    builder, fleet = vms.builder, vms.segment("fleet")
    await fleet.cut("builder")
    try:
        await kill_pynixd(builder)
        await stop_and_wait(builder)
        await anyio.sleep(SILENT_SECONDS)
        await start_and_wait(builder)
        await builder.wait_for_unit("pynixd.service")
    finally:
        await fleet.restore("builder")


async def test(vms: Machines) -> None:
    await survives(vms, "vanish", vanish)
    print(f"[test] the client found the silent builder gone and built on its successor after {SILENT_SECONDS} s")
