"""The builder is gone for 45 s mid-build, as long as a lease takes to change hands: the client's build succeeds.

While it is gone a connection to it is refused at once, so the client's store goes into cooldown, and the build
must wait for it rather than fail.
"""

from __future__ import annotations

import anyio
from daemon_helpers import start_and_wait, stop_and_wait
from takeover_helpers import kill_pynixd, survives
from vivarium_runner import Machines

GONE_SECONDS = 45


async def outage(vms: Machines) -> None:
    builder = vms.builder
    await kill_pynixd(builder)
    # Stopping the unit cancels the restart systemd has queued.
    await stop_and_wait(builder)
    await anyio.sleep(GONE_SECONDS)
    await start_and_wait(builder)


async def test(vms: Machines) -> None:
    await survives(vms, "outage", outage)
    print(f"[test] the client waited {GONE_SECONDS} s for the builder and built there")
