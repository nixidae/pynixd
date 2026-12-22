"""The builder's pynixd dies mid-build and systemd starts it again 5 s later: the client's build succeeds."""

from __future__ import annotations

from takeover_helpers import kill_pynixd, survives
from vivarium_runner import Machines


async def crash(vms: Machines) -> None:
    await kill_pynixd(vms.builder)


async def test(vms: Machines) -> None:
    await survives(vms, "crash", crash)
    print("[test] the client retried the build on the restarted builder")
