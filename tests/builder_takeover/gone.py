"""The builder dies mid-build and never returns: the client's build fails with the store's error, in bounded time.

The client waits `unreachable_wait` (60 s here) for the store. Its reconnects keep failing, so the store stays in
cooldown and the build gets no attempt there: the wait ends in a placement pass, not in a failed attempt. A build
that waited much longer is the hang of nixidae/nixidae#1901; without that pass it waited 540 s, until the test's
own timeout.
"""

from __future__ import annotations

import time

import anyio
from cloud_helpers import feature_drv, until
from daemon_helpers import attempt
from takeover_helpers import BUILD_SECONDS, kill_pynixd, running
from vivarium_runner import Machines

UNREACHABLE_WAIT = 60
"""The client's `unreachable_wait` for the builder, in `tests/derivations/builder-takeover/default.nix`."""
BOUND = UNREACHABLE_WAIT + 60
"""The wait, the keepalive that finds the dead connection, and a margin."""


async def test(vms: Machines) -> None:
    client, builder = vms.client, vms.builder
    await builder.succeed("systemctl start pynixd.service")
    await builder.wait_for_unit("pynixd.service")
    name = "gone"
    drv, _ = await feature_drv(
        client, vms.settings, name, f": takeover-{name}; ${{bb}}/bin/sleep {BUILD_SECONDS}; echo {name} > $out"
    )
    result: dict[str, tuple[int, str]] = {}

    async def build() -> None:
        result["build"] = await attempt(client, f"nix-store --realise {drv}", timeout=BOUND + 120)

    try:
        async with anyio.create_task_group() as tg:
            tg.start_soon(build)
            await until(lambda: running(builder, name), 120)
            await kill_pynixd(builder)
            await builder.succeed("systemctl stop pynixd.service")
            gone_at = time.monotonic()
        waited = time.monotonic() - gone_at
        status, stderr = result["build"]
        assert status != 0, "the build succeeded with its only builder gone"
        assert "unreachable" in stderr, f"the error does not say the builder is unreachable:\n{stderr}"
        assert waited < BOUND, f"the client waited {waited:.0f} s for a builder that never returned"
        print(f"[test] the client failed the build {waited:.0f} s after its only builder died for good")
    finally:
        await builder.succeed("systemctl start pynixd.service")
