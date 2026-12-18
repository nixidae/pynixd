"""With the native builder gone, the local store builds the emulated system; back, it takes them again."""

from __future__ import annotations

from lrs_helpers import build_emulated, registrations, valid, wait_for
from vivarium_runner import Machines


async def test(vms: Machines) -> None:
    controller, builder, settings = vms.controller, vms.builder, vms.settings
    gone = await registrations(controller, "reverse_builder_disconnected")
    await builder.succeed("systemctl stop pynixd.service")
    await wait_for(controller, "reverse_builder_disconnected", gone)

    out = await build_emulated(controller, settings, "fallback")
    await builder.succeed("systemctl start pynixd.service")
    assert not await valid(builder, out), "the stopped builder built it"
    print("[test] with no native builder the local store built the emulated system")

    added = await registrations(controller, "reverse_store_added")
    await wait_for(controller, "reverse_store_added", added)
    out = await build_emulated(controller, settings, "returned")
    assert await valid(builder, out), "the returned builder did not take the build"
    print("[test] the builder came back and took the next build")
