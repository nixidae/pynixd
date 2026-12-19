"""The emulated system goes to the hub while the native builder is gone, and to the local store once both are."""

from __future__ import annotations

from lrs_helpers import build_emulated, registrations, valid, wait_for
from vivarium_runner import Machines


async def test(vms: Machines) -> None:
    controller, builder, hub, settings = vms.controller, vms.builder, vms.hub, vms.settings
    gone = await registrations(controller, "reverse_builder_disconnected")
    await builder.succeed("systemctl stop pynixd.service")
    await wait_for(controller, "reverse_builder_disconnected", gone)

    out = await build_emulated(controller, settings, "on-hub")
    assert await valid(hub, out), "with the builder gone the hub did not take the build"
    print("[test] with no native builder the penalised hub built the emulated system")

    # A stopped sshd keeps its open sessions, so cut the link. pynixd learns the hub is gone by trying it
    # ("No route to host"), and retries the build on the next store.
    fleet = vms.segment("fleet")
    await fleet.cut("hub")
    try:
        out = await build_emulated(controller, settings, "fallback")
    finally:
        await fleet.restore("hub")
    assert not await valid(hub, out), "the cut-off hub built it"
    assert not await valid(builder, out), "the stopped builder built it"
    print("[test] with neither store the local store built the emulated system")

    await builder.succeed("systemctl start pynixd.service")
    added = await registrations(controller, "reverse_store_added")
    await wait_for(controller, "reverse_store_added", added)
    out = await build_emulated(controller, settings, "returned")
    assert await valid(builder, out), "the returned builder did not take the build"
    print("[test] the builder came back and took the next build")
