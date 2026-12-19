"""The native builder takes the emulated system; the hub, first for every other system, ranks under it for this one."""

from __future__ import annotations

from lrs_helpers import build_emulated, build_native, valid
from vivarium_runner import Machines


async def test(vms: Machines) -> None:
    controller, builder, hub, settings = vms.controller, vms.builder, vms.hub, vms.settings
    elsewhere = [
        name
        for name in (f"delegated-{i}" for i in range(6))
        if not await valid(builder, await build_emulated(controller, settings, name))
    ]
    assert not elsewhere, f"not built on the native builder: {elsewhere}"
    print("[test] six builds of the emulated system ran on the native builder")

    out = await build_native(controller, settings, "native-on-hub")
    assert await valid(hub, out), "the hub's system penalty moved a native build too"
    print("[test] a native build went to the hub: its penalty is for the emulated system only")
