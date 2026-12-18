"""With the native builder registered, a build of the emulated system goes there, not to the local store."""

from __future__ import annotations

from lrs_helpers import build_emulated, valid
from vivarium_runner import Machines


async def test(vms: Machines) -> None:
    controller, builder, settings = vms.controller, vms.builder, vms.settings
    local = [
        name
        for name in (f"delegated-{i}" for i in range(6))
        if not await valid(builder, await build_emulated(controller, settings, name))
    ]
    assert not local, f"built on the controller's own store: {local}"
    print("[test] six builds of the emulated system ran on the native builder")
