"""Start the pynixd that the phases after this one build with."""

from __future__ import annotations

from typing import TYPE_CHECKING

from reapi_guest import first

if TYPE_CHECKING:
    from vivarium_runner import Machines


async def test(vms: Machines) -> None:
    await first(vms).start(nix=vms.settings["nix"], runner=vms.settings["runner"])
