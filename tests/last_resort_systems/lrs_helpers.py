"""What the last-resort-systems phases share: where a build ran, and the builder's registrations."""

from __future__ import annotations

import shlex
from typing import TYPE_CHECKING

from cloud_helpers import feature_drv, until
from daemon_helpers import as_tester

if TYPE_CHECKING:
    from collections.abc import Mapping

    from vivarium_runner import Machine


async def registrations(vm: Machine, event: str) -> int:
    """How many times pynixd on *vm* logged *event* for the store `builder`."""
    done = await vm.execute(f"journalctl -u pynixd -o cat | grep -F {shlex.quote(event)} | grep -cF '\"builder\"'")
    return int(done.stdout.strip() or 0)


async def wait_for(vm: Machine, event: str, more_than: int, timeout: float = 120) -> None:
    async def logged() -> bool:
        return await registrations(vm, event) > more_than

    await until(logged, timeout)


async def valid(vm: Machine, path: str) -> bool:
    return (await vm.execute(f"nix-store --check-validity {path}")).returncode == 0


async def build_emulated(controller: Machine, settings: Mapping[str, str], name: str) -> str:
    """Build a derivation of the emulated system on *controller* as tester; its output path."""
    drv, out = await feature_drv(controller, settings, name, f"echo {name} > $out", "")
    await as_tester(controller, f"nix-store --realise {drv}", timeout=300)
    return out


async def build_native(controller: Machine, settings: Mapping[str, str], name: str) -> str:
    """Build a derivation of the controller's own system as tester; its output path."""
    drv, out = await feature_drv(
        controller, {**settings, "system": settings["native"]}, name, f"echo {name} > $out", ""
    )
    await as_tester(controller, f"nix-store --realise {drv}", timeout=300)
    return out
