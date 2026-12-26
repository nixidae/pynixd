"""What the busy-machine phases share: a burst of gated builds, load on every processor, and why a build waits."""

from __future__ import annotations

import contextlib
import json
from collections import Counter
from typing import TYPE_CHECKING, Any, Final

from cloud_helpers import feature_drv, until

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Mapping, Sequence

    from vivarium_runner import Machine

BUSY_CPU_PRESSURE: Final = 50.0
"""PSI ``cpu some avg10`` from which a guest with twice its processors in busy loops counts as busy. It has no idle
processor then, so its score is under 0: no points for idle time, less 25 for the pressure."""


async def drvs(vm: Machine, settings: Mapping[str, str], name: str, count: int, script: str) -> list[tuple[str, str]]:
    """*count* builds with no input but busybox, each with its ``.drv`` and its output."""
    return [await feature_drv(vm, settings, f"{name}-{number}", script) for number in range(count)]


async def gated_drvs(vm: Machine, settings: Mapping[str, str], count: int) -> list[tuple[str, str]]:
    """*count* builds that each hold a slot, and no processor, until :func:`open_gate`."""
    script = f"while [ ! -e {settings['gate']}/open ]; do ${{bb}}/bin/sleep 0.2; done; echo > $out"
    return await drvs(vm, settings, "gated", count, script)


async def open_gate(vm: Machine, settings: Mapping[str, str]) -> None:
    await vm.succeed(f"touch {settings['gate']}/open")


async def start_builds(vm: Machine, unit: str, paths: Sequence[str]) -> None:
    """Build *paths* as tester in the unit *unit*, all at once as far as the client goes."""
    await vm.succeed(
        f"systemd-run --quiet --unit={unit} --uid=tester --setenv=PATH=/run/current-system/sw/bin"
        f" nix-store --realise --max-jobs {len(paths)} {' '.join(paths)}"
    )


async def waits(vm: Machine) -> Counter[str]:
    """The unfinished builds: ``building``, or what each pending one waits for.

    Ahead of the busy loops: beside them the command took 15 s to start."""
    state: dict[str, Any] = json.loads((await vm.succeed("nice -n -19 pynixd state --section builds --json")).stdout)
    return Counter("building" if row["state"] == "building" else str(row["waits_for"]) for row in state["builds"])


async def cpu_pressure(vm: Machine) -> float:
    """PSI ``cpu some avg10``, in percent."""
    some = (await vm.succeed("cat /proc/pressure/cpu")).stdout.splitlines()[0]
    return float(dict(part.split("=") for part in some.split()[1:])["avg10"])


async def built(vm: Machine, outputs: Sequence[str]) -> bool:
    return (await vm.execute(f"nix-store --check-validity {' '.join(outputs)}")).returncode == 0


@contextlib.asynccontextmanager
async def every_core_busy(vm: Machine, settings: Mapping[str, str]) -> AsyncIterator[None]:
    """Two busy loops for each processor, once the guest's own pressure figure shows them."""
    loops = [f"busy-{number}" for number in range(2 * int(settings["cores"]))]
    for loop in loops:
        await vm.succeed(f"systemd-run --quiet --unit={loop} {settings['busybox']}/bin/sh -c 'while :; do :; done'")

    async def busy() -> bool:
        return await cpu_pressure(vm) >= BUSY_CPU_PRESSURE

    try:
        await until(busy, 90)
        yield
    finally:
        await vm.succeed(f"systemctl stop {' '.join(loops)}")
