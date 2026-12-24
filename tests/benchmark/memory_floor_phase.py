"""Run `memory_floor.py` in the guest for each variant and scenario, and keep the reports.

`vms.phase` says whether the machine has swap. The control must hurt the machine, or the other numbers say nothing;
`floor-max` must not. The rest is reported: the numbers decide, not this script.
"""

from __future__ import annotations

import json
import os
from typing import TYPE_CHECKING, Any, Final

if TYPE_CHECKING:
    from vivarium_runner import Machine, Machines

VARIANTS: Final = (
    "none",
    "build-max",
    "builds-max",
    "floor-max",
    "floor-high",
    "watch-kill",
    "psi-kill",
)
SCENARIOS: Final = ("eater", "neighbour")
FLOOR_MIB: Final = 1024
STALL: Final = 1.0
"""Seconds without a beat that count as a stall of the node's work."""
SHOWN: Final = (
    "variant",
    "scenario",
    "build_gone_at",
    "build_peak_mib",
    "min_available_mib",
    "under_floor_seconds",
    "server_gap_max",
    "exec_max",
    "guard_gap_max",
    "psi_full_seconds",
    "swapped_out_mib",
    "oom_kills",
    "node_oom_kills",
)


async def test(vms: Machines) -> None:
    [vm] = vms.values()
    swap = vms.phase == "swap"
    await vm.succeed(
        "mkdir -p /mnt/data; mountpoint -q /mnt/data"
        " || { mkfs.ext4 -q -F /dev/disk/by-id/virtio-data && mount /dev/disk/by-id/virtio-data /mnt/data; }"
    )
    if swap:
        await vm.succeed(
            "grep -q ' partition' /proc/swaps"
            " || { mkswap /dev/disk/by-id/virtio-swap && swapon /dev/disk/by-id/virtio-swap; }"
        )
    reports = [
        await _run(vm, vms.settings["script"], variant, scenario, swap=swap)
        for scenario in SCENARIOS
        for variant in VARIANTS
    ]
    for scenario in SCENARIOS:
        by_variant = {r["variant"]: r for r in reports if r["scenario"] == scenario}
        control, floor = by_variant["none"], by_variant["floor-max"]
        if control["min_available_mib"] >= FLOOR_MIB:
            raise AssertionError(f"{scenario}: the control left the machine its floor: {control}")
        if floor["server_gap_max"] >= STALL or floor["node_oom_kills"]:
            raise AssertionError(f"{scenario}: floor-max let the node's work stall: {floor}")


async def _run(vm: Machine, script: str, variant: str, scenario: str, *, swap: bool) -> dict[str, Any]:  # Any: a report
    name = f"{'swap' if swap else 'noswap'}-{scenario}-{variant}"
    out = f"/artifacts/{name}.json"
    done = await vm.execute(
        f"systemd-run --quiet --wait --collect --pipe --unit=memory-floor-{name} --property=Delegate=yes"
        " --property=OOMPolicy=continue --property=OOMScoreAdjust=-900"
        f" {await _python(vm)} {script} --variant {variant} --scenario {scenario} --floor {FLOOR_MIB}"
        f" --data /mnt/data/working-set --out {out}",
        timeout=600,
        label=name,
    )
    if done.returncode != 0:
        raise AssertionError(f"{name} exited {done.returncode}: {done.stderr}{done.stdout}")
    report: dict[str, Any] = json.loads((await vm.succeed(f"cat {out}")).stdout)
    shown = {key: report[key] for key in SHOWN}
    print(json.dumps({"swap": swap, "host_load": round(os.getloadavg()[0]), **shown}))
    return report


async def _python(vm: Machine) -> str:
    return (await vm.succeed("command -v python3")).stdout.strip()
