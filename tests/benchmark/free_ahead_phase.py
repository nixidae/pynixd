"""Run the cases of `free_ahead.py` in the guest, and keep the reports.

A good part of the floor must stay free beside each kind of work (nixidae/nixidae#2522).
"""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, Any, Final

if TYPE_CHECKING:
    from vivarium_runner import Machine, Machines

    Report = dict[str, Any]  # `free_ahead.Case`, as JSON

DATA: Final = """
mkdir -p /mnt/data
mountpoint -q /mnt/data || {
  mkfs.ext4 -q -F /dev/disk/by-id/virtio-data; mount /dev/disk/by-id/virtio-data /mnt/data
  for name in hot limited; do head -c 1500M /dev/urandom > /mnt/data/$name; done; sync
}
"""
CASES: Final = (
    (),
    ("hot",),
    ("stream",),
    ("hot", "stream"),
    ("services",),
    ("services", "stream"),
    ("limited",),
    ("build-cache",),
    ("own-cache",),
    ("limited", "stream"),
)
LEAST_MIB: Final = 1000
OPEN: Final = ["limited", "stream"]
"""The floor is still lost there (`docs/design/page-cache-ahead.md`, "Left open")."""
BEFORE: Final = 10
"""Seconds that a small build runs before the other one grows."""


async def test(vms: Machines) -> None:
    [vm] = vms.values()
    if not await vm.files.exists("/work"):
        await vm.files.copy(vms.settings["src"], "/work")
    await vm.succeed(DATA, timeout=300)
    reports = [await run(vm, *works) for works in CASES]
    lost = [
        one for one in reports if not one["grew_mib"] or (one["least_free_mib"] < LEAST_MIB and one["beside"] != OPEN)
    ]
    if lost:
        raise AssertionError(f"the floor was lost, or the build ended: {lost}")


async def run(vm: Machine, *works: str, before: int = BEFORE) -> Report:
    log = f"/artifacts/{'-'.join(works) or 'cold'}.jsonl"
    done = await vm.succeed(
        f"cd /work && python -m tests.benchmark.free_ahead /mnt/data {log} {before} {' '.join(works)}", timeout=400
    )
    print(done.stdout.strip())
    report: Report = json.loads(done.stdout)
    return report
