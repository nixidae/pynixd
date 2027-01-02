"""Run the cases of `best_effort.py` in the guest, each with its limit off and on, and keep the reports.

A case with the limit off must hurt the other work, or the case with it on proves nothing.
"""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, Any, Final

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

    from vivarium_runner import Machine, Machines

    Report = dict[str, Any]  # a dataclass of `best_effort.py`, as JSON
    Case = Callable[..., Awaitable[Report]]

HURTS_MIB: Final = 50
"""Swapped out without a limit, or the case proves nothing."""
READS_AGAIN_MIB: Final = 200
"""Of a file of 300 MiB, which the service reads all the time."""
READS_MUCH_AGAIN_MIB: Final = 5000
"""Of 1000 MiB, all in use, in 25 s. Without a pause it is 7 GB in a minute (nixidae/nixidae#2408)."""
FLOOR_MIB: Final = 1024
CACHE_RUNS: Final = 3
CACHE_RUNS_MOST: Final = 8
WHERE: Final = ("/mnt/etcd", "/mnt/store")
DATA: Final = """
mkdir -p /mnt/data
mountpoint -q /mnt/data || {
  mkfs.ext4 -q -F /dev/disk/by-id/virtio-data; mount /dev/disk/by-id/virtio-data /mnt/data
  mkswap /dev/disk/by-id/virtio-swap; head -c 2000M /dev/urandom > /mnt/data/working-set; sync
}
"""
# A disk in memory, of 200 MB/s and no I/O scheduler: its speed is not that of the test's host.
NULL_BLK: Final = """
modprobe null_blk nr_devices=0
disk=/sys/kernel/config/nullb/fast
mkdir $disk
echo 900 > $disk/size; echo 1 > $disk/memory_backed; echo 200 > $disk/mbps
echo 2 > $disk/irqmode; echo 100000 > $disk/completion_nsec; echo 1 > $disk/power
echo none > /sys/block/fast/queue/scheduler
"""
MOUNTS: Final = """
udevadm settle
mkfs.xfs -q -f $1; mkfs.xfs -q -f $2; mkdir -p /mnt/etcd /mnt/store; mount $1 /mnt/etcd; mount $2 /mnt/store
"""
PARTITIONS: Final = """
printf 'size=440M\\nsize=440M\\n' | sfdisk -q --label gpt /dev/fast
set -- /dev/fast1 /dev/fast2
"""
LUKS: Final = """
umount /mnt/etcd /mnt/store; wipefs -qaf /dev/fast1 /dev/fast2; sfdisk -q --delete /dev/fast
udevadm settle
printf test | cryptsetup luksFormat -q --pbkdf pbkdf2 --pbkdf-force-iterations 1000 --key-file - /dev/fast
printf test | cryptsetup open --key-file - /dev/fast hidden
vgcreate -q vg0 /dev/mapper/hidden; lvcreate -q -y -L 380M -n etcd vg0; lvcreate -q -y -L 380M -n store vg0
lvcreate -q -y -L 60M -n objects vg0
set -- /dev/vg0/etcd /dev/vg0/store
"""
SLOW: Final = "/dev/mapper/slow"
# A neighbour with 5 ms for each I/O, whatever else the disk does.
DELAY: Final = """
modprobe dm-delay
echo "0 $(blockdev --getsz /dev/vg0/objects) delay /dev/vg0/objects 0 5" | dmsetup create slow
"""


async def test(vms: Machines) -> None:
    [vm] = vms.values()
    phase = vms.phase or ""

    # The environment's pynixd is an editable install at /work.
    if not await vm.files.exists("/work"):
        await vm.files.copy(vms.settings["src"], "/work")

    async def case(*options: str, name: str = "disk" if phase == "luks" else phase) -> Report:
        done = await vm.succeed(
            f"cd /work && python -m tests.benchmark.best_effort {name} {' '.join(options)}",
            timeout=300,
        )
        report: Report = json.loads(done.stdout)
        with (vms.artifacts / vm.name / f"{phase}.jsonl").open("a") as out:
            out.write(done.stdout)
        print(done.stdout.strip())
        return report

    await {"cpu": _cpu, "memory": _memory, "disk": _disk, "luks": _luks}[phase](vm, case)


def _require(condition: bool, what: str, *reports: Report) -> None:
    if not condition:
        raise AssertionError(f"{what}: {reports}")


async def _cpu(_vm: Machine, case: Case) -> None:
    alone = await case("on", "nobody")
    _require(alone["build_cores"] > 0.8, "builds alone do not use the cores", alone)
    for beside in ("pod", "service"):
        off, on = await case("off", beside), await case("on", beside)
        _require(off["build_cores"] > 0.2 * off["other_cores"], f"the {beside} loses nothing without the limit", off)
        _require(on["build_cores"] < 0.1 * on["other_cores"], f"builds took cores that the {beside} wanted", off, on)
        _require(on["pynixd_late_ms_p99"] < 100, "pynixd itself came to a stop", on)
        # Below a unit with `CPUWeight=idle` the kernel does it, without the limit and with it.
        behind = [await case(limit, beside, "behind") for limit in ("off", "on")]
        for one in behind:
            _require(one["build_cores"] < 0.1 * one["other_cores"], f"builds took cores that the {beside} wanted", one)
            _require(one["build_cores"] > 0, "a build came to a stop", one)
    idle = await case("off", "nobody", "behind")
    _require(idle["build_cores"] > 0.8, "builds alone do not use the cores", idle)


async def _memory(vm: Machine, case: Case) -> None:
    await vm.succeed(DATA, timeout=300)
    for eats in ("memory", "tmpfs"):
        off, on = await case("off", eats, "/mnt/data"), await case("on", eats, "/mnt/data")
        _require(off["swapped_out_mib"] > HURTS_MIB, "nothing is swapped out without the reclaim", off)
        _require(on["swapped_out_mib"] == 0, f"a build that takes {eats} had other work swapped out", off, on)
    # A write of 1 MiB wants one block of that size, and free memory is in pieces. What the kernel does for it varies: of
    # six runs without the hold, four swapped out 546 to 743 MiB, one 7 and one nothing. With it there are at least as many.
    without: list[Report] = []
    while len(without) < CACHE_RUNS_MOST and not any(one["swapped_out_mib"] > HURTS_MIB for one in without):
        without.append(await case("off", "cache", "/mnt/data"))
    _require(without[-1]["swapped_out_mib"] > HURTS_MIB, "nothing is swapped out without the hold", *without)
    held = [await case("on", "cache", "/mnt/data") for _ in range(max(CACHE_RUNS, len(without)))]
    _require(
        all(one["swapped_out_mib"] == 0 for one in held), "a build that writes files had other work swapped out", *held
    )
    _require(all(one["settings"][0] == "1" for one in held), "the settings were not held", *held)
    # The kubelet can protect the memory of all pods together, and pynixd's own page cache with it. What pynixd then asks of
    # the machine comes from the node's services alone (nixidae/nixidae#2276).
    taken, kept = [await case(frees, "/mnt/data", name="reserved") for frees in ("machine", "pods")]
    _require(taken["read_again_mib"] > READS_AGAIN_MIB, "a request to the machine takes nothing from a service", taken)
    _require(kept["read_again_mib"] < READS_AGAIN_MIB / 4, "a service lost its page cache to pynixd", taken, kept)
    # Without a build pods keep their page cache, whether it could be enough for the floor or not (nixidae/nixidae#2408).
    for uses in ("little", "much"):
        pods = await case(uses, "/mnt/data", name="outside")
        _require(pods["short_mib"] > 0 and pods["free_mib"] < FLOOR_MIB, "the floor was free", pods)
        _require(pods["read_again_mib"] < pods["cache_mib"] / 10, "pods lost page cache with no build", pods)
    # Beside one they give what they do not use, also when it is not enough.
    pods = await case("unused", "build", "/mnt/data", name="outside")
    _require(pods["short_mib"] > pods["cache_mib"], "the pods could free the floor", pods)
    _require(pods["swapped_out_mib"] == 0, "idle work was swapped out in place of page cache", pods)
    # Of page cache that the pods use, a build gets what it grows by, and not the same again and again.
    pods = await case("much", "build", "/mnt/data", name="outside")
    _require(pods["read_again_mib"] < READS_MUCH_AGAIN_MIB, "pods read their files again and again", pods)
    # The hold must not have the kernel kill what could swap, as `vm.swappiness` at 0 does.
    for options, name in ((("400",), "crowded"), (("2000",), "crowded"), ((), "limited")):
        on = await case("on", *options, name=name)
        _require(on["build_killed"] == (name == "crowded"), "the build did not make room, or was killed for none", on)
        _require(on["others_killed"] == 0, "other work was killed in place of being swapped", on)
        _require(on["swapped_out_mib"] > HURTS_MIB, "the service did not need more than its memory", on)
        _require(on["settings"][0] == "1", "the settings were not held", on)
    await vm.files.write_kernel("/proc/sys/vm/swappiness", "0")
    never = await case("off", name="limited")
    await vm.files.write_kernel("/proc/sys/vm/swappiness", "60")
    _require(never["others_killed"] == 1, "the service lives without swap: its case shows nothing", never)


async def _disk(vm: Machine, case: Case) -> None:
    await vm.succeed("set -e\n" + NULL_BLK + PARTITIONS + MOUNTS, timeout=120)
    await _beside_etcd(vm, case)


async def _luks(vm: Machine, case: Case) -> None:
    await vm.succeed("set -e\n" + LUKS + MOUNTS, timeout=120)
    await _beside_etcd(vm, case)
    await vm.succeed("set -e\n" + DELAY)
    small = await case("on", "small", "other", f"storage={SLOW}", *WHERE)
    # Held at the least, a build gets 20 files each second here, and the disk bears some thousand.
    _require(small["build_small_s"] > 500, "a neighbour that is slow by itself holds builds", small)
    _require(small["least_share"] < 0.5, "builds stay at the least beside a slow neighbour", small)


async def _beside_etcd(vm: Machine, case: Case) -> None:
    scheduler = await vm.files.read_text("/sys/block/fast/queue/scheduler")
    if "[none]" not in scheduler:
        raise AssertionError(f"the disk has an I/O scheduler: {scheduler}")
    quiet = await case("off", "other", *WHERE)
    off, on = await case("off", "build", "other", *WHERE), await case("on", "build", "other", *WHERE)
    alone_off, alone_on = await case("off", "build", *WHERE), await case("on", "build", *WHERE)
    _require(off["sync_ms_p50"] > 4 * quiet["sync_ms_p50"], "the build does not hurt without the limit", quiet, off)
    _require(on["sync_ms_p50"] < off["sync_ms_p50"] / 3, "the log waits for the build", quiet, off, on)
    # One large write that is on its way holds up a few.
    _require(on["sync_ms_p99"] < off["sync_ms_p50"], "the log often waits for the build", quiet, off, on)
    _require(alone_off["build_mib_s"] > 100, "the build does not use the disk", alone_off)
    _require(
        alone_on["build_mib_s"] > 0.8 * alone_off["build_mib_s"], "a build alone is held back", alone_off, alone_on
    )
