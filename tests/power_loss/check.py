"""A power loss keeps the rows of new paths and loses their files: the next start finds exactly these paths.

SQLite's log reaches the disk whenever some commit or checkpoint syncs it. The files of a path that is a few seconds old
are then still in memory. That is what left zero-length files under valid paths on sg1 (nixidae/nixidae#1699).
"""

from __future__ import annotations

import signal
from typing import Final

from daemon_helpers import start_and_wait
from vivarium_runner import Machines

UNIT: Final = "pynixd-lost.service"
STEP: Final = 90
"""Seconds for a step to come: one runs each 60."""


async def test(vms: Machines) -> None:
    [vm] = vms.values()
    mount = vms.settings["mount"]
    root = f"{mount}/root"
    database = f"{root}/nix/var/nix/db/db.sqlite"
    url = f"unix:///run/pynixd-lost/pynixd.sock?root={root}"
    disk = "/dev/disk/by-id/virtio-data"

    async def sql(statement: str) -> list[str]:
        return (await vm.succeed(f"sqlite3 {database} '{statement}'")).stdout.split()

    async def add(name: str) -> str:
        await vm.files.write_text(f"/tmp/{name}", f"{name}\n" * 100, mode=0o644)
        return (await vm.succeed(f"nix-store --store '{url}' --add /tmp/{name}")).stdout.strip()

    async def size(path: str) -> int:
        return int((await vm.files.stat(f"{root}{path}"))["size"])

    unsynced = "SELECT v.path FROM PynixdUnsynced u JOIN ValidPaths v ON v.id = u.id ORDER BY v.path"

    await vm.succeed(f"mkfs.ext4 -q -F {disk} && mkdir -p {mount} && mount {disk} {mount}")
    await start_and_wait(vm, UNIT)
    covered = await add("covered")
    # With the outputs of the builds that pynixd runs at its start.
    early = await sql(unsynced)
    assert covered in early, early

    async def stepped() -> bool | None:
        return await sql(unsynced) == [] or None

    await vm.until("a step covers the first path", stepped, timeout=STEP)

    lost = sorted([await add(f"lost-{number}") for number in range(5)])
    assert await sql(unsynced) == lost
    await vm.succeed(f"sync {database}-wal")
    await vm.succeed(f"xfs_io -x -c shutdown {mount}")
    await vm.units.kill(UNIT, signal.SIGKILL)
    await vm.units.wait_ended(UNIT)
    await vm.succeed(f"umount {mount} && mount {disk} {mount}")

    # The power loss did what the test is about, or a green result says nothing.
    valid = await sql("SELECT path FROM ValidPaths ORDER BY path")
    assert valid == sorted([*early, *lost]), f"the power loss took registrations too: {valid}"
    assert await sql(unsynced) == lost
    sizes = {path: await size(path) for path in lost}
    print(f"[test] the files after the power loss: {sizes}")
    assert not any(sizes.values()), "the files of the new paths reached the disk"
    assert await size(covered) > 0

    await vm.succeed(f"systemctl reset-failed {UNIT}")
    await start_and_wait(vm, UNIT)
    left = await sql("SELECT path FROM ValidPaths ORDER BY path")
    assert covered in left
    assert not set(left) & set(lost)
    # The start runs its own builds again, so only the checked ones have no row.
    assert not set(await sql(unsynced)) & {covered, *lost}
    await vm.succeed(f"nix-store --store '{url}' --verify --check-contents")
    checks = [line for line in await vm.units.messages(UNIT) if "unclean_stop_checked" in line]
    print(f"[test] {checks}")
    assert len(checks) == 1
    # A client can add them again.
    assert await add("lost-0") in lost
