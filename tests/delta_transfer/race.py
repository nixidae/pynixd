"""The receiver collects the only path that owns the hits while their delta is open, and the delta still lands.

The design's claim (`docs/design/delta-transfer.md`, "Collection"): the stage holds a hard link to each hit, so a
collection that deletes their owner leaves the files, and the delta needs no file again. The sender sends 2 MB/s
here, so the 32 MiB of misses keep the delta open for about 16 seconds.
"""

from __future__ import annotations

import json
import shlex

import anyio
from daemon_helpers import path_info
from delta_helpers import MIB, add_tree, build_on, counters, fallbacks, grown, leftovers, limit, nar_size, tree, valid
from vivarium_runner import Machines

MISSES = range(48, 80)


async def test(vms: Machines) -> None:
    sender, receiver, settings = vms.sender, vms.receiver, vms.settings
    owner = await add_tree(receiver, "owner", tree("r"))
    src = await add_tree(sender, "race", tree("r", dict.fromkeys(MISSES, "s")))
    size = await nar_size(sender, src)
    before = await counters(sender, settings)
    seconds = 0.0

    async def build() -> None:
        nonlocal seconds
        _, seconds = await build_on(sender, settings, "receiver", "race-receiver", src, copy=False)

    opened = f"delta_opened.*{src}|{src}.*delta_opened"
    await limit(sender, "16mbit")
    try:
        async with anyio.create_task_group() as tg:
            tg.start_soon(build)
            await receiver.succeed(
                f"timeout 120 sh -c {shlex.quote(f'journalctl -u pynixd -f -n all -o cat | grep -m1 -E {shlex.quote(opened)}')}",
                timeout=130,
            )
            await receiver.succeed(f"nix store delete --store daemon {owner}", timeout=60)
            await receiver.succeed("nix store gc --store daemon", timeout=120)
            assert not await valid(receiver, owner), "the collection kept the owner of the hits"
            assert not await valid(receiver, src), "the delta closed before the collection ended: the race did not run"
            print("[test] the receiver collected the owner of every hit while the delta was open")
    finally:
        await limit(sender, None)

    after = await counters(sender, settings)
    pushed = grown(before, after, "nar_bytes", "receiver", "out")
    crossed = grown(before, after, "crossed_bytes", "receiver", "out")
    print(
        "[measure] "
        + json.dumps(
            {"phase": "race", "nar_size": size, "pushed": pushed, "crossed_out": crossed, "seconds": round(seconds, 2)}
        )
    )
    assert not fallbacks(after), f"a delta fell back: {after}"
    assert pushed == size, f"the input went as a delta of {pushed} NAR bytes, not {size}"
    assert len(MISSES) * MIB <= crossed < (len(MISSES) + 1) * MIB, (
        f"{len(MISSES)} files of 1 MiB were missing, yet {crossed} bytes crossed: the collection took a hit"
    )
    assert await valid(receiver, src), "the delta did not land"
    theirs, ours = (await path_info(receiver, src))["narHash"], (await path_info(sender, src))["narHash"]
    assert theirs == ours, f"the receiver holds {theirs}, the sender {ours}"
    assert not await leftovers(receiver), f"the receiver kept a staging directory: {await leftovers(receiver)}"
    print("[test] the delta landed with the hits it opened with, and no fallback")
