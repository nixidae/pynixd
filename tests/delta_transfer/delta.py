"""One file of the tree changes. The receiver gets that file and the manifest; plain gets the whole NAR.

Every guest sends at most 100 Mbit/s here, a slow link between two data centres, so the time of each route
shows what its bytes cost.
"""

from __future__ import annotations

import json

from daemon_helpers import path_info
from delta_helpers import MIB, add_tree, build_on, counters, fallbacks, grown, leftovers, limit, nar_size, tree
from vivarium_runner import Machines


async def test(vms: Machines) -> None:
    sender, receiver, plain, settings = vms.sender, vms.receiver, vms.plain, vms.settings
    src = await add_tree(sender, "next", tree("a", {0: "b"}))
    size = await nar_size(sender, src)
    for vm in (sender, receiver, plain):
        await limit(vm, "100mbit")
    try:
        before = await counters(sender, settings)
        out, delta_seconds = await build_on(sender, settings, "receiver", "next-receiver", src, copy=True)
        after = await counters(sender, settings)
        _, nar_seconds = await build_on(sender, settings, "plain", "next-plain", src, copy=True)
        last = await counters(sender, settings)
    finally:
        for vm in (sender, receiver, plain):
            await limit(vm, None)

    pushed = grown(before, after, "nar_bytes", "receiver", "out")
    crossed_out = grown(before, after, "crossed_bytes", "receiver", "out")
    pulled = grown(before, after, "nar_bytes", "receiver", "in")
    crossed_in = grown(before, after, "crossed_bytes", "receiver", "in")
    print(
        "[measure] "
        + json.dumps(
            {
                "phase": "delta",
                "nar_size": size,
                "pushed": pushed,
                "crossed_out": crossed_out,
                "pulled": pulled,
                "crossed_in": crossed_in,
                "delta_seconds": round(delta_seconds, 2),
                "nar_seconds": round(nar_seconds, 2),
                "saved_bytes": pushed + pulled - crossed_out - crossed_in,
            }
        )
    )
    assert pushed == size, f"the input went as a delta of {pushed} NAR bytes, not {size}"
    assert MIB <= crossed_out < 2 * MIB, f"one file of 1 MiB changed, yet {crossed_out} bytes crossed"
    assert pulled == await nar_size(sender, out), f"the output came back as a delta of {pulled} NAR bytes"
    assert crossed_in < MIB, f"the sender holds every file of the output but the stamp, yet {crossed_in} bytes crossed"
    assert last == after, "the copy to plain changed the delta counters"
    assert not fallbacks(last), f"a delta fell back: {last}"

    for path in (src, out):
        theirs, ours = (await path_info(receiver, path))["narHash"], (await path_info(sender, path))["narHash"]
        assert theirs == ours, f"{path}: the receiver holds {theirs}, the sender {ours}"
    for vm in (sender, receiver, plain):
        assert not await leftovers(vm), f"{vm.name} kept a staging directory: {await leftovers(vm)}"
    assert delta_seconds < nar_seconds, f"the delta took {delta_seconds:.1f} s, the NAR route {nar_seconds:.1f} s"
    print(f"[test] the delta route took {delta_seconds:.1f} s and the NAR route {nar_seconds:.1f} s")
