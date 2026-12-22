"""The first tree reaches both receivers. The receiver has none of its files, so its delta carries every file."""

from __future__ import annotations

import json

from delta_helpers import MIB, add_tree, build_on, counters, fallbacks, grown, leftovers, nar_size, tree
from vivarium_runner import Machines


async def test(vms: Machines) -> None:
    sender, settings = vms.sender, vms.settings
    src = await add_tree(sender, "seed", tree("a"))
    size = await nar_size(sender, src)
    vms.shared["seed"] = src

    before = await counters(sender, settings)
    out, seconds = await build_on(sender, settings, "receiver", "seed-receiver", src, copy=True)
    after = await counters(sender, settings)
    pushed = grown(before, after, "nar_bytes", "receiver", "out")
    crossed_out = grown(before, after, "crossed_bytes", "receiver", "out")
    pulled = grown(before, after, "nar_bytes", "receiver", "in")
    crossed_in = grown(before, after, "crossed_bytes", "receiver", "in")
    print(
        "[measure] "
        + json.dumps(
            {
                "phase": "seed",
                "nar_size": size,
                "pushed": pushed,
                "crossed_out": crossed_out,
                "pulled": pulled,
                "crossed_in": crossed_in,
                "seconds": round(seconds, 2),
            }
        )
    )
    assert pushed == size, f"the input went as a delta of {pushed} NAR bytes, not {size}: no delta route"
    assert crossed_out >= 80 * MIB, f"the receiver had none of the files, yet only {crossed_out} bytes crossed"
    assert pulled == await nar_size(sender, out), f"the output came back as a delta of {pulled} NAR bytes"
    assert crossed_in < MIB, f"the sender holds every file of the output but the stamp, yet {crossed_in} bytes crossed"

    plain_before = await counters(sender, settings)
    await build_on(sender, settings, "plain", "seed-plain", src, copy=True)
    plain_after = await counters(sender, settings)
    assert not any(store_id == "plain" for _, store_id, _ in plain_after), f"plain took a delta: {plain_after}"
    assert plain_after == plain_before, "a copy to plain changed the delta counters"

    assert not fallbacks(plain_after), f"a delta fell back: {plain_after}"
    for vm in (sender, vms.receiver, vms.plain):
        assert not await leftovers(vm), f"{vm.name} kept a staging directory: {await leftovers(vm)}"
    print("[test] the seed went to the receiver as a delta of misses, came back as hits, and to plain as a NAR")
