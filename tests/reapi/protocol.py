"""What the REAPI server does with each field of the protocol: `protocol_builder.py`, in a `reapi` derivation."""

from __future__ import annotations

from typing import TYPE_CHECKING

from reapi_guest import first

if TYPE_CHECKING:
    from vivarium_runner import Machines


async def test(vms: Machines) -> None:
    pynixd = first(vms)
    try:
        built = await pynixd.build("protocol", vms.settings["protocol"])
    finally:
        await pynixd.keep_log()
    lines = [line.partition("> ")[2] for line in built.stderr.splitlines()]
    print("\n".join(line for line in lines if line.startswith(("passed", "FAILED"))))
    if built.returncode:
        raise AssertionError("\n".join(lines[-150:]))
