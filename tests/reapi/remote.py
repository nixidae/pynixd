"""Each client in a build on this machine, whose actions run on a builder that serves no REAPI.

The machine has one build slot, and the client's build has it.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Final

from reapi_guest import Pynixd, arms

if TYPE_CHECKING:
    from vivarium_runner import Machines

ADDRESS: Final = "10.44.3.1"
RANKING: Final = {"min_free_bytes": 0, "min_schedule_score": -1.0e9}


async def test(vms: Machines) -> None:
    nix, runner, key = vms.settings["nix"], vms.settings["runner"], vms.settings["builderKey"]
    machine, builder = Pynixd(vms["machine"], "third"), Pynixd(vms["builder"], "builder")
    acceptor = {"enabled": True, "port": 2235, "authorized_builder_keys": [f"{key}.pub"]}
    await machine.start(nix=nix, runner=runner, more={"ranking": RANKING, "reverse_acceptor": acceptor})
    initiator = {
        "enabled": True,
        "acceptor_host": ADDRESS,
        "store_id": "builder",
        "server_host_key_paths": [key],
        "systems": ["x86_64-linux"],
        "nix_bin": f"{nix}/bin/nix",
        "max_jobs": 8,
        "reconnect_max_delay": 2.0,
    }
    await builder.start(
        nix=nix, runner=runner, builds=8, features="none", more={"ranking": RANKING, "reverse_initiator": initiator}
    )
    await machine.vm.units.wait_message(machine.unit, "reverse_store_added", timeout=120)
    wrong = []
    try:
        for arm in arms(vms):
            if arm.name in {"first", "header"}:
                wrong += await machine.check(arm, await machine.ran(arm))
        outputs = await builder.vm.succeed(f"find {builder.store}/nix/store -maxdepth 1 -name '*-reapi-action' | wc -l")
        print(f"{outputs.stdout.strip()} action outputs on the builder")
        if not int(outputs.stdout):
            wrong.append("no action ran on the builder")
    finally:
        await machine.keep_log()
        await builder.keep_log()
    if wrong:
        raise AssertionError("\n".join(wrong))
