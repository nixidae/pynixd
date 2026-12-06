"""A build pod over a farm builds from the farm's paths and copies none of them in. nixidae/nixidae#1560, spike.

The farm template's pod mounts a store Nix filled as its whole `/nix`, read-only, in both containers. Its
pynixd reads it as the lower store of its own store in `/build` (`lower_store`), so central sends no input to it.
The same build on the plain build pod is the control: central sends that pod the input.
"""

from __future__ import annotations

import re
from typing import TYPE_CHECKING

import anyio
from cloud_helpers import feature_drv
from daemon_helpers import attempt

if TYPE_CHECKING:
    from collections.abc import Mapping

    from vivarium_runner import Machine, Machines

SCRIPT = "${bb}/bin/echo built > $out"
FARM_DB = "file:/var/lib/pynixd-farm/nix/var/nix/db/db.sqlite?immutable=1"
DONE_SECONDS = 60
"""How long central may take to write `build_pod_done` once the client's build returned: it deletes the pod first."""


def field(log: str, event: str, name: str) -> int:
    """The integer *name* of the last line for *event*, in either of structlog's renderings."""
    line = next((line for line in reversed(log.splitlines()) if event in line), None)
    assert line is not None, f"no {event} line in:\n{log}"
    found = re.search(rf"\b{name}\W+(\d+)", line)
    assert found is not None, line
    return int(found.group(1))


async def built(cp: Machine, settings: Mapping[str, str], name: str, feature: str) -> int:
    """The input bytes central sent the pod for *feature*, for a derivation with busybox as its input."""
    drv, _out = await feature_drv(cp, settings, name, SCRIPT, feature)
    code, stderr = await attempt(cp, f"nix-store --realise {drv}", timeout=300)
    print(f"[test] {feature}: nix-store --realise exited {code}:\n{stderr}")
    assert code == 0, stderr
    return field(await done_line(cp, drv), "build_pod_done", "inputs_bytes")


async def done_line(cp: Machine, drv: str) -> str:
    """The `build_pod_done` line of the pod that built *drv*.

    Central writes it after the attempt ends, so after the client's build returned; the last line in the
    journal then is the build before. The journal names no event to wait on, so the read repeats, bounded.
    """
    with anyio.fail_after(DONE_SECONDS):
        while True:
            journal = (await cp.succeed("journalctl --unit pynixd.service --output cat")).stdout
            started = next((line for line in journal.splitlines() if "build_pod_started" in line and drv in line), None)
            pod = None if started is None else re.search(r"\bpod\W+([\w-]+)", started)
            if pod is not None:
                done = [line for line in journal.splitlines() if "build_pod_done" in line and pod.group(1) in line]
                if done:
                    return done[-1]
            await anyio.sleep(1)


async def test(vms: Machines) -> None:
    cp = vms.cp
    settings = vms.settings
    await cp.wait_for_unit("pynixd.service")
    await cp.wait_for_unit("pynixd-farm.service")
    rows = int((await cp.succeed(f"sqlite3 '{FARM_DB}' 'select count(*) from ValidPaths'")).stdout)
    entries = int((await cp.succeed("ls /var/lib/pynixd-farm/nix/store | grep -vcx .links")).stdout)
    print(f"[test] the farm's database holds {rows} paths, its store {entries}")
    # An immutable reader sees no frame a `-wal` holds: every path must be in the database file.
    assert rows == entries, (rows, entries)

    control = await built(cp, settings, "podfarm-control", settings["podBuildFeature"])
    farm = await built(cp, settings, "podfarm", settings["podFarmFeature"])
    print(f"[test] input bytes central sent: control {control}, farm {farm}")
    assert control > 0, control
    assert farm == 0, farm
