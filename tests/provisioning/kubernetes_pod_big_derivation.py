"""A derivation bigger than a Secret builds in a build pod (nixidae/nixidae#1724).

sg1, 2026-11-30: ekn's `manifest.json.drv` is 31.8 MB, its manifest in a `passAsFile` attribute. Central put the
whole `BuildDerivation` request in the pod's Secret, the API server refused it, and the build went to a builder,
which copied 31 GB of inputs first. A Secret holds 1 MiB.
"""

from __future__ import annotations

from cloud_helpers import feature_drv
from daemon_helpers import attempt
from vivarium_runner import Machines

BIG = 2 * 1024 * 1024
SCRIPT = "${bb}/bin/wc -c < $bigPath > $out"


async def test(vms: Machines) -> None:
    cp = vms.cp
    settings = vms.settings
    await cp.units.wait("pynixd.service")
    # Doubling, as a list of two million elements takes the evaluator seconds.
    big = f'big = let twice = s: s + s; in builtins.substring 0 {BIG} (builtins.foldl\' (s: _: twice s) "x" (builtins.genList (i: i) 21)); passAsFile = [ "big" ];'
    drv, out = await feature_drv(cp, settings, "podbig", SCRIPT, settings["podBuildFeature"], extra=big)
    size = int((await cp.succeed(f"stat -c %s {drv}")).stdout)
    print(f"[test] the derivation is {size} bytes")
    assert size > BIG, size
    code, stderr = await attempt(cp, f"nix-store --realise {drv}", timeout=300)
    print(f"[test] nix-store --realise exited {code}:\n{stderr}")
    assert code == 0, stderr
    assert "retrying" not in stderr, f"the build pod refused it, and another store built it:\n{stderr}"
    assert int((await cp.files.read_text(out)).rstrip("\n")) == BIG
