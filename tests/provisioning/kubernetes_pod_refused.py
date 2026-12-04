"""A build pod adds nothing to central but the outputs central pulls from it. nixidae/nixidae#1560.

The negative control of `kubernetes_pod_build.py`. The `rogue` template's
pod (`kubernetes_rogue_pod.py`) holds no key for central's SSH listener, as
no pod without `recursive-nix` does. It tries to copy a content-addressed
path and a forged input-addressed one to central with a key of its own, and
ends without registering. Central takes neither, and the build fails.
"""

from __future__ import annotations

from cloud_helpers import feature_drv
from daemon_helpers import attempt
from vivarium_runner import Machines

SCRIPT = "echo never > $out"
FORGED = f"/nix/store/{'0' * 32}-rogue"
FOREIGN = "not an output of the granted derivation\n"


async def test(vms: Machines) -> None:
    cp = vms.cp
    settings = vms.settings
    await cp.wait_for_unit("pynixd.service")
    drv, out = await feature_drv(cp, settings, "rogue", SCRIPT, settings["rogueFeature"])
    code, stderr = await attempt(cp, f"nix-store --realise {drv}", timeout=600)
    print(f"[test] nix-store --realise exited {code}:\n{stderr}")
    assert code != 0, stderr

    # The rogue's content-addressed path: the same file, added to a store of its own here.
    await cp.succeed(f"mkdir -p /tmp/rogue && printf '{FOREIGN.rstrip()}\\n' > /tmp/rogue/foreign.txt")
    content_addressed = (
        await cp.succeed("nix store add-file --store /tmp/rogue/store /tmp/rogue/foreign.txt")
    ).stdout.strip()
    for path in (FORGED, content_addressed, out):
        assert (await cp.execute(f"nix-store --check-validity {path}")).returncode != 0, path
    print(f"[test] central holds none of {FORGED}, {content_addressed} and {out}")
