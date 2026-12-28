"""A machine compares its installer with the template's `installer_sha256` before it unpacks it: nixidae/security#104.

The digest of the test's own tarball is known only here, so the phase restarts
the controller with two pools: one names the right digest, one another. The
first builds. The machine of the second installs nothing and powers itself off.
"""

from __future__ import annotations

import shlex

from cloud_helpers import call, feature_drv, installer_digests, pynixd_config, restart_with, until
from vivarium_runner import Machines

CHECKED = "ec2-checked"
REFUSED = "ec2-refused"
WAIT_SECONDS = 60


async def test(vms: Machines) -> None:
    cloud, controller, settings = vms.cloud, vms.controller, vms.settings
    assert cloud is not None
    config = await pynixd_config(controller)
    provisioning = config["provisioning"]
    template = provisioning["ec2"]["templates"]["builder"]
    right, wrong = await installer_digests(controller, template["installer_url"])
    provisioning["ec2"]["templates"] = {
        CHECKED: template | {"installer_sha256": right},
        REFUSED: template | {"installer_sha256": wrong},
    }
    [big] = [pool for pool in provisioning["pools"] if pool["name"] == "big"]
    provisioning["pools"] = [
        big | {"name": name, "template": name, "features": [name], "mandatory_features": [name]}
        for name in (CHECKED, REFUSED)
    ]
    await restart_with(controller, config)

    drv, out = await feature_drv(controller, settings, CHECKED, "echo built > $out", CHECKED)
    await controller.succeed(f"su - tester -c {shlex.quote(f'nix-store --realise {drv}')}", timeout=300)
    assert (await controller.files.read_text(out)).strip() == "built"
    print("[test] a machine with the right digest installed pynixd and built")

    drv, out = await feature_drv(controller, settings, REFUSED, "echo never > $out", REFUSED)
    rc = (
        await controller.execute(f"su - tester -c {shlex.quote(f'timeout {WAIT_SECONDS} nix-store --realise {drv}')}")
    ).returncode
    assert rc == 124, f"a build no store can take ended with {rc}"
    assert not await controller.files.exists(out), f"{out} is there"

    _, listed = await call(controller, "GET", f"/v1/instances?tag:pynixd-pool={REFUSED}")
    first = listed["instances"][0]["id"]
    await cloud.wait_ended(first, timeout=120)
    console = (vms.artifacts.parent / "console" / f"{first}.log").read_text()
    assert "pynixd-bootstrap: InstallerMismatch, powering off" in console, console[-2000:]
    assert f"the installer's SHA-256 is {right}, not {wrong}" in console, console[-2000:]
    print(f"[test] {first} refused an installer with another digest and powered itself off")

    async def none_live() -> bool:
        _, now = await call(controller, "GET", f"/v1/instances?tag:pynixd-pool={REFUSED}")
        return all(one["state"] in ("terminated", "failed") for one in now["instances"])

    await until(none_live, 120)
