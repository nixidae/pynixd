"""A job compares its installer with the template's `installer_sha256` before it unpacks it: nixidae/security#104.

The digest of the test's own tarball is known only here, so the phase restarts
the controller: the template `big` gets the right digest, `selfend` another.
The first builds. The job of the second fails in its first step and installs
nothing.
"""

from __future__ import annotations

import shlex

from cloud_helpers import feature_drv, installer_digests, pynixd_config, restart_with, until
from gha_helpers import completed, pool_runs, runs
from vivarium_runner import Machines

WAIT_SECONDS = 60


async def test(vms: Machines) -> None:
    controller, settings = vms.controller, vms.settings
    config = await pynixd_config(controller)
    templates = config["provisioning"]["gha"]["templates"]
    right, wrong = await installer_digests(controller, templates["big"]["installer_url"])
    templates["big"]["installer_sha256"] = right
    templates["selfend"]["installer_sha256"] = wrong
    before = {run["id"] for run in await runs(controller, settings)}
    await restart_with(controller, config)

    drv, out = await feature_drv(controller, settings, "gha-checked", "echo built > $out")
    await controller.succeed(f"su - tester -c {shlex.quote(f'nix-store --realise {drv}')}", timeout=300)
    assert (await controller.files.read_text(out)).strip() == "built"
    [run] = [run for run in await pool_runs(controller, settings, "big") if run["id"] not in before]
    assert run["inputs"]["installer_sha256"] == right, run["inputs"]
    print(f"[test] run {run['id']} checked the right digest, installed pynixd and built")

    drv, out = await feature_drv(controller, settings, "gha-refused", "echo never > $out", settings["selfend"])
    rc = (
        await controller.execute(f"su - tester -c {shlex.quote(f'timeout {WAIT_SECONDS} nix-store --realise {drv}')}")
    ).returncode
    assert rc == 124, f"a build no store can take ended with {rc}"
    assert not await controller.files.exists(out), f"{out} is there"

    first = next(run for run in await pool_runs(controller, settings, "selfend") if run["id"] not in before)
    ended = await completed(controller, settings, first["id"], timeout=120)
    assert ended["conclusion"] == "failure", ended
    console = (vms.artifacts.parent / "console" / f"{first['instance']}.log").read_text()
    assert "computed checksum did NOT match" in console, console[-2000:]
    assert "pynixd-install:" not in console, "the installer ran"
    print(f"[test] run {first['id']} refused an installer with another digest and failed")

    async def none_live() -> bool:
        return all(run["status"] == "completed" for run in await runs(controller, settings))

    await until(none_live, 180)
