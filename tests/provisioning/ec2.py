"""The EC2 builder's boot path: the real provider's user data on a guest with no Nix. nixidae/nixidae#1420.

A build that needs `ec2-spot` makes the controller's `Ec2Provider` call
RunInstances; the fake endpoint boots the `ec2-builder` template with the
rendered bootstrap as its user data. The bootstrap unpacks the installer
tarball, installs pynixd with no daemon and registers. Then the build runs
there through stdenv, and the builder ends once idle.
"""

from __future__ import annotations

import json
import re
import time

from cloud_helpers import feature_drv, pool_instances, rows, stdenv_drv, until
from daemon_helpers import as_tester
from vivarium_runner import Machines

INSTALLED_NIX = "/nix/var/nix/profiles/default/bin"
NOTE = "stdenv on an EC2 builder"


async def test(vms: Machines) -> None:
    cloud, controller = vms.cloud, vms.controller
    assert cloud is not None
    settings = vms.settings
    await controller.units.wait("fake-ec2.service")
    await controller.units.wait("pynixd.service")

    drv, out = await stdenv_drv(controller, settings, NOTE)
    started = time.monotonic()
    await as_tester(controller, f"nix-store --realise {drv}", timeout=600)
    built = (await controller.files.read_text(out)).strip()
    print(f"[test] {out} built in {time.monotonic() - started:.0f} s: {built}")
    assert built == NOTE, built

    [launched] = await pool_instances(controller)
    assert launched["template"] == "ec2-builder", launched
    assert launched["tags"].get("pynixd-cloud-builder") == "true", launched["tags"]
    builder = await cloud.wait_running(launched["id"])
    assert await builder.units.state("pynixd.service") == "active"
    await builder.succeed(f"{INSTALLED_NIX}/nix-store --check-validity {out}")
    assert await builder.proc.count("nix-daemon") == 0, "a nix-daemon runs on the builder"
    conf = await builder.files.read_text("/etc/nix/nix.conf")
    assert "auto-optimise-store = true" in conf.splitlines(), conf
    assert "sandbox = true" in conf.splitlines(), conf
    pynixd = json.loads(await builder.files.read_text("/etc/pynixd/pynixd.json"))
    assert pynixd["stores"]["local"]["enforce_sandbox"] is True, "the controller's rule did not reach the builder"
    print(f"[test] {launched['id']} booted with no Nix, installed pynixd from the tarball and built it")

    # vivarium's container guests ask for `uid-range`: the pool names it, and the builder proves it with a probe build.
    drv, out = await feature_drv(
        controller, settings, "ec2-uid-range", "read map < /proc/self/uid_map; echo $map > $out", "ec2-spot uid-range"
    )
    await as_tester(controller, f"nix-store --realise {drv}", timeout=120)
    first, _, count = (await controller.files.read_text(out)).split()
    assert (first, count) == ("0", "65536"), "the build is not root over 65536 ids"
    await builder.succeed(f"{INSTALLED_NIX}/nix-store --check-validity {out}")
    print("[test] a `uid-range` build ran on the same builder, as root over 65536 ids of its own")

    assert (await builder.files.stat("/etc/pynixd/join-ticket.json"))["mode"] == 0o600
    token = json.loads(await builder.files.read_text("/etc/pynixd/join-ticket.json"))["token"]
    assert await builder.units.messages("pynixd"), "the journal has nothing of pynixd's"
    assert await builder.units.messages(pattern=re.escape(token)) == [], (
        "the join token reached the builder's journal, which the console carries"
    )
    print("[test] the join ticket is 0600 and its token is in no log")

    lease = json.loads(await builder.files.read_text("/run/pynixd-idle/lease.json"))
    [registered] = await rows(controller)
    boot = (registered["registeredAtMs"] - registered["launchedAtMs"]) / 1000
    assert abs(lease["boot_seconds"] - boot) < 0.01, (lease, registered)
    # The `big` pool's `idle_seconds` and `idle_max_seconds`.
    assert lease["idle_seconds"] == min(max(boot, 15.0), 30.0), lease
    print(f"[test] the builder booted in {boot:.1f} s, and its guard holds a lease of {lease['idle_seconds']:.1f} s")

    idle_from = time.monotonic()
    await cloud.wait_ended(launched["id"], timeout=180)

    async def row_ended() -> bool:
        return all(row["state"] == "ended" for row in await rows(controller))

    await until(row_ended, 30)
    [row] = await rows(controller)
    assert (row["state"], row["endReason"]) == ("ended", "idle"), row
    print(f"[test] {launched['id']} ended {time.monotonic() - idle_from:.0f} s after the build: {row}")
