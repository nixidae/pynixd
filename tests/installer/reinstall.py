"""A second machine on the first one's `/nix`: what a builder with a store volume meets at each launch.

`docs/design/remembered-store.md`. The first pynixd ends as a spot interruption ends it, with no clean stop.
Everything outside `/nix` is gone, as with a new root disk. The installer runs again over the store that
pynixd migrated, and the store keeps what the first machine built.
"""

from __future__ import annotations

import json
import shlex
import signal

from install import FIRST_OUT, NIX, as_tester, expression
from vivarium_runner import Machines


async def test(vms: Machines) -> None:
    vm = vms["runner"]
    try:
        await reinstall(vms)
    finally:
        log = "\n".join(await vm.units.messages("pynixd"))
        (vms.artifacts / "runner" / "pynixd-reinstall.log").write_text(log)


async def reinstall(vms: Machines) -> None:
    vm = vms["runner"]
    settings = vms.settings
    first = (await vm.files.read_text(FIRST_OUT)).strip()

    await vm.units.kill("pynixd.service", signal.SIGKILL)
    await vm.units.stop("pynixd.socket", wait=120)
    await vm.units.stop("pynixd.service", wait=120)
    for path in ("nix", "pynixd", "systemd/system/pynixd.socket", "systemd/system/pynixd.service"):
        await vm.files.remove(f"/etc/{path}", recursive=True)
    await vm.units.daemon_reload()
    print("[test] the first pynixd was killed, and everything outside /nix is gone")

    await vm.succeed(f"zstd -dc {settings['tarball']} | tar -x -C /")
    # The flags the EC2 bootstrap passes with a store volume (`store_install_flags`).
    await vm.succeed(
        "/nix/.pynixd/install --trusted-user tester"
        " --gc-max-age 3600 --gc-target-usage 0.8 --gc-high-watermark 0.9 --spot-notice",
        timeout=300,
    )
    for unit in ("pynixd.service", "pynixd.socket"):
        assert await vm.units.state(unit) == "active", f"{unit} is not active"
    print("[test] installed again over the remembered store")

    conf = json.loads(await vm.files.read_text("/etc/pynixd/pynixd.json"))
    local = conf["stores"]["local"]
    if (local.get("gc_max_age"), local.get("gc_target_usage"), conf.get("gc_high_watermark")) != (3600, 0.8, 0.9):
        raise AssertionError(f"the store collects no garbage: {conf}")
    # No metadata service here, so no notice: the watcher keeps asking and the machine stays up.
    assert await vm.units.state("pynixd-spot-notice.service") == "active"
    print("[test] the remembered store collects garbage, and the spot watcher runs")

    assert await vm.files.exists(first), f"{first} is not there"
    await as_tester(vm, f"{NIX} path-info {first}")
    print(f"[test] {first} is still valid")

    # A derivation the first machine never built: the store takes new work.
    expr = expression(settings["python"], settings["system"]).replace("installer-check", "installer-again")
    out = await as_tester(vm, f"{NIX} build --no-link --print-out-paths --impure --expr {shlex.quote(expr)}")
    if (await vm.files.read_text(out)).strip() != "built":
        raise AssertionError(f"{out} holds the wrong text")
    print(f"[test] built {out} on the remembered store")

    # Asked, not done: the guest's own system is in no database here, and a collection would delete it too.
    dead = set((await vm.succeed(f"{NIX}-store --gc --print-dead", timeout=300)).stdout.split())
    assert out in dead, f"nothing holds {out}, and a collection would keep it"
    # A record's paths are its own and its references; a `.drv` is the deriver, which the tarball lacks.
    records = (await vm.files.read_text("/nix/.pynixd/reginfo")).splitlines()
    brought = {line for line in records if line.startswith("/nix/store/") and not line.endswith(".drv")}
    assert brought, "the tarball's registration names no path"
    if lost := sorted(brought & dead):
        raise AssertionError(f"a collection would delete {len(lost)} of pynixd's own paths: {lost[:5]}")
    print(f"[test] a garbage collection keeps the {len(brought)} paths of the tarball")
