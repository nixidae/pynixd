"""A second machine on the first one's `/nix`: what a builder with a store volume meets at each launch.

`docs/design/remembered-store.md`. The first pynixd ends as a spot interruption ends it, with no clean stop.
Everything outside `/nix` is gone, as with a new root disk. The installer runs again over the store that
pynixd migrated, and the store keeps what the first machine built.
"""

from __future__ import annotations

import json
import shlex

from install import FIRST_OUT, NIX, as_tester, expression
from vivarium_runner import Machines


async def test(vms: Machines) -> None:
    vm = vms["runner"]
    try:
        await reinstall(vms)
    finally:
        log = (await vm.execute("journalctl -u pynixd.service --no-pager")).stdout
        (vms.artifacts / "runner" / "pynixd-reinstall.log").write_text(log)


async def reinstall(vms: Machines) -> None:
    vm = vms["runner"]
    settings = vms.settings
    first = (await vm.succeed(f"cat {FIRST_OUT}")).stdout.strip()

    await vm.succeed("systemctl kill --signal=KILL pynixd.service")
    await vm.succeed("systemctl stop pynixd.socket pynixd.service")
    await vm.succeed("rm -rf /etc/nix /etc/pynixd /etc/systemd/system/pynixd.socket /etc/systemd/system/pynixd.service")
    await vm.succeed("systemctl daemon-reload")
    print("[test] the first pynixd was killed, and everything outside /nix is gone")

    await vm.succeed(f"zstd -dc {settings['tarball']} | tar -x -C /")
    # The flags the EC2 bootstrap passes with a store volume (`store_install_flags`).
    await vm.succeed(
        "/nix/.pynixd/install --trusted-user tester"
        " --gc-max-age 3600 --gc-target-usage 0.8 --gc-high-watermark 0.9 --spot-notice",
        timeout=300,
    )
    await vm.succeed("systemctl is-active pynixd.service pynixd.socket")
    print("[test] installed again over the remembered store")

    conf = json.loads((await vm.succeed("cat /etc/pynixd/pynixd.json")).stdout)
    local = conf["stores"]["local"]
    if (local.get("gc_max_age"), local.get("gc_target_usage"), conf.get("gc_high_watermark")) != (3600, 0.8, 0.9):
        raise AssertionError(f"the store collects no garbage: {conf}")
    # No metadata service here, so no notice: the watcher keeps asking and the machine stays up.
    await vm.succeed("systemctl is-active pynixd-spot-notice.service")
    print("[test] the remembered store collects garbage, and the spot watcher runs")

    await vm.succeed(f"test -e {first}")
    await as_tester(vm, f"{NIX} path-info {first}")
    print(f"[test] {first} is still valid")

    # A derivation the first machine never built: the store takes new work.
    expr = expression(settings["python"], settings["system"]).replace("installer-check", "installer-again")
    out = await as_tester(vm, f"{NIX} build --no-link --print-out-paths --impure --expr {shlex.quote(expr)}")
    if (await vm.succeed(f"cat {out}")).stdout.strip() != "built":
        raise AssertionError(f"{out} holds the wrong text")
    print(f"[test] built {out} on the remembered store")
