"""A rule in Nix sends one derivation of a request to the pool, and the rest builds here. nixidae/nixidae#2410.

A client sends one, and the controller has one of its own (`host-rule.nix`), for which no client sends anything.

The controller runs `packages.pynixd-nel`. Both derivations need no feature, so the controller could build both. Each one
writes the boot id of the kernel that built it, which tells the guests apart.
"""

from __future__ import annotations

import json
import shlex
import time

from cloud_helpers import pool_instances
from vivarium_runner import Machine, Machines

RULE = """{ drv, lib }:
let pools = { ${drv.system} = "big"; };
in lib.optionalAttrs (lib.hasPrefix "nel-heavy" drv.name) { pool = { name = pools.${drv.system}; timeout = 300; }; }"""
NEXT = """{ ... }: { pool = { name = "scarce"; next = [ "big" ]; timeout = 300; }; }"""
BOOT_ID = "/proc/sys/kernel/random/boot_id"


async def build(vm: Machine, attr: str, rule: str | None, timeout: float, more: str = "") -> str:
    option = more if rule is None else f"--option pynixd-rule {shlex.quote(rule)}"
    built = await vm.succeed(
        f"pynix build --store daemon --file /root/nel.nix --attr {attr} {option} 2>/root/nel.err", timeout=timeout
    )
    return str(json.loads(built.stdout)["outputs"]["out"])


async def refused(vm: Machine, attr: str, rule: str) -> str:
    started = time.monotonic()
    _ = await vm.fail(
        f"pynix build --store daemon --file /root/nel.nix --attr {attr} --option pynixd-rule {shlex.quote(rule)}"
        " 2>/root/nel.err",
        timeout=60,
    )
    said = await vm.files.read_text("/root/nel.err")
    print(f"[test] refused after {time.monotonic() - started:.1f} s: {said}")
    return said


async def test(vms: Machines) -> None:
    cloud, controller = vms.cloud, vms.controller
    assert cloud is not None
    before = {one["id"] for one in await pool_instances(controller)}
    busybox, system = vms.settings["busybox"], vms.settings["system"]
    await controller.files.write_text(
        "/root/nel.nix",
        f"""
        let
          bb = builtins.storePath "{busybox}";
          drv = name: script: derivation {{
            inherit name;
            system = "{system}";
            builder = "${{bb}}/bin/sh";
            args = [ "-c" script ];
          }};
        in rec {{
          light = drv "nel-light" "read id < {BOOT_ID}; echo $id > $out";
          heavy = drv "nel-heavy" "read id < {BOOT_ID}; echo $id > $out; echo ${{light}} >> $out";
          guest = drv "nel-guest" "read id < {BOOT_ID}; echo $id > $out";
          late = drv "nel-late" "echo late > $out";
          other = drv "nel-other" "echo ${{heavy}} > $out";
          hostHeavy = drv "host-heavy" "read id < {BOOT_ID}; echo $id > $out; echo ${{light}} >> $out";
          hostHere = drv "host-heavy-here" "read id < {BOOT_ID}; echo $id > $out";
          second = drv "nel-second" "read id < {BOOT_ID}; echo $id > $out";
          hostRefused = drv "host-refused" "echo > $out";
        }}
        """,
    )
    here = (await controller.files.read_text(BOOT_ID)).strip()
    planned = (await controller.succeed("nix-instantiate --eval --json --attr heavy.outPath /root/nel.nix")).stdout

    said = await refused(controller, "heavy", "{ drv, lib }: { pool.name = drv.nme; }")
    assert "attribute 'nme' missing" in said, said
    said = await refused(controller, "heavy", '{ ... }: { pool.nmae = "big"; }')
    assert "pool.nmae" in said, said
    said = await refused(controller, "heavy", '{ ... }: { pool.name = "bgi"; }')
    assert "bgi" in said, said
    assert {one["id"] for one in await pool_instances(controller)} == before, "a wrong rule launched a machine"

    await controller.succeed(
        "pynix build --dry-run --store daemon --file /root/nel.nix --attr heavy"
        f" --option pynixd-rule {shlex.quote(RULE)} 2>/root/nel.err",
        timeout=60,
    )
    said = await controller.files.read_text("/root/nel.err")
    assert "'pynixd-rule' sends 1 of 2 builds to pool 'big': nel-heavy" in said, said
    assert {one["id"] for one in await pool_instances(controller)} == before, "a dry run launched a machine"

    started = time.monotonic()
    heavy = await build(controller, "heavy", RULE, 600)
    took = time.monotonic() - started
    assert heavy == json.loads(planned), "the rule moved the output path"
    [launched] = [one for one in await pool_instances(controller) if one["id"] not in before]
    builder = await cloud.wait_running(launched["id"])
    there = (await builder.files.read_text(BOOT_ID)).strip()
    built_on, light = (await controller.files.read_text(heavy)).split()
    assert here != there
    assert built_on == there, "the routed derivation did not run on the machine"
    assert (await controller.files.read_text(light)).strip() == here, "its dependency did not run on the controller"
    said = await controller.files.read_text("/root/nel.err")
    assert "waits for a machine of pool 'big': one started at " in said, said
    print(f"[test] the rule launched {launched['id']} for one of two derivations, {took:.0f} s")

    # `max-jobs 0` keeps this build off the controller. It requires nothing, and the pool requires a feature.
    guest = await controller.succeed(
        "pynix build --store daemon --option max-jobs 0 --file /root/nel.nix --attr guest", timeout=120
    )
    text = await controller.files.read_text(json.loads(guest.stdout)["outputs"]["out"])
    assert text.strip() == there, "the build with no rule did not run on the machine that is up"
    after = {one["id"] for one in await pool_instances(controller)}
    assert after == before | {launched["id"]}, "a build with no rule launched a machine"
    print("[test] a build with no rule ran on the machine that the rule rented")
    await cloud.wait_ended(launched["id"], timeout=180)
    _ = await controller.fail(
        "pynix build --store daemon --option max-jobs 0 --file /root/nel.nix --attr late", timeout=60
    )
    assert {one["id"] for one in await pool_instances(controller)} == after, "a guest launched a machine"

    before = {one["id"] for one in await pool_instances(controller)}
    assert await build(controller, "heavy", RULE, 60) == heavy
    await build(controller, "other", RULE, 60)
    assert {one["id"] for one in await pool_instances(controller)} == before, "a build with no match launched a machine"
    print("[test] the same rule launches nothing for an output that is there, and for a derivation it does not name")

    before = {one["id"] for one in await pool_instances(controller)}
    out = await build(controller, "hostHere", None, 60, "--option pynixd-host-rules false")
    assert (await controller.files.read_text(out)).strip() == here, "the option did not leave the host's rule out"
    _ = await controller.fail(
        "pynix build --store daemon --file /root/nel.nix --attr hostRefused 2>/root/nel.err", timeout=60
    )
    said = await controller.files.read_text("/root/nel.err")
    assert "host-rule.nix': " in said, said
    assert "the host builds no host-refused" in said, said
    assert "pynixd-host-rules false" in said, said
    assert {one["id"] for one in await pool_instances(controller)} == before, "a machine started for neither"

    out = await build(controller, "hostHeavy", None, 600)
    [built_on, _] = (await controller.files.read_text(out)).split()
    assert built_on != here, "the host's rule did not send the build to the machine"
    said = await controller.files.read_text("/root/nel.err")
    assert "host-rule.nix' sends 'host-heavy' to pool 'big'" in said, said
    print("[test] the rule of the host sent a build to the pool, and the client sent no option")

    # A machine that is up would take the build, whatever the order.
    for one in await pool_instances(controller):
        await cloud.wait_ended(one["id"], timeout=180)
    before = {one["id"] for one in await pool_instances(controller)}
    cloud.capacity["scarce"] = 0
    out = await build(controller, "second", NEXT, 600)
    assert (await controller.files.read_text(out)).strip() != here, "the build ran on the controller"
    said = await controller.files.read_text("/root/nel.err")
    assert "sends 1 of 1 builds to pool 'scarce', else pool 'big'" in said, said
    assert "pool 'scarce': its provider has none free now" in said, said
    assert len({one["id"] for one in await pool_instances(controller)} - before) == 1, "not one machine of `big`"
    print("[test] the first pool had no machine, so the second one started it")
