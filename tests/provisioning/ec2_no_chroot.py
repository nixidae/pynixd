"""A pool with `allow_no_chroot`, over the whole chain: nixidae/nixidae#2360.

The controller of this test has `enforce_sandbox`, which the pool excludes, so
the phase first restarts pynixd with settings of its own: no such rule, the
pool, a signing key and a post-build hook. The shape is vivarium's: an
*attempt* with `__noChroot`, and an ordinary *reader* that links to it.
"""

from __future__ import annotations

import json
import shlex
from typing import TYPE_CHECKING, Any

import anyio
from cloud_helpers import call, feature_drv
from daemon_helpers import attempt, restart_and_wait
from vivarium_runner import Machines

if TYPE_CHECKING:
    from collections.abc import Mapping

    from vivarium_runner import Machine

POOL = "open"
FEATURE = "ec2-open"
CONFIG = "/run/no-chroot/pynixd.json"
KEY = "/run/no-chroot/key"
HOOK = "/run/no-chroot/hook"
HOOKED = "/run/no-chroot/hooked"
SEEN = (
    'read boot < /proc/sys/kernel/random/boot_id; case "$NIX_BUILD_TOP" in /build) w=sandbox;; *) w=machine;; esac;'
    ' [ -d /etc/pynixd ] && w="$w,etc";'
    " said=$(HOME=$PWD NIX_REMOTE=daemon /nix/var/nix/profiles/default/bin/nix-store --check-validity $dep 2>&1)"
    ' || said="$? $said"; read input < $dep; echo $w $boot $input > $out; echo "$said" >> $out'
)
"""Where the build ran: in Nix's sandbox or with the machine's files, which machine, what its input says, and what the
machine's pynixd says to the build as a client."""


async def _open_the_pool(vm: Machine) -> str:
    """Restart pynixd with the pool and without `enforce_sandbox`; answer the public key it signs with."""
    await vm.succeed("mkdir -p /run/no-chroot /run/systemd/system/pynixd.service.d")
    await vm.succeed(f"nix-store --generate-binary-cache-key test-1 {KEY} {KEY}.pub")
    await vm.files.write_text(HOOK, f"#!/bin/sh\necho $OUT_PATHS >> {HOOKED}\n", mode=0o755)
    config: dict[str, Any] = json.loads(await vm.files.read_text("/etc/pynixd/pynixd.json"))
    local = config["stores"]["local"]
    local["enforce_sandbox"] = False
    local["extra_env"] = {"NIX_CONFIG": f"secret-key-files = {KEY}\npost-build-hook = {HOOK}"}
    [big] = [pool for pool in config["provisioning"]["pools"] if pool["name"] == "big"]
    config["provisioning"]["pools"] = [
        big
        | {
            "name": POOL,
            "features": [FEATURE],
            "mandatory_features": [FEATURE],
            "allow_no_chroot": True,
            "single_use": True,
            "slots": 1,
            "max_instances": 2,
        }
    ]
    await vm.files.write_text(CONFIG, json.dumps(config))
    await vm.files.write_text(
        "/run/systemd/system/pynixd.service.d/no-chroot.conf", f"[Service]\nEnvironment=PYNIXD_CONFIG={CONFIG}\n"
    )
    await vm.units.daemon_reload()
    await restart_and_wait(vm)
    return (await vm.files.read_text(f"{KEY}.pub")).strip()


async def _drv(
    vm: Machine, settings: Mapping[str, str], name: str, script: str, features: str = "", extra: str = "", dep: str = ""
) -> tuple[str, str]:
    """A derivation, with the output of the `.drv` *dep* as `$dep` in its script."""
    if dep:
        extra += f' dep = import "{dep}";'
    return await feature_drv(vm, settings, name, script, features, extra)


async def _signed(vm: Machine, path: str) -> bool:
    raw: Any = json.loads((await vm.succeed(f"NIX_REMOTE=daemon nix path-info --json {path}")).stdout)
    [info] = raw.values() if isinstance(raw, dict) else raw
    return any(signature.startswith("test-1:") for signature in info.get("signatures") or [])


async def _instances(vm: Machine) -> list[dict[str, Any]]:
    _, listed = await call(vm, "GET", f"/v1/instances?tag:pynixd-pool={POOL}")
    return list(listed["instances"])


async def _refused_on(vms: Machines, boot: str) -> None:
    """Return when the journal of the machine with the boot id *boot* says that its pynixd refused a build as a client.

    The machine writes its journal to the host a moment after the build's result arrives, also while it shuts down.
    """
    wanted = (boot.replace("-", ""), "unix_client_refused", "is not allowed to connect to the Nix daemon")
    with anyio.fail_after(60):
        while True:
            async for path in anyio.Path(vms.artifacts.parent / "artifacts").glob("i-*/journal.jsonl"):
                if any(all(part in line for part in wanted) for line in (await path.read_text()).splitlines()):
                    return
            await anyio.sleep(0.5)  # a file of another machine: nothing tells of a new line


async def test(vms: Machines) -> None:
    controller, settings = vms.controller, vms.settings
    assert vms.cloud is not None
    key = await _open_the_pool(controller)

    wanted = f"{FEATURE} unsandboxed"
    dep_drv, dep = await _drv(
        controller, settings, "dep", 'case "$NIX_BUILD_TOP" in /build) echo sandbox;; *) echo machine;; esac > $out'
    )
    first, one = await _drv(controller, settings, "attempt-1", SEEN, wanted, "__noChroot = true;", dep_drv)
    second, two = await _drv(controller, settings, "attempt-2", SEEN, wanted, "__noChroot = true;", dep_drv)
    reader_drv, reader = await _drv(controller, settings, "reader", "echo $dep > $out", dep=first)
    closed_drv, _ = await _drv(controller, settings, "closed", "echo never > $out", wanted)

    code, said = await attempt(controller, f"nix-store --realise {first}")
    assert code != 0 and "only trusted users may build with the features" in said, said
    code, said = await attempt(controller, f"NIX_REMOTE=daemon nix-store --realise {closed_drv}", user="root")
    assert code != 0 and "needs '__noChroot'" in said, said
    assert await _instances(controller) == [], "a refused build started a machine"
    print("[test] an untrusted client, and a derivation without `__noChroot`, start no machine")

    # Naming the pool steers every build of the request there, the ordinary dependency too, as far as its rules go.
    steer = f"NIX_REMOTE=daemon nix-store --option builders 'pynixd-pool://{POOL}' --realise"

    async def build(drv: str) -> None:
        await controller.succeed(f"{steer} {drv}", timeout=600)

    async with anyio.create_task_group() as builds:
        for drv in (first, second):
            builds.start_soon(build, drv)
    assert (await controller.files.read_text(dep)).strip() == "sandbox", "the dependency left the sandbox"
    told = [(await controller.files.read_text(out)).partition("\n") for out in (one, two)]
    seen = [first_line.split() for first_line, _, _ in told]
    assert [(where, given) for where, _, given in seen] == [("machine,etc", "sandbox")] * 2, seen
    # How an upstream client words `WORKER_MAGIC_ACCESS_DENIED` (`unix_server.py`).
    assert all(said.startswith("1 ") and "protocol mismatch" in said for _, _, said in told), told
    for _, boot, _ in seen:
        await _refused_on(vms, boot)
    assert seen[0][1] != seen[1][1], f"two builds ran on one machine: {seen}"
    print(
        f"[test] two attempts ran outside the sandbox, each on a machine of its own that refuses it as a client: {seen}"
    )

    await controller.succeed(f"NIX_REMOTE=daemon nix-store --realise {reader_drv}", timeout=120)
    signed = {path: await _signed(controller, path) for path in (dep, one, two, reader)}
    assert signed == {dep: True, one: False, two: False, reader: True}, signed
    hooked = (await controller.files.read_text(HOOKED)).split()
    assert reader in hooked and dep in hooked and not {one, two} & set(hooked), hooked
    print("[test] pynixd signs the dependency and the reader, and neither signs an attempt nor runs its hook on one")

    checked = f"--option trusted-public-keys {shlex.quote(key)} --option require-sigs true"
    copy = f"nix copy --from daemon --to 'local?root=/run/no-chroot/checked' {checked}"
    await controller.succeed(f"{copy} {dep}")
    done = await controller.execute(f"{copy} {reader}")
    assert done.returncode != 0 and one in done.stderr and "lacks a signature by a trusted key" in done.stderr, done
    print("[test] a store that checks signatures takes the dependency, and refuses the reader's closure at the attempt")
