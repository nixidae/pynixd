"""Central's local store is pynixd's own, central builds nothing, and a build pod builds from central's inputs.

The `managed` kind keeps the files on central's disk: sg1's mode today (nixidae/nixidae#1907). The bucket kinds
keep them in a bucket (nixidae/nixidae#1908). `s3` puts it on RustFS: sg1's mode to be, where Rook's Ceph RGW
holds it. `file` puts it in a directory: the same phase, so the store works apart from where its files are. A
bucket central holds no file of any path, so the pod's inputs come from the bucket's NAR objects through central,
and the pod's output goes back into the bucket. One input is larger than an S3 multipart part, so pynixd sends it
in parts.

A client reads the results as one should: by substitution from central over the daemon protocol, which records
each path's access for the collector. A bucket is also a lower-priority substituter for when central is down.
"""

from __future__ import annotations

import shlex
from typing import TYPE_CHECKING

import anyio
from cloud_helpers import feature_expression, until
from daemon_helpers import as_tester, store_path
from k8s_api import BUILD_PODS, cluster
from kr8s.asyncio.objects import Pod

if TYPE_CHECKING:
    from collections.abc import Mapping

    from vivarium_runner import Machine, Machines

LARGE_BYTES = 12 * 1024 * 1024
"""Over two 5 MiB parts (`multipart_chunk_size`), and random, so compression keeps it there."""
TEXT = "only the bucket holds this"
# `$marker` and `$large` are the derivation's attributes, in the builder's environment.
SCRIPT = 'read line < $marker; echo "$line $(${bb}/bin/wc -c < $large)" > $out'
CENTRAL_PRIORITY = 10
FALLBACK_PRIORITY = 50


def with_priority(uri: str, priority: int) -> str:
    return f"{uri}{'&' if '?' in uri else '?'}priority={priority}"


def central_store(settings: Mapping[str, str]) -> str:
    return f"ssh-ng://nix@{settings['centralSsh']}?ssh-key={settings['clientKey']}"


async def substitute(cp: Machine, settings: Mapping[str, str], client: str, paths: tuple[str, ...]) -> str:
    """Realise *paths* in a fresh store at *client* by substitution alone: central first, the bucket second.

    Nix's stderr, which names the substituter each path came from.
    """
    substituters = with_priority(central_store(settings), CENTRAL_PRIORITY)
    if settings["fallbackStore"]:
        substituters += " " + with_priority(settings["fallbackStore"], FALLBACK_PRIORITY)
    public = (
        await cp.succeed(
            f"nix --extra-experimental-features nix-command key convert-secret-to-public < {settings['centralKey']}"
        )
    ).stdout.strip()
    ssh = "-o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null"
    command = (
        f"env {settings['fallbackEnvironment']} NIX_SSHOPTS={shlex.quote(ssh)} nix-store --store {shlex.quote(f'local?root={client}')}"
        f" --realise {' '.join(paths)} --max-jobs 0"
        f" --option substituters {shlex.quote(substituters)} --option trusted-public-keys {shlex.quote(public)}"
    )
    done = await cp.succeed(command, timeout=300)
    print(f"[test] substituted into {client}:\n{done.stderr}")
    return done.stderr


async def last_referenced(cp: Machine, settings: Mapping[str, str], path: str) -> int:
    """Central's `PynixdPathAccess` time for *path*, in seconds; 0 before the first."""
    query = f"SELECT lastReferencedAt FROM PynixdPathAccess WHERE path = '{path}'"
    done = await cp.succeed(f"sqlite3 -readonly {settings['centralDb']} {shlex.quote(query)}")
    return int(done.stdout.strip() or 0)


async def fallback(cp: Machine, settings: Mapping[str, str], out: str, large: str) -> None:
    """With central down, the bucket answers alone."""
    await cp.succeed("systemctl stop pynixd.service")
    try:
        log = await substitute(cp, settings, "/var/lib/client-fallback", (out, large))
        # Nix names a store by its URI without the parameters.
        uri = settings["fallbackStore"].split("?", 1)[0]
        assert f"from '{uri}" in log, log
        assert "from 'ssh-ng://" not in log, log
        size = (await cp.succeed(f"wc -c < /var/lib/client-fallback{large}")).stdout.strip()
        assert int(size) == LARGE_BYTES, size
        print("[test] with central down, the bucket served both paths")
    finally:
        await cp.succeed("systemctl start pynixd.service")
        await cp.wait_for_unit("pynixd.service")


async def test(vms: Machines) -> None:
    cp = vms.cp
    settings = vms.settings
    api = await cluster(vms)
    await cp.wait_for_unit("pynixd.service")

    # Root's `auto` store is the guest's own, so `--to daemon` names pynixd.
    await cp.succeed(f"nix copy --no-check-sigs --from local --to daemon {settings['busybox']}", timeout=300)
    await cp.succeed(f"echo '{TEXT}' > /tmp/marker; head -c {LARGE_BYTES} /dev/urandom > /tmp/large")
    marker = store_path(await as_tester(cp, "nix store add /tmp/marker"))
    large = store_path(await as_tester(cp, "nix store add /tmp/large", timeout=300))
    extra = f'marker = builtins.storePath "{marker}"; large = builtins.storePath "{large}";'
    expression = feature_expression(settings, "pod-central", SCRIPT, settings["podBuildFeature"], extra)
    drv = (await as_tester(cp, f"nix eval --impure --raw --expr {shlex.quote(f'({expression}).drvPath')}")).strip()
    out = store_path(
        await as_tester(
            cp,
            f"nix build --impure --max-jobs 0 --no-link --print-out-paths --expr {shlex.quote(expression)}",
            timeout=600,
        )
    )
    print(f"[test] built {out} on a build pod")
    journal = (await cp.succeed("journalctl --unit pynixd.service --output cat")).stdout
    assert any("build_pod_started" in line and drv in line for line in journal.splitlines()), f"no pod built {drv}"
    bucket = bool(settings["fallbackStore"])
    for path in (marker, large, out):
        on_disk = (await cp.execute(f"test -e {settings['centralRoot']}{path}")).returncode == 0
        assert on_disk != bucket, f"{path}: on central's disk {on_disk}, central keeps a bucket {bucket}"

    # The access time has a resolution of one second: a substitution in the same second would not move it.
    before = await last_referenced(cp, settings, out)
    await anyio.sleep(1.1)
    log = await substitute(cp, settings, "/var/lib/client-central", (out,))
    assert "from 'ssh-ng://" in log, log
    assert (await cp.succeed(f"cat /var/lib/client-central{out}")).stdout.strip() == f"{TEXT} {LARGE_BYTES}"

    async def touched() -> bool:
        return await last_referenced(cp, settings, out) > before

    # pynixd writes access times in batches, every few seconds.
    await until(touched, 30)
    print(f"[test] central recorded the access to {out}")

    if bucket:
        await fallback(cp, settings, out, large)

    with anyio.fail_after(60):
        async for pod in api.get(Pod, label_selector=BUILD_PODS):
            assert isinstance(pod, Pod), pod
            await pod.wait("delete")
    print("[test] the build pod ended, and central deleted it")
