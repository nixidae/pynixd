"""Central's local store is a bucket on RustFS, and a build pod builds from inputs only the bucket holds.

sg1's mode (nixidae/nixidae#1908): Rook's Ceph RGW in production, RustFS here. Central holds no file of any
path, so the pod's inputs come from the bucket's NAR objects through central, and the pod's output goes back
into the bucket. One input is larger than the bucket's multipart part, so pynixd sends it in parts.

The checks read the bucket through Nix's own `s3://` client, not through pynixd.
"""

from __future__ import annotations

import shlex
from typing import TYPE_CHECKING

import anyio
from cloud_helpers import feature_expression
from daemon_helpers import as_tester, store_path
from k8s_api import BUILD_PODS, cluster
from kr8s.asyncio.objects import Pod

if TYPE_CHECKING:
    from collections.abc import Mapping

    from vivarium_runner import Machine, Machines

LARGE_BYTES = 12 * 1024 * 1024
"""Over two of the bucket's 5 MiB parts (`multipart_chunk_size`), and random, so compression keeps it there."""
# `$marker` and `$large` are the derivation's attributes, in the builder's environment.
SCRIPT = 'read line < $marker; echo "$line $(${bb}/bin/wc -c < $large)" > $out'


def s3_store(settings: Mapping[str, str]) -> str:
    return f"s3://{settings['s3Bucket']}?endpoint={settings['s3Endpoint']}&region={settings['s3Region']}"


async def from_bucket(cp: Machine, settings: Mapping[str, str], command: str) -> str:
    """*command*, a Nix command line, run as root against the bucket with RustFS's keys."""
    keys = "$(systemctl show pynixd.service --property Environment --value)"
    store = shlex.quote(s3_store(settings))
    return (
        await cp.succeed(f"env {keys} nix --extra-experimental-features nix-command --store {store} {command}")
    ).stdout


async def test(vms: Machines) -> None:
    cp = vms.cp
    settings = vms.settings
    api = await cluster(vms)
    await cp.wait_for_unit("pynixd.service")

    # Root's `auto` store is the guest's own, so `--to daemon` names pynixd.
    await cp.succeed(f"nix copy --no-check-sigs --from local --to daemon {settings['busybox']}", timeout=300)
    await cp.succeed(
        f"echo 'only the bucket holds this' > /tmp/marker; head -c {LARGE_BYTES} /dev/urandom > /tmp/large"
    )
    marker = store_path(await as_tester(cp, "nix store add /tmp/marker"))
    large = store_path(await as_tester(cp, "nix store add /tmp/large", timeout=300))
    inputs = (settings["busybox"], marker, large)
    extra = f'marker = builtins.storePath "{marker}"; large = builtins.storePath "{large}";'
    expression = feature_expression(settings, "pod-bucket", SCRIPT, settings["podBuildFeature"], extra)
    drv = (await as_tester(cp, f"nix eval --impure --raw --expr {shlex.quote(f'({expression}).drvPath')}")).strip()
    out = store_path(
        await as_tester(
            cp,
            f"nix build --impure --max-jobs 0 --no-link --print-out-paths --expr {shlex.quote(expression)}",
            timeout=600,
        )
    )
    print(f"[test] built {out} on a build pod")

    # Not through the daemon: Nix's daemon client reads a path's files from this machine's disk.
    built = await from_bucket(cp, settings, f"store cat {out}")
    assert built.strip() == f"only the bucket holds this {LARGE_BYTES}", built
    for path in (marker, large, out):
        assert (await cp.execute(f"test -e {path}")).returncode != 0, f"{path} is on central's disk"
    held = await from_bucket(cp, settings, f"path-info {settings['busybox']} {marker} {large} {out}")
    print(f"[test] the bucket holds:\n{held}")
    assert set(held.split()) == {*inputs, out}, held
    size = await from_bucket(cp, settings, f"store cat {large} | wc -c")
    assert int(size) == LARGE_BYTES, size
    journal = (await cp.succeed("journalctl --unit pynixd.service --output cat")).stdout
    assert any("build_pod_started" in line and drv in line for line in journal.splitlines()), f"no pod built {drv}"

    with anyio.fail_after(60):
        async for pod in api.get(Pod, label_selector=BUILD_PODS):
            assert isinstance(pod, Pod), pod
            await pod.wait("delete")
    print("[test] the build pod ended, and central deleted it")
