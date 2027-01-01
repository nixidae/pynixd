"""Substitute the clang toolchain from a local HTTP binary cache: `curl`, `nix copy`, and pynixd with no daemon.

`vms.phase` picks the cache's compression. Each run fills an empty store of its own, and the report gives each
one's seconds and its speed in compressed and in NAR bytes. The numbers decide, not this script: it fails when a
substitution fails or leaves a path invalid.

Each run starts with nothing left to write and no file in memory, and the report says how long a ``sync`` takes after
it: a program that syncs nothing leaves that for later, and ``nix copy`` is one.
"""

from __future__ import annotations

import json
import time
from typing import TYPE_CHECKING, Final

if TYPE_CHECKING:
    from vivarium_runner import Machine, Machines

TIMEOUT: Final = 3600
DISK: Final = "/dev/disk/by-id/virtio-bench"
MOUNT: Final = "/mnt/bench"
PORTS: Final = {"zstd": 8091, "xz": 8092}
MB: Final = 1_000_000
MODES: Final = ("path", "background")
"""The values of a store's ``sync``: each path synced before its row, or one ``syncfs`` a minute."""
PUMPS: Final = 8
"""Clients that keep pynixd's event loop busy with IsValidPath and AddTempRoot while it substitutes."""


async def test(vms: Machines) -> None:
    vm = vms["machine"]
    if vms.phase == "setup":
        await _setup(vm, vms.settings)
        return
    if vms.phase in PORTS:
        await _phase(vm, vms.phase, vms.phase, vms.settings, pumps=0)
        return
    if vms.phase == "zstd-loaded":
        await _phase(vm, vms.phase, "zstd", vms.settings, pumps=PUMPS)
        return
    raise RuntimeError(f"no substitute-throughput phase {vms.phase!r}")


async def _setup(vm: Machine, settings: dict[str, object]) -> None:
    await vm.files.set_mode("/artifacts", 0o777)
    # The guest's pynixd is the development install, which imports from /work.
    await vm.files.remove("/work", recursive=True)
    await vm.files.copy(str(settings["src"]), "/work")
    await vm.succeed(f"mkfs.ext4 -q -F {DISK} && mkdir -p {MOUNT} /run/bench && mount {DISK} {MOUNT}")
    for compression, port in PORTS.items():
        await vm.succeed(
            f"systemd-run --unit cache-{compression} --setenv PATH=/run/current-system/sw/bin "
            f"python -m http.server --bind 127.0.0.1 --directory {settings[compression]} {port}"
        )
        await vm.net.wait_http(f"http://127.0.0.1:{port}/nix-cache-info", timeout=60)


def _pynixd_config(
    name: str, nix: str, mode: str
) -> dict[str, object]:  # pynixd's own JSON configuration, passed through untouched
    return {
        "stores": {
            "local": {
                "type": "local-socket",
                "store_path": f"{MOUNT}/pynixd-{name}",
                "nix_bin": f"{nix}/bin/nix",
                "monitor": False,
                "probe": False,
                "managed": True,
                "sync": mode,
            }
        },
        "ranking": {"min_free_bytes": 0},
        "unix_path": f"/run/bench/pynixd-{name}.sock",
        "ssh_port": None,
        "http_port": None,
    }


async def _phase(vm: Machine, name: str, compression: str, settings: dict[str, object], *, pumps: int) -> None:
    """*pumps* clients keep pynixd's loop busy while it substitutes; with none, `curl` and `nix copy` run first."""
    cache, nix, port = str(settings[compression]), str(settings["nix"]), PORTS[compression]
    url = f"http://127.0.0.1:{port}"
    paths = " ".join(str(path) for path in settings["paths"])  # type: ignore[attr-defined]  # a list in the settings
    file_bytes, nar_bytes, count = await _sizes(vm, cache)
    print(f"{name}: {count} paths, {file_bytes / MB:.0f} MB compressed, {nar_bytes / MB:.0f} MB as NARs")
    await _settle(vm)

    if not pumps:
        seconds = await _timed(vm, f"for f in {cache}/nar/*; do curl -sf -o /dev/null {url}/nar/$(basename $f); done")
        _report(name, "curl", seconds, file_bytes, nar_bytes)
        store = f"{MOUNT}/nix-{name}"
        seconds = await _timed(
            vm,
            f"{nix}/bin/nix copy --no-check-sigs --from {url} --to {store} {paths} 2> /artifacts/nix-copy-{name}.log",
        )
        _report(name, "nix copy", seconds, file_bytes, nar_bytes, await _settle(vm))

    for mode in MODES:
        seconds, cpu = await _pynixd(vm, f"{name}-{mode}", nix, url, paths, mode, pumps)
        how = f"pynixd, sync = {mode}, {cpu:.1f} s of CPU" + (f", {pumps} busy clients" if pumps else "")
        _report(name, how, seconds, file_bytes, nar_bytes, await _settle(vm))


async def _settle(vm: Machine) -> float:
    """Write everything to the disk, then forget the files in memory. Returns the seconds of the first."""
    seconds = await _timed(vm, "sync")
    await vm.memory.drop_caches()
    return seconds


async def _pynixd(vm: Machine, name: str, nix: str, url: str, paths: str, mode: str, pumps: int) -> tuple[float, float]:
    """The seconds that *paths* take into a new store of a pynixd of their own, and its seconds of CPU."""
    socket = f"/run/bench/pynixd-{name}.sock"
    config = json.dumps(_pynixd_config(name, nix, mode))
    await vm.files.make_directory(f"{MOUNT}/pynixd-{name}")
    await vm.files.write_text(f"/run/bench/pynixd-{name}.json", config)
    nix_config = f"substituters = {url}\\nrequire-sigs = false\\nexperimental-features = nix-command"
    await vm.succeed(
        f"systemd-run --unit bench-pynixd-{name} --setenv PATH=/run/current-system/sw/bin "
        f"--setenv PYNIXD_CONFIG=/run/bench/pynixd-{name}.json --setenv PYNIXD_LOG_LEVEL=INFO "
        f"--setenv NIX_CONFIG=\"$(printf '{nix_config}')\" /run/current-system/sw/bin/pynixd daemon"
    )
    await vm.wait_until_succeeds(f"nix store info --store unix://{socket}", timeout=60)
    for pump in range(pumps):
        await vm.succeed(
            f"systemd-run --unit pump-{name}-{pump} --setenv PATH=/run/current-system/sw/bin "
            f"--working-directory /work python tests/benchmark/op_pump.py 100000000 {socket}"
        )
    try:
        seconds = await _timed(
            vm,
            f"{nix}/bin/nix-store --store unix://{socket} --realise {paths} > /artifacts/pynixd-realise-{name}.log 2>&1",
        )
        shown = await vm.succeed(f"systemctl show --property CPUUsageNSec --value bench-pynixd-{name}")
        cpu = int(shown.stdout) / 1_000_000_000
        await vm.succeed(f"{nix}/bin/nix path-info --store unix://{socket} --recursive {paths} > /dev/null")
    finally:
        for pump in range(pumps):
            await vm.units.stop(f"pump-{name}-{pump}", wait=120)
        await vm.execute(f"journalctl --unit bench-pynixd-{name} --output cat > /artifacts/pynixd-{name}.log")
        await vm.units.stop(f"bench-pynixd-{name}", wait=120)
    return seconds, cpu


async def _sizes(vm: Machine, cache: str) -> tuple[int, int, int]:
    """The compressed and the NAR bytes of every path the cache holds, and how many paths."""
    text = (await vm.succeed(f"cat {cache}/*.narinfo")).stdout
    file_bytes = sum(int(line.split()[1]) for line in text.splitlines() if line.startswith("FileSize:"))
    nar_bytes = sum(int(line.split()[1]) for line in text.splitlines() if line.startswith("NarSize:"))
    count = sum(1 for line in text.splitlines() if line.startswith("StorePath:"))
    return file_bytes, nar_bytes, count


async def _timed(vm: Machine, command: str) -> float:
    started = time.monotonic()
    await vm.succeed(command, timeout=TIMEOUT)
    return time.monotonic() - started


def _report(
    compression: str, how: str, seconds: float, file_bytes: int, nar_bytes: int, left: float | None = None
) -> None:
    print(
        f"{compression}, {how}: {seconds:.1f} s, {file_bytes / MB / seconds:.1f} MB/s compressed, "
        f"{nar_bytes / MB / seconds:.1f} MB/s as NARs" + ("" if left is None else f", {left:.1f} s left to write")
    )
