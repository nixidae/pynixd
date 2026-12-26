"""Run `reapi_replay.py` in the guest, against pynixd with no Nix daemon under it. The numbers decide, not this script."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, Final

from vivarium_runner import FileKind

if TYPE_CHECKING:
    from vivarium_runner import Machine, Machines

DISK: Final = "/dev/disk/by-id/virtio-bench"
MOUNT: Final = "/mnt/bench"


async def test(vms: Machines) -> None:
    vm = vms["machine"]
    settings = vms.settings
    cores = int((await vm.succeed("nproc")).stdout)
    await _daemon(vm, nix=settings["nix"], runner=settings["runner"], toolchain=settings["toolchain"], jobs=cores)
    storms = " ".join(f"--storm {storm}" for storm in settings["storms"].split())
    rc = (
        await vm.execute(
            f"{settings['python']} {settings['src']}/tests/benchmark/reapi_replay.py /run/bench/reapi.sock "
            f"{settings['record']} --jobs {cores} --true {settings['true']} {storms} "
            "> /artifacts/reapi.jsonl 2> /artifacts/reapi.log",
            timeout=3600,
            label="replay",
        )
    ).returncode
    await vm.execute("journalctl --unit bench-pynixd --output cat > /artifacts/pynixd.log")
    print((await vm.files.read_text("/artifacts/reapi.jsonl")).rstrip("\n"))
    if rc != 0:
        raise RuntimeError("\n".join((await vm.files.read_text("/artifacts/reapi.log")).splitlines()[-60:]))


async def _daemon(vm: Machine, *, nix: str, runner: str, toolchain: str, jobs: int) -> None:
    await vm.files.set_mode("/artifacts", 0o777)
    await vm.succeed(f"mkfs.ext4 -q -F {DISK} && mkdir -p {MOUNT} /run/bench && mount {DISK} {MOUNT}")
    await vm.files.make_directory(f"{MOUNT}/pynixd")
    config = json.dumps(
        {
            "stores": {
                "local": {
                    "type": "local-socket",
                    "store_path": f"{MOUNT}/pynixd",
                    "nix_bin": f"{nix}/bin/nix",
                    "monitor": False,
                    "probe": False,
                    "managed": True,
                }
            },
            "ranking": {"min_free_bytes": 0},
            "unix_path": "/run/bench/pynixd.sock",
            "ssh_port": None,
            "http_port": None,
            "reapi": {
                "path": "/run/bench/reapi.sock",
                "runner": f"{runner}/bin/pynixd-reapi-runner",
            },
        }
    )
    await vm.files.write_text("/run/bench/pynixd.json", config)
    # `--max-jobs` through the configuration: an action's build carries no client options.
    await vm.succeed(
        "systemd-run --unit bench-pynixd --setenv PATH=/run/current-system/sw/bin "
        f"--setenv NIX_CONFIG='max-jobs = {jobs}' "
        "--setenv PYNIXD_CONFIG=/run/bench/pynixd.json --setenv PYNIXD_LOG_LEVEL=INFO "
        "/run/current-system/sw/bin/pynixd daemon"
    )
    await vm.files.wait("/run/bench/reapi.sock", FileKind.SOCKET, timeout=60)
    await vm.succeed(f"nix copy --no-check-sigs --to unix:///run/bench/pynixd.sock {runner} {toolchain}", timeout=900)
