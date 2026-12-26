"""Run `reapi_replay.py` on the controller, whose builds run on the builder. The numbers decide, not this script.

`solo` is the control: the builder's own REAPI server, over a store of its own. The other arms register the builder
with `slots` build slots, behind a link with `delay_ms` each way, and replay with the storms' jobs in flight.
"""

from __future__ import annotations

import dataclasses
import json
from typing import TYPE_CHECKING, Any, Final

from vivarium_runner import FileKind

if TYPE_CHECKING:
    from vivarium_runner import Machine, Machines

DISK: Final = "/dev/disk/by-id/virtio-bench"
MOUNT: Final = "/mnt/bench"
REGISTERED: Final = "reverse_store_added"
DATABASE: Final = f"{MOUNT}/pynixd/nix/var/nix/db/db.sqlite"


@dataclasses.dataclass(frozen=True, slots=True)
class Arm:
    """One setting of the builder and its link, and the storms run against it."""

    name: str
    slots: int
    delay_ms: int
    storms: tuple[str, ...]


ARMS: Final = (
    Arm("slots8", 8, 0, ("ship:1", "null-cold:16", "null:16", "compile:8", "compile:16")),
    Arm("slots16", 16, 0, ("null:32", "compile:16", "compile:32")),
    Arm("slots8-rtt10", 8, 5, ("null:16", "compile:16")),
    Arm("slots16-rtt10", 16, 5, ("null:32", "compile:32")),
    Arm("slots32-rtt10", 32, 5, ("null:64", "compile:64")),
)


PROFILERS: Final = {
    "gil": "py-spy record --pid {pid} --nonblocking --gil --rate 250 --duration 20 --format raw --output {out}",
    "cpu": "py-spy record --pid {pid} --nonblocking --rate 250 --duration 20 --format raw --output {out}",
    "syscalls": "perf trace --summary --pid {pid} --output {out} sleep 20",
}


async def test(vms: Machines) -> None:
    controller, builder = vms["controller"], vms["builder"]
    settings = vms.settings
    for vm in (controller, builder):
        await vm.files.set_mode("/artifacts", 0o777)
        await vm.succeed(f"mkfs.ext4 -q -F {DISK} && mkdir -p {MOUNT} /run/bench && mount {DISK} {MOUNT}")
        for name in ("pynixd", "solo"):
            await vm.files.make_directory(f"{MOUNT}/{name}")
        await vm.succeed("modprobe sch_netem || true")
        await vm.succeed(
            f"systemd-run --unit bench-sample --property StandardOutput=file:/artifacts/samples.jsonl "
            f"{settings['python']} {settings['src']}/tests/benchmark/machine_sample.py {await _link(vm)}"
        )
    if not settings["profile"]:
        await _solo(builder, settings)

    await _start(controller, "controller", _controller(settings), jobs=8)
    await controller.files.wait("/run/bench/reapi.sock", FileKind.SOCKET, timeout=60)
    await controller.succeed(
        f"nix copy --no-check-sigs --to unix:///run/bench/pynixd.sock {settings['runner']} {settings['toolchain']}",
        timeout=900,
    )
    for arm in ARMS[:1] if settings["profile"] else ARMS:
        await builder.execute("systemctl stop bench-builder; systemctl reset-failed bench-builder")
        for vm in (controller, builder):
            await vm.execute(f"tc qdisc del dev {await _link(vm)} root")
            if arm.delay_ms:
                await vm.succeed(f"tc qdisc add dev {await _link(vm)} root netem delay {arm.delay_ms}ms limit 100000")
        await _start(builder, "builder", _builder(settings, arm.slots), jobs=arm.slots)
        wanted = ARMS.index(arm) + 1

        async def registered(wanted: int = wanted) -> bool | None:
            return True if len(await controller.units.messages("bench-controller", REGISTERED)) >= wanted else None

        await controller.until(f"registration {wanted} of the builder", registered, 120)
        await _replay(
            controller,
            settings,
            socket="/run/bench/reapi.sock",
            arm=arm.name,
            storms=arm.storms,
            extra=f"--observations {DATABASE}",
        )
    if settings["profile"]:
        await _profiled(controller, builder, settings)
    for vm, units in ((controller, ("controller",)), (builder, ("builder",))):
        for unit in units:
            await vm.execute(f"journalctl --unit bench-{unit} --output cat > /artifacts/{unit}.log")


async def _profiled(controller: Machine, builder: Machine, settings: dict[str, Any]) -> None:
    await builder.files.make_directory("/artifacts/profile")
    await controller.files.make_directory("/artifacts/profile")
    for name, command in PROFILERS.items():
        for vm, unit in ((controller, "controller"), (builder, "builder")):
            pid = (await vm.units.info(f"bench-{unit}"))["MainPID"]
            profiler = command.format(pid=pid, out=f"/artifacts/profile/{name}")
            await vm.succeed(f"systemd-run --unit profile-{name} --setenv PATH=/run/current-system/sw/bin {profiler}")
        await _replay(
            controller,
            settings,
            socket="/run/bench/reapi.sock",
            arm=f"profile-{name}",
            storms=("null:16",),
            extra=f"--observations {DATABASE}",
        )
        for vm in (controller, builder):
            await vm.units.wait_ended(f"profile-{name}", timeout=60)


async def _link(vm: Machine) -> str:
    return next(
        device["name"]
        for device in await vm.net.devices()
        if any(one["address"].startswith("10.44.2.") for one in device["addresses"])
    )


async def _solo(vm: Machine, settings: dict[str, Any]) -> None:
    config = _config(settings, store="solo")
    config["reapi"] = _reapi(settings, "/run/bench/reapi-solo.sock")
    await _start(vm, "solo", config, jobs=8)
    await vm.files.wait("/run/bench/reapi-solo.sock", FileKind.SOCKET, timeout=60)
    await vm.succeed(
        f"nix copy --no-check-sigs --to unix:///run/bench/pynixd.sock {settings['runner']} {settings['toolchain']}",
        timeout=900,
    )
    await _replay(
        vm,
        settings,
        socket="/run/bench/reapi-solo.sock",
        arm="solo",
        storms=("null-cold:8", "null:8", "compile:8", "compile:16"),
        extra="",
    )
    await vm.units.stop("bench-solo", wait=120)
    await vm.execute("journalctl --unit bench-solo --output cat > /artifacts/solo.log")


async def _replay(
    vm: Machine, settings: dict[str, Any], *, socket: str, arm: str, storms: tuple[str, ...], extra: str
) -> None:
    flags = " ".join(f"--storm {storm}" for storm in storms)
    rc = (
        await vm.execute(
            f"{settings['python']} {settings['src']}/tests/benchmark/reapi_replay.py {socket} {settings['record']} "
            f"--jobs 8 --true {settings['true']} --salt {arm} {flags} {extra} "
            f"> /artifacts/{arm}.jsonl 2> /artifacts/{arm}.log",
            timeout=3600,
            label=arm,
        )
    ).returncode
    print(f"{arm}:\n{(await vm.files.read_text(f'/artifacts/{arm}.jsonl')).rstrip('\n')}")
    if rc != 0:
        raise RuntimeError("\n".join((await vm.files.read_text(f"/artifacts/{arm}.log")).splitlines()[-60:]))


def _config(settings: dict[str, Any], *, store: str) -> dict[str, Any]:  # pynixd's own JSON, passed through untouched
    return {
        "stores": {
            "local": {
                "type": "local-socket",
                "store_path": f"{MOUNT}/{store}",
                "nix_bin": f"{settings['nix']}/bin/nix",
                "monitor": False,
                "probe": False,
                "managed": True,
            }
        },
        "ranking": {"min_free_bytes": 0, "min_schedule_score": -1.0e9},
        "unix_path": "/run/bench/pynixd.sock",
        "ssh_port": None,
        "http_port": None,
    }


def _reapi(settings: dict[str, Any], socket: str) -> dict[str, str]:
    return {
        "path": socket,
        "runner": f"{settings['runner']}/bin/pynixd-reapi-runner",
    }


def _controller(settings: dict[str, Any]) -> dict[str, Any]:
    config = _config(settings, store="pynixd")
    config["stores"]["local"]["no_schedule"] = True
    config["reapi"] = _reapi(settings, "/run/bench/reapi.sock")
    config["reverse_acceptor"] = {
        "enabled": True,
        "port": 2235,
        "authorized_builder_keys": [f"{settings['builderKey']}.pub"],
    }
    return config


def _builder(settings: dict[str, Any], slots: int) -> dict[str, Any]:
    config = _config(settings, store="pynixd")
    config["reverse_initiator"] = {
        "enabled": True,
        "acceptor_host": "10.44.2.1",
        "store_id": "builder",
        "server_host_key_paths": [settings["builderKey"]],
        "systems": ["x86_64-linux"],
        "nix_bin": f"{settings['nix']}/bin/nix",
        "max_jobs": slots,
        "reconnect_max_delay": 2.0,
    }
    return config


async def _start(vm: Machine, unit: str, config: dict[str, Any], *, jobs: int) -> None:
    await vm.files.remove("/run/bench/pynixd.sock")
    await vm.files.write_text(f"/run/bench/{unit}.json", json.dumps(config))
    await vm.succeed(
        f"systemd-run --unit bench-{unit} --setenv PATH=/run/current-system/sw/bin "
        f"--setenv NIX_CONFIG='max-jobs = {jobs}' "
        f"--setenv PYNIXD_CONFIG=/run/bench/{unit}.json --setenv PYNIXD_LOG_LEVEL=INFO "
        "/run/current-system/sw/bin/pynixd daemon"
    )
