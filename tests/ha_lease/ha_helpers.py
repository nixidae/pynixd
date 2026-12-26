"""What the ha-lease phases share: which instance holds the lease, a path added through it, and the fence knobs."""

from __future__ import annotations

import json
import shlex
from http import HTTPStatus
from typing import TYPE_CHECKING

from cloud_helpers import until
from daemon_helpers import PYNIXD, restart_to_new_process
from vivarium_runner import MachineError

if TYPE_CHECKING:
    from collections.abc import Callable

    from vivarium_runner import Machine, Machines

NODES = ("a", "b")
STANDBY_START = 120
"""Seconds a restarted instance may take to answer its probes: a loaded host starts Python slowly."""
KNOB_CONFIG = "/run/pynixd-knob.json"
KNOB_DROPIN = "/run/systemd/system/pynixd.service.d/knob.conf"


def port(vms: Machines) -> int:
    return int(vms.settings["httpPort"])


def lease_settings(vms: Machines) -> dict[str, float]:
    return {key: float(value) for key, value in vms.settings["lease"].items()}


def takeover_bound(vms: Machines) -> float:
    """A hard failure's takeover: ``ttl`` plus ``grace``, plus a store open and a readiness poll."""
    lease = lease_settings(vms)
    return lease["ttl"] + lease["grace"] + 30


async def probe(vm: Machine, vms: Machines, path: str) -> int:
    """The HTTP status of *path* on *vm*'s pynixd, 0 when nothing answers."""
    try:
        return (await vm.net.http(f"http://127.0.0.1:{port(vms)}{path}", timeout=2))["status"]
    except MachineError:
        return 0


async def ready(vm: Machine, vms: Machines) -> bool:
    return await probe(vm, vms, "/readyz") == 200


async def holder(vms: Machines, timeout: float) -> tuple[Machine, Machine]:
    """The instance that holds the lease and the other, once exactly one is ready."""
    found: list[Machine] = []

    async def one_ready() -> bool:
        found[:] = [vm for vm in (vms[name] for name in NODES) if await ready(vm, vms)]
        return len(found) == 1

    await until(one_ready, timeout)
    (active,) = found
    other = next(vms[name] for name in NODES if vms[name] is not active)
    return active, other


async def pair(vms: Machines) -> tuple[Machine, Machine]:
    """The holder and the standby, once the standby waits for the lease.

    :func:`holder` alone says nothing of the other instance, and a phase may leave it starting. A takeover timed from
    there times a process start: 18.6 s for a released lease on a loaded host.
    """
    active, standby = await holder(vms, takeover_bound(vms))

    async def waits() -> bool:
        return await probe(standby, vms, "/healthz") == HTTPStatus.OK

    await until(waits, STANDBY_START)
    return active, standby


async def add_text(vm: Machine, name: str) -> str:
    """A text file added through *vm*'s pynixd; its store path."""
    result = await vm.succeed(
        f"echo {shlex.quote(name)} > /tmp/{name} && nix store add-file --store daemon /tmp/{name}", timeout=60
    )
    return result.stdout.strip()


async def reads(vm: Machine, vms: Machines, path: str, name: str) -> bool:
    """Whether *vm*'s pynixd serves *path*'s NAR, from the bucket, over its HTTP cache.

    Not ``nix store cat`` or ``dump-path`` with ``--store daemon``: the client takes that store for a local
    file system store and opens the file on this guest's disk, where a bucket store keeps none.
    """
    base = f"http://127.0.0.1:{port(vms)}"
    hash_part = path.removeprefix("/nix/store/")[:32]
    try:
        narinfo = await vm.net.http(f"{base}/{hash_part}.narinfo", timeout=30)
        lines = narinfo["body"].decode(errors="replace").splitlines()
        url = next((line.split(": ", 1)[1] for line in lines if line.startswith("URL: ")), None)
        if narinfo["status"] != HTTPStatus.OK or url is None:
            return False
        nar = await vm.net.http(f"{base}/{url}", timeout=30)
    except MachineError:
        return False
    return nar["status"] == HTTPStatus.OK and nar["body"].count(name.encode()) == 1


async def valid(vm: Machine, path: str) -> bool:
    return (await vm.execute(f"nix path-info --store daemon {path}", timeout=30)).returncode == 0


async def exited_with(vm: Machine, status: int) -> bool:
    """Whether pynixd's journal shows an exit with *status* (``status=75/n/a`` in systemd's words)."""
    return bool(await vm.units.messages(PYNIXD, f"status={status}/"))


async def set_lease(vm: Machine, edit: Callable[[dict[str, object]], None]) -> None:
    """The pynixd of *vm* runs at its next start with its lease settings changed by *edit*."""
    # dict[str, object]: the lease block of pynixd's own JSON, read and written back whole.
    config = json.loads(await vm.files.read_bytes("/etc/pynixd/pynixd.json"))
    edit(config["stores"]["local"]["postgres"]["lease"])
    await vm.files.write_bytes(KNOB_CONFIG, json.dumps(config).encode())
    await vm.files.write_bytes(KNOB_DROPIN, f"[Service]\nEnvironment=PYNIXD_CONFIG={KNOB_CONFIG}\n".encode())
    await vm.units.daemon_reload()


async def set_knobs(vm: Machine, **lease: bool) -> None:
    """The pynixd of *vm* runs at its next start with the fence knobs *lease* (``local_deadline``, ``fence_database``)."""
    await set_lease(vm, lambda block: block.update(lease))


async def default_periods(vm: Machine) -> None:
    """The pynixd of *vm* runs at its next start with pynixd's own lease periods, not the test's short ones."""

    def drop(block: dict[str, object]) -> None:
        for key in ("ttl", "renew", "grace", "bucket_seconds"):
            block.pop(key, None)

    await set_lease(vm, drop)


async def clear_knobs(vm: Machine) -> None:
    for path in (KNOB_DROPIN, KNOB_CONFIG):
        await vm.files.remove(path)
    await vm.units.daemon_reload()


async def reset(vms: Machines) -> None:
    """Both instances without knobs again, one holder: a phase that set knobs leaves no instance that runs them."""
    for name in NODES:
        await clear_knobs(vms[name])
        await restart_to_new_process(vms[name])
    await holder(vms, takeover_bound(vms))
