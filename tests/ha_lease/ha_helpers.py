"""What the ha-lease phases share: which instance holds the lease, a path added through it, and the fence knobs."""

from __future__ import annotations

import json
import shlex
from typing import TYPE_CHECKING

from cloud_helpers import until

if TYPE_CHECKING:
    from collections.abc import Callable

    from vivarium_runner import Machine, Machines

NODES = ("a", "b")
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
    result = await vm.execute(
        f"curl -s -o /dev/null -w '%{{http_code}}' --max-time 2 http://127.0.0.1:{port(vms)}{path}"
    )
    return int(result.stdout.strip() or 0)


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
    narinfo = await vm.execute(f"curl -fs {base}/{hash_part}.narinfo", timeout=30)
    url = next((line.split(": ", 1)[1] for line in narinfo.stdout.splitlines() if line.startswith("URL: ")), None)
    if narinfo.returncode != 0 or url is None:
        return False
    nar = await vm.execute(f"curl -fs {base}/{url} | grep -ac {shlex.quote(name)}", timeout=30)
    return nar.returncode == 0 and nar.stdout.strip() == "1"


async def valid(vm: Machine, path: str) -> bool:
    return (await vm.execute(f"nix path-info --store daemon {path}", timeout=30)).returncode == 0


async def exited_with(vm: Machine, status: int) -> bool:
    """Whether pynixd's journal shows an exit with *status* (``status=75/n/a`` in systemd's words)."""
    result = await vm.execute(f"journalctl -u pynixd.service --no-pager -o cat | grep -c 'status={status}/'")
    return int(result.stdout.strip() or 0) > 0


async def set_lease(vm: Machine, edit: Callable[[dict[str, object]], None]) -> None:
    """The pynixd of *vm* runs at its next start with its lease settings changed by *edit*."""
    # dict[str, object]: the lease block of pynixd's own JSON, read and written back whole.
    config = json.loads((await vm.succeed("cat /etc/pynixd/pynixd.json")).stdout)
    edit(config["stores"]["local"]["postgres"]["lease"])
    await vm.succeed(f"cat > {KNOB_CONFIG} <<'EOF'\n{json.dumps(config)}\nEOF")
    await vm.succeed(
        f"mkdir -p {KNOB_DROPIN.rsplit('/', 1)[0]} && "
        f"printf '[Service]\\nEnvironment=PYNIXD_CONFIG={KNOB_CONFIG}\\n' > {KNOB_DROPIN} && systemctl daemon-reload"
    )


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
    await vm.succeed(f"rm -f {KNOB_DROPIN} {KNOB_CONFIG} && systemctl daemon-reload")


async def reset(vms: Machines) -> None:
    """Both instances without knobs again, one holder: a phase that set knobs leaves no instance that runs them."""
    for name in NODES:
        await clear_knobs(vms[name])
        await vms[name].succeed("systemctl restart --no-block pynixd.service")
    await holder(vms, takeover_bound(vms))
