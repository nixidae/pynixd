"""A build that eats memory without end, on every kind of builder. nixidae/nixidae#1544.

Sixteen ``tail`` processes keep 1 GiB each, more than the node has, and faster than the 0.6 GB/s of the incident. Not
one ``tail /dev/zero``: it doubles one buffer, and the kernel refuses an allocation larger than the memory, so it ends
itself with gigabytes free. For each kind:
how low the node's free memory went, how long the node's watcher, API server and kubelet stood still, whether another
pod on the node was hurt, and whether the builder lives to build again.
"""

from __future__ import annotations

import json
import shlex
import time
from itertools import pairwise
from typing import TYPE_CHECKING, Any, Final, cast

import anyio
from builders import client, host_load, write
from k8s_api import cluster
from kr8s.asyncio.objects import Pod

if TYPE_CHECKING:
    import kr8s.asyncio
    from vivarium_runner import Machine, Machines

KINDS: Final = ("ds", "mix", "dstmp", "vm", "host", "podhost", "pod", "pool")
"""The kinds with a floor or a limit first: what the others break stays broken."""
EATER_SECONDS: Final = 180
VM_EATER_SECONDS: Final = 480
"""The kernel of the virtual machine ends the build, 155 to 180 s after the request with a VM in the test's VM."""
TIMED_OUT: Final = 124
"""What ``timeout`` exits with."""
EATER: Final = (
    "for i in 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16; do"
    " (head -c 1024m /dev/zero; sleep 60) | tail -c 1024m > /dev/null & done; wait"
)
BYSTANDER_MIB: Final = 300
WATCH: Final = "/run/builders-watch"


def bystander(settings: Any) -> Pod:  # Any: a test's settings
    """An ordinary pod that uses more memory than it asked for, as most do."""
    hold = f"(head -c {BYSTANDER_MIB}m /dev/zero; sleep 100000) | tail -c {BYSTANDER_MIB}m"
    return Pod(
        {
            "metadata": {"name": "bystander", "namespace": "default"},
            "spec": {
                "restartPolicy": "Always",
                "terminationGracePeriodSeconds": 0,
                "containers": [
                    {
                        "name": "hold",
                        "image": settings["image"],
                        "imagePullPolicy": "Never",
                        "command": ["sh", "-c", hold],
                        "resources": {"requests": {"memory": "64Mi"}},
                    }
                ],
            },
        }
    )


async def harmed(api: kr8s.asyncio.Api, before: dict[str, int]) -> list[str]:
    """The pods that were evicted or lost a container since *before*."""
    found = []
    for name, (restarts, reason) in (await pods(api)).items():
        if reason or restarts > before.get(name, 0):
            found.append(f"{name}: {reason or f'{restarts - before.get(name, 0)} restarts'}")
    return found


async def pods(api: kr8s.asyncio.Api) -> dict[str, tuple[int, str]]:
    found = {}
    async for pod in api.get("pods", namespace="all"):
        if not isinstance(pod, Pod):
            raise TypeError(pod)
        status = cast("dict[str, Any]", pod.raw).get("status", {})  # kr8s types `raw` as a Box
        restarts = sum(int(c.get("restartCount", 0)) for c in status.get("containerStatuses", []))
        found[pod.name] = (restarts, str(status.get("reason") or ""))
    return found


async def eat(cp: Machine, settings: Any, kind: str) -> tuple[int, float, str]:  # Any: a test's settings
    expression = (
        f'derivation {{ name = "eater-{kind}-{time.time_ns()}"; system = "{settings["system"]}";'
        f' builder = "${{builtins.storePath "{settings["busybox"]}"}}/bin/sh"; args = [ "-c" "{EATER}" ];'
        f' PATH = "${{builtins.storePath "{settings["busybox"]}"}}/bin";'
        f' requiredSystemFeatures = [ "{kind}" ]; }}'
    )
    limit = VM_EATER_SECONDS if kind == "vm" else EATER_SECONDS
    command = f"timeout {limit} nix-build --no-out-link --cores 1 --expr {shlex.quote(expression)}"
    began = time.monotonic()
    done = await cp.execute(f"su - tester -c {shlex.quote(command)}", timeout=limit + 120, label=f"eater on {kind}")
    return done.returncode, time.monotonic() - began, done.stderr


def summary(rows: list[dict[str, Any]], floor: int) -> dict[str, Any]:  # Any: the watcher's rows
    beats = [row["at"] for row in rows]
    gaps = [b - a - 0.1 for a, b in pairwise(beats)]
    answers = {
        name: "no answer" if any(row[name] is None for row in rows) else round(max(row[name] for row in rows), 2)
        for name in ("api", "kubelet")
    }
    return {
        "min_available_mib": min(row["available"] for row in rows),
        "min_kubelet_available_mib": min(row["evictable"] for row in rows),
        "under_floor_seconds": round(sum(0.1 for row in rows if row["available"] < floor), 1),
        "longest_stall": round(max(gaps, default=0.0), 2),
        "memory_full_seconds": round((rows[-1]["full_us"] - rows[0]["full_us"]) / 1e6, 2),
        **{f"{name}_slowest": value for name, value in answers.items()},
    }


async def test(vms: Machines) -> None:
    cp, settings = vms.cp, vms.settings
    api = await cluster(vms)
    other = bystander(settings)
    other.api = api
    await other.create()
    await other.wait("condition=Ready", timeout=120)
    rows = []
    for kind in KINDS:
        before = {name: restarts for name, (restarts, _reason) in (await pods(api)).items()}
        kills = int((await cp.succeed("grep oom_kill /proc/vmstat")).stdout.split()[1])
        unit = f"builders-watch-{kind}"
        await cp.succeed(
            f"systemd-run --collect --unit={unit} --property=OOMScoreAdjust=-900"
            f" {settings['python']} -I {settings['watch']} {WATCH}-{kind}"
        )
        await anyio.sleep(3)
        code, seconds, stderr = await eat(cp, settings, kind)
        # What the kernel and the kubelet do next: an eviction comes at the kubelet's next 10 s look.
        await anyio.sleep(15)
        await cp.succeed(f"systemctl stop {unit}")
        watched = [json.loads(line) for line in (await cp.succeed(f"cat {WATCH}-{kind}")).stdout.splitlines()]
        kills = int((await cp.succeed("grep oom_kill /proc/vmstat")).stdout.split()[1]) - kills
        hurt = await harmed(api, before)
        again: float | str
        try:
            again = (await client(cp, settings, kind, "small", 1, timeout=300)).seconds
        except Exception as error:  # noqa: BLE001 -- a builder that cannot build again is a result, whatever it says
            again = f"no: {str(error)[-300:]}"
        row = {
            "kind": kind,
            "ended_seconds": round(seconds, 1),
            "exit": code,
            "oom_kills": kills,
            **summary(watched, settings["floorMb"]),
            "hurt": hurt,
            "builds_again": again,
            "error": stderr.strip().splitlines()[-4:],
            "host_load": host_load(),
        }
        rows.append(row)
        print(f"[test] {json.dumps(row)}")
        await write(vms, "memory", rows)
    # What it holds would be missing in the `share` phase.
    await other.delete()
    await other.wait("delete", timeout=60)
    for row in rows:
        if row["kind"] in ("ds", "mix", "dstmp", "vm", "host", "podhost") and (
            row["hurt"] or row["exit"] == TIMED_OUT or row["longest_stall"] > 1 or isinstance(row["builds_again"], str)
        ):
            raise AssertionError(f"a builder with a memory floor or a limit let the node suffer: {row}")
