"""How much of the node builds use, and what the node's other pods notice. nixidae/nixidae#1544.

One ordinary pod asks for 64 MiB and uses 2 GiB in waves, and reads one file from the page cache again and again. Beside
it, more builds want memory than the node has. Good is: the builds use what the pod leaves, give it back when the pod
grows, and the pod's growth takes as long as with no build. The reads show what the builds take of the page cache, which
is theirs to take: only memory that a pod cannot get back counts.
"""

from __future__ import annotations

import json
import re
import shlex
import time
from typing import TYPE_CHECKING, Any, Final

import anyio
from builders import host_load, median, percentile, write
from k8s_api import cluster
from kr8s.asyncio.objects import Pod
from memory import harmed, pods, summary

if TYPE_CHECKING:
    from collections.abc import Sequence

    import kr8s.asyncio
    from vivarium_runner import Machine, Machines

KINDS: Final = ("", "ds", "podhost", "pod", "node")
"""No build first. ``node`` last: it has no floor, and what it breaks stays broken."""
BUILDS: Final = 24
"""Of 1 GiB for 15 s each, on a node of 7 GiB."""
BUILD_SECONDS: Final = 1800
"""Beside the pod at its largest, the floor leaves room for one build. One after the other they take about 40 s each."""
ALONE_SECONDS: Final = 90
MOST_SLOWER: Final = 3
"""The neighbour's growth beside builds against alone. The builds also use the processors that zero its pages."""
WATCH: Final = "/run/builders-share"
NEIGHBOUR: Final = "neighbour"
SINCE_BOOT: Final = "$(cut -d' ' -f1 /proc/uptime)"
WAVE: Final = f"""
while true; do
  for i in 1 2; do
    (at={SINCE_BOOT}; head -c 1024m /dev/zero; echo "grew $at {SINCE_BOOT}" >&2; sleep 15) \
      | tail -c 1024m > /dev/null || echo "killed" >&2 &
  done
  wait
  sleep 15
done"""
READER: Final = f"""
head -c 400m /dev/urandom > /data/file
while true; do
  at={SINCE_BOOT}; cat /data/file > /dev/null; echo "read $at {SINCE_BOOT}"; sleep 1
done"""
TIMED: Final = re.compile(r"^(grew|read) ([\d.]+) ([\d.]+)$", re.MULTILINE)


def neighbour(image: str) -> Pod:
    def container(name: str, script: str) -> dict[str, Any]:  # Any: a pod's manifest
        return {
            "name": name,
            "image": image,
            "imagePullPolicy": "Never",
            "command": ["sh", "-c", script],
            "resources": {"requests": {"memory": "32Mi"}},
            "volumeMounts": [{"name": "data", "mountPath": "/data"}],
        }

    return Pod(
        {
            "metadata": {"name": NEIGHBOUR, "namespace": "default"},
            "spec": {
                "terminationGracePeriodSeconds": 0,
                "containers": [container("wave", WAVE), container("reader", READER)],
                "volumes": [{"name": "data", "emptyDir": {}}],
            },
        }
    )


async def fresh(api: kr8s.asyncio.Api, image: str) -> None:
    """A new neighbour: the kubelet or the kernel may have ended the last one."""
    async for old in api.get("pods", namespace="default", field_selector=f"metadata.name={NEIGHBOUR}"):
        if isinstance(old, Pod):
            await old.delete()
            await old.wait("delete", timeout=60)
    pod = neighbour(image)
    pod.api = api
    await pod.create()
    await pod.wait("condition=Ready", timeout=120)
    await anyio.sleep(10)


async def timed(api: kr8s.asyncio.Api, since: float) -> tuple[dict[str, list[float]], int]:
    """How long each growth and each read took that began after *since*, in the node's uptime, and the kernel's kills.

    The shell survives the kill of its ``tail``, so no container restarts and only the log says it.
    """
    pod = await Pod.get(NEIGHBOUR, namespace="default", api=api)
    said = [line for name in ("wave", "reader") async for line in pod.logs(container=name)]
    found: dict[str, list[float]] = {"grew": [], "read": []}
    for what, began, ended in TIMED.findall("\n".join(said)):
        if float(began) >= since:
            found[what].append(float(ended) - float(began))
    return found, said.count("killed")


async def uptime(cp: Machine) -> float:
    return float((await cp.succeed("cat /proc/uptime")).stdout.split()[0])


async def build(cp: Machine, settings: Any, kind: str) -> tuple[int, float]:  # Any: a test's settings
    """How many of the builds made their output, and the seconds they all took."""
    tools = f'${{builtins.storePath "{settings["busybox"]}"}}/bin'
    hold = "(head -c 1024m /dev/zero; sleep 15) | tail -c 1024m > /dev/null; echo done > $out"
    expression = (
        f'builtins.genList (i: derivation {{ name = "share-{time.time_ns()}-${{toString i}}";'
        f' system = "{settings["system"]}"; builder = "{tools}/sh"; PATH = "{tools}";'
        f' args = [ "-c" "{hold}" ]; requiredSystemFeatures = [ "{kind}" ]; }}) {BUILDS}'
    )
    script = (
        f"drvs=$(nix-instantiate --expr {shlex.quote(expression)} 2>/dev/null);"
        f" timeout {BUILD_SECONDS} nix-store --realise --keep-going --max-jobs {BUILDS} $drvs >/dev/null 2>&1;"
        " outs=$(nix-store --query --outputs $drvs);"
        " echo $outs | wc -w; nix-store --check-validity --print-invalid $outs | wc -l"
    )
    began = time.monotonic()
    said = await cp.succeed(f"su - tester -c {shlex.quote(script)}", timeout=BUILD_SECONDS + 120)
    wanted, missing = (int(word) for word in said.stdout.split())
    return wanted - missing, time.monotonic() - began


def seconds(values: Sequence[float]) -> dict[str, float | None]:
    return {
        "p50": median(list(values)) if values else None,
        "p95": round(percentile(values, 0.95), 2) if values else None,
        "max": round(max(values), 2) if values else None,
    }


async def test(vms: Machines) -> None:
    cp, settings = vms.cp, vms.settings
    api = await cluster(vms)
    rows: list[dict[str, Any]] = []  # Any: a measurement
    for kind in KINDS:
        if kind == "node" and kind not in settings["daemonSets"]:
            continue
        await fresh(api, settings["image"])
        before = {name: restarts for name, (restarts, _reason) in (await pods(api)).items()}
        kills = int((await cp.succeed("grep oom_kill /proc/vmstat")).stdout.split()[1])
        since = await uptime(cp)
        unit, log = f"builders-share-{kind or 'none'}", f"{WATCH}-{kind or 'none'}"
        await cp.succeed(
            f"systemd-run --collect --unit={unit} --property=OOMScoreAdjust=-900"
            f" {settings['python']} -I {settings['watch']} {log}"
        )
        built, took = 0, float(ALONE_SECONDS)
        if kind:
            built, took = await build(cp, settings, kind)
        else:
            await anyio.sleep(ALONE_SECONDS)
        await cp.succeed(f"systemctl stop {unit}")
        watched = [json.loads(line) for line in (await cp.succeed(f"cat {log}")).stdout.splitlines()]
        held = [row["builds"] for row in watched]
        room = [row["builds"] + max(0, row["available"] - settings["floorMb"]) for row in watched]
        hurt = await harmed(api, before)
        times, killed = (
            ({"grew": [], "read": []}, 0) if any(NEIGHBOUR in it for it in hurt) else await timed(api, since)
        )
        row = {
            "kind": kind or "no build",
            "built": built,
            "wanted": BUILDS if kind else 0,
            "seconds": round(took, 1),
            "oom_kills": int((await cp.succeed("grep oom_kill /proc/vmstat")).stdout.split()[1]) - kills,
            "builds_held_mean_mib": round(sum(held) / len(held)),
            "builds_held_max_mib": max(held),
            "share_of_the_room": round(sum(held) / max(1, sum(room)), 2),
            **summary(watched, settings["floorMb"]),
            "neighbour_grows": seconds(times["grew"]),
            "neighbour_reads": seconds(times["read"]),
            "neighbour_killed": killed,
            "hurt": hurt,
            "host_load": host_load(),
        }
        rows.append(row)
        print(f"[test] {json.dumps(row)}")
        await write(vms, "share", rows)
        await anyio.sleep(20)
    alone, ds = (next(row for row in rows if row["kind"] == kind) for kind in ("no build", "ds"))
    # Only this kind has its feature, so a build that the floor ended has to pass here.
    if ds["built"] != ds["wanted"]:
        raise AssertionError(f"builds failed, or never got the room to run: {ds}")
    slower = ds["neighbour_grows"]["p50"] / alone["neighbour_grows"]["p50"]
    if ds["hurt"] or ds["neighbour_killed"] or slower > MOST_SLOWER:
        raise AssertionError(f"the builds took from the node's other pod, which grew {slower:.1f} times slower: {ds}")
