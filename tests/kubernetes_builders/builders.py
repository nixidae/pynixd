"""What the phases of the builder comparison share. nixidae/nixidae#1544."""

from __future__ import annotations

import json
import os
import shlex
import statistics
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Final

import anyio

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from vivarium_runner import Machine, Machines

KINDS: Final = ("host", "ds", "mix", "dstmp", "vm", "pool", "warm", "podhost", "pod")
"""Each a feature that one store of central builds, and `mix` two (`tests/derivations/kubernetes-builders`)."""


@dataclass(frozen=True)
class Timed:
    """One run of a workload: seconds from the client's request."""

    seconds: float
    started: list[float]
    """When each build began, sorted; empty for a workload that does not say."""


async def client(
    cp: Machine, settings: Mapping[str, Any], kind: str, workload: str, count: int, *, timeout: float = 1800
) -> Timed:  # Any: a test's settings
    named = {key: settings[key] for key in ("system", "busybox", "bash", "stdenv", "helloSrc", "large")}
    command = [settings["python"], "-I", settings["client"], kind, workload, str(count), json.dumps(named)]
    done = await cp.succeed(f"su - tester -c {shlex.quote(shlex.join(command))}", timeout=timeout)
    answer = json.loads(done.stdout)
    return Timed(answer["seconds"], answer["started"])


def percentile(values: Sequence[float], share: float) -> float:
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, round(share * (len(ordered) - 1)))]


def median(values: Sequence[float]) -> float:
    return round(statistics.median(values), 2)


def host_load() -> float:
    """The load of the machine that runs the guest: a busy one makes each figure worse."""
    return round(os.getloadavg()[0], 1)


async def write(vms: Machines, name: str, rows: Sequence[Mapping[str, Any]]) -> None:  # Any: a measurement
    await (anyio.Path(vms.artifacts) / f"{name}.json").write_text(json.dumps(list(rows), indent=2) + "\n")
