"""Small builds, one and many at once, a compile, and a large input closure, on every kind. nixidae/nixidae#1544.

Rounds go over all kinds in turn, so a slow spell of the host touches each. ``began`` is the time from the client's
request to the build's first instruction, ``usable`` to the output in central's store.
"""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, Any, Final

from builders import KINDS, Timed, client, host_load, median, percentile, write

if TYPE_CHECKING:
    from vivarium_runner import Machines

ROUNDS: Final = 5
SINGLE_USE: Final = "warm"
"""Many new pods probe their sandbox at once under a loaded node. One that proves nothing takes the feature from its
whole pool, and every build that waits then fails, so this kind gets single builds alone."""
WORKLOADS: Final = (("small", 1, ROUNDS), ("small", 50, 3), ("large", 1, 3), ("compile", 1, 3), ("small", 500, 1))


async def test(vms: Machines) -> None:
    rows: list[dict[str, Any]] = []  # Any: a measurement
    for workload, count, rounds in WORKLOADS:
        runs: dict[str, list[Timed]] = {kind: [] for kind in KINDS}
        loads = []
        kinds = [kind for kind in KINDS if kind != SINGLE_USE or count == 1]
        for _ in range(rounds):
            for kind in kinds:
                loads.append(host_load())
                runs[kind].append(await client(vms.cp, vms.settings, kind, workload, count))
        for kind in kinds:
            began = [at for run in runs[kind] for at in run.started]
            row = {
                "workload": workload,
                "count": count,
                "kind": kind,
                "rounds": rounds,
                "began_p50": round(percentile(began, 0.5), 2) if began else None,
                "began_p95": round(percentile(began, 0.95), 2) if began else None,
                "usable": median([run.seconds for run in runs[kind]]),
                "usable_all": [run.seconds for run in runs[kind]],
                "host_load": [min(loads), max(loads)],
            }
            rows.append(row)
            print(f"[test] {json.dumps(row)}")
        await write(vms, "latency", rows)
