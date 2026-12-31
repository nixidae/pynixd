"""What pynixd decided for the builds of a run, and what they cost, from the VictoriaTraces that it sends its spans to.

pynixd sends a ``placement`` span for each decision (``placement_trace.enabled``) and an ``attempt`` span for each try
of a build. Both are children of the build's span, so the span id of their parent and the attempt join them.
"""

from __future__ import annotations

import json
import time
import urllib.parse
import urllib.request
from typing import TYPE_CHECKING, Any, Final

import anyio
import anyio.to_thread

if TYPE_CHECKING:
    from collections.abc import Collection, Iterable, Sequence

DERIVATIONS_AT_ONCE: Final = 50
"""In one query: VictoriaTraces takes 16 KiB."""
SPANS_ARRIVE_WITHIN: Final = 30.0
"""Seconds to wait for the last spans. pynixd sends them every ``tracing.schedule_delay``, 5 s by default."""
_ATTRIBUTE: Final = "span_attr:pynixd."
_DECISION: Final = {
    "outcome": "outcome",
    "reason": "reason",
    "store": "chosenStoreId",
    "queued_ms": "queuedMs",
    "expected_build_ms": "expectedBuildMs",
}
_COST: Final = {
    "ending": "ending",
    "build_ms": "buildMs",
    "inputs_ms": "inputsMs",
    "inputs_bytes": "inputsBytes",
    "peak_memory_bytes": "peakMemoryBytes",
    "io_write_bytes": "ioWriteBytes",
    "memory_stall_ms": "memoryStallMs",
    "io_stall_ms": "ioStallMs",
    "cpu_stall_ms": "cpuStallMs",
}

type Row = dict[str, Any]  # Any: a line of `trace.jsonl`, numbers and strings


def _query(service: str, drv_paths: Sequence[str]) -> str:
    asked = ",".join(json.dumps(path) for path in drv_paths)
    return (
        f'name:in("placement","attempt") "resource_attr:service.name":={json.dumps(service)}'
        f' "{_ATTRIBUTE}drv_path":in({asked})'
        f' | delete "{_ATTRIBUTE}candidates", "{_ATTRIBUTE}weights"'
    )


def _value(text: str) -> int | str:
    """VictoriaTraces answers each value as text."""
    return int(text) if text.isdecimal() else text


def _named(span: dict[str, str], names: dict[str, str]) -> Row:
    return {name: _value(span[_ATTRIBUTE + key]) for key, name in names.items() if _ATTRIBUTE + key in span}


def rows(spans: Iterable[dict[str, str]]) -> list[Row]:
    """One row for each decision, with what the attempt that it started cost, in the order of the decisions.

    An attempt with no decision (``placement_trace`` is off) is a row with its cost and its store.
    """
    decisions: list[Row] = []
    attempts: dict[tuple[str, str], Row] = {}
    for span in spans:
        attempt = span[f"{_ATTRIBUTE}attempt"]
        row: Row = {
            "drvPath": span[f"{_ATTRIBUTE}drv_path"],
            "attempt": int(attempt),
            "decidedAtMs": int(span["start_time_unix_nano"]) // 1_000_000,
            "build": span["parent_span_id"],
        }
        if span["name"] == "placement":
            decisions.append(row | _named(span, _DECISION))
        else:
            attempts[span["parent_span_id"], attempt] = row | _named(span, {"store": "chosenStoreId"} | _COST)
    found: list[Row] = []
    for decision in decisions:
        cost = attempts.pop((decision["build"], str(decision["attempt"])), {}) if _starts(decision) else {}
        found.append(cost | decision)
    return sorted([*found, *attempts.values()], key=lambda row: (row["decidedAtMs"], row["attempt"]))


def _starts(decision: Row) -> bool:
    return bool(decision["outcome"] == "assigned")


def _ask(url: str, token: str | None, query: str, since: float) -> list[dict[str, str]]:
    data = urllib.parse.urlencode({"query": query, "start": f"{since:.3f}"}).encode()
    headers = {} if token is None else {"Authorization": f"Bearer {token}"}
    request = urllib.request.Request(  # noqa: S310 -- the caller's own URL
        f"{url.rstrip('/')}/select/logsql/query", data, headers
    )
    with urllib.request.urlopen(request, timeout=30) as answer:  # noqa: S310 -- as above
        return [json.loads(line) for line in answer if line.strip()]


async def read(
    url: str, token: str | None, service: str, drv_paths: Sequence[str], built: Collection[str], since: float
) -> tuple[list[Row], int]:
    """The rows of *drv_paths* after *since* (Unix time), and how many of *built* have no end there.

    It asks again until each of *built*, the ones that pynixd built or failed, has one, for
    :data:`SPANS_ARRIVE_WITHIN` seconds at most: a span is sent late, and nothing says when it is there.
    """
    chunks = [drv_paths[i : i + DERIVATIONS_AT_ONCE] for i in range(0, len(drv_paths), DERIVATIONS_AT_ONCE)]
    until = time.monotonic() + SPANS_ARRIVE_WITHIN
    while True:
        spans = [
            span
            for chunk in chunks
            for span in await anyio.to_thread.run_sync(_ask, url, token, _query(service, chunk), since)
        ]
        found = rows(spans)
        ended = {
            row["drvPath"]
            for row in found
            # A build that no store may take ends in placement, with no attempt or a `retried` one.
            if row.get("ending") not in (None, "retried") or row.get("outcome") in ("failed", "cancelled")
        }
        missing = len(set(built) - ended)
        if not missing or time.monotonic() >= until:
            return found, missing
        await anyio.sleep(1)
