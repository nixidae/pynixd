"""The load test joins a decision to the attempt that it started (``loadtest/traces.py``)."""

from __future__ import annotations

import importlib
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    import pytest


def _span(name: str, build: str, attempt: int, at_ms: int, **attributes: str) -> dict[str, str]:
    return {
        "name": name,
        "parent_span_id": build,
        "start_time_unix_nano": f"{at_ms}000999",
        "span_attr:pynixd.drv_path": f"/nix/store/{build}.drv",
        "span_attr:pynixd.attempt": str(attempt),
        **{f"span_attr:pynixd.{key}": value for key, value in attributes.items()},
    }


def test_a_decision_gets_the_cost_of_its_own_attempt(monkeypatch: pytest.MonkeyPatch) -> None:
    # A directory of scripts, not a package.
    monkeypatch.syspath_prepend(Path(__file__).parents[2] / "loadtest")
    found = importlib.import_module("traces").rows(
        [
            _span("attempt", "a", 1, 40, store="n2", ending="built", peak_memory_bytes="7"),
            _span("attempt", "a", 0, 20, store="n1", ending="retried"),
            _span("attempt", "b", 0, 21, store="n1", ending="built", peak_memory_bytes="9"),
            _span("placement", "a", 0, 10, outcome="waiting", reason="full"),
            _span("placement", "a", 0, 20, outcome="assigned", store="n1", queued_ms="5"),
            _span("placement", "a", 1, 40, outcome="assigned", store="n2", queued_ms="6"),
        ]
    )

    assert [(row["build"], row.get("outcome"), row.get("ending"), row.get("peakMemoryBytes")) for row in found] == [
        ("a", "waiting", None, None),
        ("a", "assigned", "retried", None),
        ("b", None, "built", 9),
        ("a", "assigned", "built", 7),
    ]
    assert found[2]["chosenStoreId"] == "n1", "an attempt with no decision still says where it ran"
    assert found[1]["queuedMs"] == 5
