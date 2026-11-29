"""Invariants every test holds unless it says otherwise: checks over the whole suite.

Each invariant reads one test's captured structlog events (dicts, from `logging._capture_processor`) and
answers its violations. `test_logging` runs every invariant after every test. A test that breaks one on
purpose says so with `@pytest.mark.allows(Invariant.X, reason="...")`; the reason is required, and an
unknown name fails the test.

Add an invariant here, not as a fixture or a marker of its own: one registry, one marker, one report.
Watch event names that pynixd exports as constants, so a renamed event fails the import instead of
disarming the check. Plan and the next invariants: nixidae/nixidae#1681.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from enum import StrEnum
from typing import Any

import pytest

from pynixd.store.pool import DISCARDING_DIRTY_IDLE, DISCARDING_DIRTY_RETURNED

# A captured event: structlog's event dict, whose values are whatever the call site logged.
Event = dict[str, Any]


class Invariant(StrEnum):
    DIRTY_CONNECTION = "dirty-connection"


class Mode(StrEnum):
    """`record` writes a test's violations to `invariants.txt` in its log folder; `gate` fails the test.
    An invariant starts in `record`, and gates once its count is triaged."""

    RECORD = "record"
    GATE = "gate"


@dataclass(frozen=True, slots=True)
class Check:
    invariant: Invariant
    violations: Callable[[list[Event]], list[Event]]
    explain: str
    mode: Mode


def _events_named(*names: str, fields: tuple[str, ...]) -> Callable[[list[Event]], list[Event]]:
    def violations(events: list[Event]) -> list[Event]:
        return [{key: event.get(key) for key in ("event", *fields)} for event in events if event.get("event") in names]

    return violations


CHECKS: tuple[Check, ...] = (
    Check(
        Invariant.DIRTY_CONNECTION,
        _events_named(DISCARDING_DIRTY_IDLE, DISCARDING_DIRTY_RETURNED, fields=("store_id", "conn_id", "op_log")),
        # sg1, 2026-11-29: every NAR read over ssh-ng discarded its connection, and every suite passed.
        "a connection went back to its pool dirty, so the next caller pays a new one",
        Mode.GATE,
    ),
)


# Allowances that many tests share. A test with a reason of its own writes the marker itself.
INJECTED_FAULT = pytest.mark.allows(Invariant.DIRTY_CONNECTION, reason="the test breaks the daemon's reply on purpose")
REFUSED_UPLOAD = pytest.mark.allows(
    Invariant.DIRTY_CONNECTION,
    reason="the daemon refuses an upload inside its body, and pynixd stops sending mid-frame (store/daemon_writes.py)",
)
CUT_SHORT_READ = pytest.mark.allows(
    Invariant.DIRTY_CONNECTION, reason="the upload ends early, so its NAR read ends before the last byte"
)


def allowances(node: pytest.Item) -> dict[Invariant, str]:
    """The invariants *node* may break, with its reasons. Raises on an unknown name or a missing reason."""
    allowed: dict[Invariant, str] = {}
    for marker in node.iter_markers("allows"):
        (name,) = marker.args
        reason = marker.kwargs.get("reason", "")
        if not reason:
            raise ValueError(f"@pytest.mark.allows({name!r}) needs a reason=")
        allowed[Invariant(name)] = reason
    return allowed


def broken(node: pytest.Item, events: list[Event], checks: tuple[Check, ...] = CHECKS) -> dict[Mode, list[str]]:
    """One line per invariant *node* broke and does not allow, by the mode of its check."""
    allowed = allowances(node)
    lines: dict[Mode, list[str]] = {Mode.RECORD: [], Mode.GATE: []}
    for check in checks:
        if check.invariant in allowed:
            continue
        found = check.violations(events)
        if found:
            lines[check.mode].append(f"{check.invariant}: {check.explain} ({len(found)} times): {found[:3]}")
    return lines
