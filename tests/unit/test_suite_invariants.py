"""The registry of checks every test holds (`tests/_conftest/invariants.py`)."""

from __future__ import annotations

import dataclasses
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, cast

import pytest

from pynixd.store.pool import DISCARDING_DIRTY_IDLE, DISCARDING_DIRTY_RETURNED
from tests._conftest.invariants import CHECKS, Invariant, Mode, allowances, broken

if TYPE_CHECKING:
    from tests._conftest.invariants import Event

OTHER: Event = {"event": "pool_reusing_conn", "store_id": "s"}

[DIRTY] = [check for check in CHECKS if check.invariant is Invariant.DIRTY_CONNECTION]
GATED = (dataclasses.replace(DIRTY, mode=Mode.GATE),)
RECORDED = (dataclasses.replace(DIRTY, mode=Mode.RECORD),)


def _dirty(name: str) -> list[Event]:
    return [OTHER, {"event": name, "store_id": "s", "conn_id": "s-1", "op_log": "NarFromPathRequest"}]


def _item(*marks: pytest.MarkDecorator) -> pytest.Item:
    # The registry reads markers and nothing else of a test item.
    return cast("pytest.Item", SimpleNamespace(iter_markers=lambda name: [m.mark for m in marks if m.name == name]))


@pytest.mark.parametrize("name", [DISCARDING_DIRTY_IDLE, DISCARDING_DIRTY_RETURNED])
def test_a_dirty_connection_breaks_the_invariant(name: str) -> None:
    [line] = broken(_item(), _dirty(name), GATED)[Mode.GATE]
    assert line.startswith(f"{Invariant.DIRTY_CONNECTION}:")
    assert "s-1" in line


def test_a_recorded_invariant_does_not_gate() -> None:
    lines = broken(_item(), _dirty(DISCARDING_DIRTY_RETURNED), RECORDED)
    assert len(lines[Mode.RECORD]) == 1
    assert lines[Mode.GATE] == []


def test_a_clean_test_breaks_nothing() -> None:
    assert broken(_item(), [OTHER], GATED) == {Mode.RECORD: [], Mode.GATE: []}


def test_an_allowance_with_a_reason_exempts_the_test() -> None:
    allowed = _item(pytest.mark.allows(Invariant.DIRTY_CONNECTION, reason="it cuts a read short"))
    assert broken(allowed, _dirty(DISCARDING_DIRTY_RETURNED), GATED)[Mode.GATE] == []


@pytest.mark.parametrize(
    ("mark", "error"),
    [
        (pytest.mark.allows(Invariant.DIRTY_CONNECTION), "needs a reason"),
        (pytest.mark.allows("no-such-invariant", reason="x"), "not a valid Invariant"),
    ],
    ids=["no reason", "unknown name"],
)
def test_an_allowance_must_name_an_invariant_and_a_reason(mark: Any, error: str) -> None:
    with pytest.raises(ValueError, match=error):
        allowances(_item(mark))
