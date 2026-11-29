"""The registry of checks every test holds (`tests/_conftest/invariants.py`)."""

from __future__ import annotations

import dataclasses
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, cast

import pytest

from pynixd.store.pool import DISCARDING_DIRTY_IDLE, DISCARDING_DIRTY_RETURNED
from tests._conftest.invariants import (
    CHECKS,
    Invariant,
    Ledger,
    Mode,
    SessionVerdict,
    allowances,
    broken,
    judge,
    stale,
    tally,
)

if TYPE_CHECKING:
    from tests._conftest.invariants import Event

OTHER: Event = {"event": "pool_reusing_conn", "store_id": "s"}

[DIRTY] = [check for check in CHECKS if check.invariant is Invariant.DIRTY_CONNECTION]
GATED = (dataclasses.replace(DIRTY, mode=Mode.GATE),)
RECORDED = (dataclasses.replace(DIRTY, mode=Mode.RECORD),)
ALLOWED = pytest.mark.allows(Invariant.DIRTY_CONNECTION, reason="it cuts a read short")


def _dirty(name: str = DISCARDING_DIRTY_RETURNED) -> list[Event]:
    return [OTHER, {"event": name, "store_id": "s", "conn_id": "s-1", "op_log": "NarFromPathRequest"}]


def _item(*marks: pytest.MarkDecorator, nodeid: str = "t.py::test_x") -> pytest.Item:
    # The registry reads markers and the node id, nothing else of a test item.
    return cast(
        "pytest.Item",
        SimpleNamespace(nodeid=nodeid, iter_markers=lambda name: [m.mark for m in marks if m.name == name]),
    )


@pytest.mark.parametrize("name", [DISCARDING_DIRTY_IDLE, DISCARDING_DIRTY_RETURNED])
def test_a_dirty_connection_breaks_the_invariant(name: str) -> None:
    [line] = broken(judge(_item(), _dirty(name), GATED), GATED)[Mode.GATE]
    assert line.startswith(f"{Invariant.DIRTY_CONNECTION}:")
    assert "s-1" in line


def test_a_recorded_invariant_does_not_gate() -> None:
    lines = broken(judge(_item(), _dirty(), RECORDED), RECORDED)
    assert len(lines[Mode.RECORD]) == 1
    assert lines[Mode.GATE] == []


def test_a_clean_test_breaks_nothing() -> None:
    assert judge(_item(), [OTHER], GATED) == []


def test_an_allowance_with_a_reason_exempts_the_test() -> None:
    rows = judge(_item(ALLOWED), _dirty(), GATED)
    assert broken(rows, GATED)[Mode.GATE] == []
    [row] = rows
    assert (row.count, row.reason) == (1, "it cuts a read short")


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


def test_a_row_crosses_to_the_xdist_controller_as_builtins() -> None:
    # execnet serializes by exact type: a StrEnum member kills the worker at the session's end.
    [row] = judge(_item(ALLOWED), _dirty(), GATED)
    assert {type(value) for value in dataclasses.astuple(row)} <= {str, int}


def test_an_allowance_no_passing_case_needed_is_stale() -> None:
    rows = judge(_item(ALLOWED, nodeid="t.py::test_x[a]"), [OTHER], GATED)
    rows += judge(_item(ALLOWED, nodeid="t.py::test_x[b]"), [OTHER], GATED)
    rows += judge(_item(ALLOWED, nodeid="t.py::test_x[a]"), [OTHER], GATED)
    entries = stale(rows, passed={"t.py::test_x[a]", "t.py::test_x[b]"})
    assert [(entry.test, entry.invariant, entry.passed) for entry in entries] == [
        ("t.py::test_x[a]", Invariant.DIRTY_CONNECTION, 2),
        ("t.py::test_x[b]", Invariant.DIRTY_CONNECTION, 1),
    ]


def test_a_quiet_case_is_stale_though_another_case_fires() -> None:
    """A function-wide allowance would hide a regression in the quiet case."""
    rows = judge(_item(ALLOWED, nodeid="t.py::test_x[a]"), [OTHER], GATED)
    rows += judge(_item(ALLOWED, nodeid="t.py::test_x[b]"), _dirty(), GATED)
    [entry] = stale(rows, passed={"t.py::test_x[a]", "t.py::test_x[b]"})
    assert entry.test == "t.py::test_x[a]"


def test_a_case_that_did_not_pass_proves_no_allowance_stale() -> None:
    rows = judge(_item(ALLOWED), [OTHER], GATED)
    assert stale(rows, passed=set()) == []


@dataclasses.dataclass
class _Source:
    mode: Mode
    found: list[str] = dataclasses.field(default_factory=list)
    invariant: Invariant = Invariant.LOOP_FILE_CALL

    def payload(self) -> list[dict[str, Any]]:
        return [{"line": line} for line in self.found]

    def merge(self, payload: list[dict[str, Any]]) -> None:
        self.found += [row["line"] for row in payload]

    def verdict(self) -> SessionVerdict:
        return SessionVerdict(summary="", violations=self.found, stale=[], detail={})


@pytest.mark.parametrize(
    ("mode", "status"), [(Mode.GATE, pytest.ExitCode.TESTS_FAILED), (Mode.RECORD, pytest.ExitCode.OK)]
)
def test_a_session_source_a_worker_found_a_violation_in_gates_by_its_mode(mode: Mode, status: pytest.ExitCode) -> None:
    worker, controller = Ledger(sources=[_Source(mode)]), Ledger(sources=[_Source(mode)])
    cast("_Source", worker.sources[0]).found.append("pynixd/x.py f")
    worker_session = SimpleNamespace(config=SimpleNamespace(workeroutput={}))
    worker.pytest_sessionfinish(cast("pytest.Session", worker_session))
    controller.pytest_testnodedown(SimpleNamespace(workeroutput=worker_session.config.workeroutput), None)
    session = SimpleNamespace(config=SimpleNamespace(stash={}), exitstatus=pytest.ExitCode.OK)
    controller.pytest_sessionfinish(cast("pytest.Session", session))
    assert session.exitstatus == status


def test_a_crashed_worker_sends_nothing_and_raises_nothing() -> None:
    ledger = Ledger(sources=[_Source(Mode.GATE)])
    ledger.pytest_testnodedown(SimpleNamespace(), RuntimeError("worker died"))
    assert ledger.rows == []


def test_the_tally_counts_broken_and_allowed_tests_apart() -> None:
    rows = judge(_item(nodeid="a"), _dirty(), GATED)
    rows += judge(_item(ALLOWED, nodeid="b"), _dirty() + _dirty(DISCARDING_DIRTY_IDLE), GATED)
    rows += judge(_item(ALLOWED, nodeid="c"), [OTHER], GATED)
    [entry] = tally(rows, GATED)
    assert (entry.broken, entry.allowed, entry.violations) == (1, 1, 3)
