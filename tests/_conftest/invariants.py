"""Invariants every test holds unless it says otherwise: checks over the whole suite.

Each invariant reads one test's captured structlog events (dicts, from `logging._capture_processor`) and
answers its violations. `test_logging` runs every invariant after every test. A test that breaks one on
purpose says so with `@pytest.mark.allows(Invariant.X, reason="...")`; the reason is required, and an
unknown name fails the test.

The `Ledger` plugin collects every test's rows, merged across xdist workers, and reports at the session's
end: counts per invariant in the terminal summary and `invariants.json`, and the allowances no passing
case needed.

An invariant whose evidence is the whole session and whose violations name code, not tests, is a
`SessionSource` (`loop_audit.LoopAudit`): it keeps its own rows and exemptions, and the ledger merges,
reports and gates it with the rest.

Evidence the structlog record lacks (a generator the loop finalized, a child process still running)
comes from a `Probe` in `PROBES`, as more events for the same checks.

Add an invariant here, not as a fixture or a marker of its own: one registry, one marker, one report.
Watch event names that pynixd exports as constants, so a renamed event fails the import instead of
disarming the check. Plan and the next invariants: nixidae/nixidae#1681.
"""

from __future__ import annotations

import json
from collections.abc import Callable
from dataclasses import asdict, dataclass, field
from enum import StrEnum
from pathlib import Path
from typing import Any, Final, Protocol

import pytest

import nix_daemon_protocol
import pynixd
import pynixd_store
from pynixd.store.pool import CLOSING_DIRTY_IDLE, CLOSING_IN_USE, DISCARDING_DIRTY_IDLE, DISCARDING_DIRTY_RETURNED
from tests._conftest import abandoned_probe, asyncgen_probe, process_probe
from tests._conftest.abandoned_probe import ABANDONED
from tests._conftest.asyncgen_probe import LATE_ASYNCGEN
from tests._conftest.constants import _log_dir_key
from tests._conftest.process_probe import LEFT_PROCESS

# A captured event: structlog's event dict, whose values are whatever the call site logged.
Event = dict[str, Any]


class Invariant(StrEnum):
    DIRTY_CONNECTION = "dirty-connection"
    LATE_ASYNCGEN = "late-asyncgen"
    ABANDONED = "abandoned"
    LEFT_PROCESS = "left-process"
    LEFT_CONNECTION = "left-connection"
    LOOP_FILE_CALL = "loop-file-call"
    """Session scope: `loop_audit.LoopAudit` is its source."""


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


def _first_party() -> tuple[str, ...]:
    def prefix(module_file: str | None) -> str:
        if module_file is None:
            raise RuntimeError("a namespace package has no single directory")
        return str(Path(module_file).resolve().parent) + "/"

    return tuple(prefix(module.__file__) for module in (pynixd, pynixd_store, nix_daemon_protocol))


FIRST_PARTY: Final = _first_party()
"""Directory prefixes of the code the invariants hold for."""


def _pynixd_generators(events: list[Event]) -> list[Event]:
    return [
        {"qualname": event.get("qualname"), "file": event.get("file")}
        for event in events
        if event.get("event") == LATE_ASYNCGEN and str(event.get("file", "")).startswith(FIRST_PARTY)
    ]


CHECKS: tuple[Check, ...] = (
    Check(
        Invariant.DIRTY_CONNECTION,
        _events_named(DISCARDING_DIRTY_IDLE, DISCARDING_DIRTY_RETURNED, fields=("store_id", "conn_id", "op_log")),
        # sg1, 2026-11-29: every NAR read over ssh-ng discarded its connection, and every suite passed.
        "a connection went back to its pool dirty, so the next caller pays a new one",
        Mode.GATE,
    ),
    Check(
        Invariant.LATE_ASYNCGEN,
        _pynixd_generators,
        # nixidae/nixidae#1679: such a `finally` put a half-read connection back in its pool as clean.
        "the loop finalized a pynixd async generator its caller left unfinished, so its `finally` ran late",
        Mode.GATE,
    ),
    Check(
        Invariant.ABANDONED,
        _events_named(ABANDONED, fields=("kind", "detail")),
        "work was dropped where no caller sees it: an exception the loop's handler logged, a coroutine never"
        " awaited, or an exception ignored at collection",
        Mode.GATE,
    ),
    Check(
        Invariant.LEFT_PROCESS,
        _events_named(LEFT_PROCESS, fields=("pid", "cmdline")),
        "a child process the test started still ran after the test's fixtures closed",
        Mode.GATE,
    ),
    Check(
        Invariant.LEFT_CONNECTION,
        _events_named(CLOSING_IN_USE, CLOSING_DIRTY_IDLE, fields=("store_id", "active", "op_log", "op_logs")),
        "a pool closed under a caller that still held a connection, or with a dirty connection idle in it",
        Mode.GATE,
    ),
)


class Probe(Protocol):
    """Evidence a test's structlog record lacks. `test_logging` calls `begin` before the test's fixtures
    and `end` after them, and judges the events `end` answers with the record's."""

    def begin(self) -> object: ...

    # Any: each probe's own token from `begin`, which only that probe reads.
    def end(self, begun: Any) -> list[Event]: ...  # noqa: ANN401


PROBES: tuple[Probe, ...] = (asyncgen_probe, abandoned_probe, process_probe)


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


@dataclass(frozen=True, slots=True)
class Row:
    """What one check found in one test. Rows cross from an xdist worker as plain dicts (`asdict`)."""

    test: str
    invariant: str
    mode: str
    count: int
    reason: str | None
    """The test's allowance for this invariant; None when it has none."""
    sample: str


def judge(node: pytest.Item, events: list[Event], checks: tuple[Check, ...] = CHECKS) -> list[Row]:
    """One row per check that fired in *node* or that *node* allows: what the report and the gate read."""
    allowed = allowances(node)
    rows: list[Row] = []
    for check in checks:
        found = check.violations(events)
        reason = allowed.get(check.invariant)
        if found or reason is not None:
            # Plain `str`: execnet refuses a StrEnum member, and the worker dies in `pytest_sessionfinish`.
            rows.append(Row(node.nodeid, str(check.invariant), str(check.mode), len(found), reason, str(found[:3])))
    return rows


def broken(rows: list[Row], checks: tuple[Check, ...] = CHECKS) -> dict[Mode, list[str]]:
    """One line per invariant a test broke and does not allow, by the mode of its check."""
    explain = {check.invariant: check.explain for check in checks}
    lines: dict[Mode, list[str]] = {Mode.RECORD: [], Mode.GATE: []}
    for row in rows:
        if row.count and row.reason is None:
            lines[Mode(row.mode)].append(
                f"{row.invariant}: {explain[Invariant(row.invariant)]} ({row.count} times): {row.sample}"
            )
    return lines


@dataclass(frozen=True, slots=True)
class Stale:
    """An allowance that a test, or one case of a parametrized test, did not need in any run that passed."""

    test: str
    invariant: str
    reason: str
    passed: int


def stale(rows: list[Row], passed: set[str]) -> list[Stale]:
    """Allowances a test broke nothing under in any run that passed. A skipped or failed run proves nothing.

    Judged per case, not per function: a marker on a parametrized function covers every case, and a case
    that never needs it would hide a regression in that case. Mark only the cases that need it, with
    `pytest.param(..., marks=...)`.
    """
    fired: dict[tuple[str, str], int] = {}
    ran: dict[tuple[str, str], tuple[str, int]] = {}
    for row in rows:
        if row.reason is None or row.test not in passed:
            continue
        key = (row.test, row.invariant)
        fired[key] = fired.get(key, 0) + (row.count > 0)
        ran[key] = (row.reason, ran.get(key, (row.reason, 0))[1] + 1)
    return [Stale(test, inv, *ran[test, inv]) for (test, inv), n in sorted(fired.items()) if n == 0]


@dataclass(frozen=True, slots=True)
class Tally:
    invariant: str
    mode: str
    broken: int
    """Tests that broke it without an allowance."""
    allowed: int
    """Tests that broke it under an allowance."""
    violations: int


def tally(rows: list[Row], checks: tuple[Check, ...] = CHECKS) -> list[Tally]:
    """Counts per invariant over the session, one entry for every check, a silent one included."""
    out = []
    for check in checks:
        mine = [row for row in rows if row.invariant == check.invariant and row.count]
        out.append(
            Tally(
                check.invariant,
                check.mode,
                broken=sum(row.reason is None for row in mine),
                allowed=sum(row.reason is not None for row in mine),
                violations=sum(row.count for row in mine),
            )
        )
    return out


@dataclass(frozen=True, slots=True)
class SessionVerdict:
    """What a session source found. Its violations name code, not tests, so no test marker allows one."""

    summary: str
    violations: list[str]
    stale: list[str]
    """Exemptions no site used: reported, never gated, as stale allowances are."""
    detail: dict[str, Any]  # the source's own JSON section: its rows carry what fixing a site needs


class SessionSource(Protocol):
    """An invariant whose evidence is the whole session's, not one test's events."""

    @property
    def invariant(self) -> Invariant: ...
    @property
    def mode(self) -> Mode: ...
    def payload(self) -> list[dict[str, Any]]:
        """This worker's evidence, as plain data for execnet."""
        ...

    def merge(self, payload: list[dict[str, Any]]) -> None: ...
    def verdict(self) -> SessionVerdict: ...


_WORKER_KEY: Final = "pynixd_invariants"
REPORT_FILE: Final = "invariants.json"


@dataclass
class Ledger:
    """The pytest plugin: every test's rows and every session source, merged across xdist workers, and the
    session report (`invariants.json`, the terminal summary, the exit status of a gated session source)."""

    rows: list[Row] = field(default_factory=list)
    passed: set[str] = field(default_factory=set)
    sources: list[SessionSource] = field(default_factory=list)

    def pytest_runtest_logreport(self, report: pytest.TestReport) -> None:
        # Under xdist the controller receives every worker's reports here.
        if report.when == "call" and report.passed:
            self.passed.add(report.nodeid)

    @pytest.hookimpl(optionalhook=True)
    def pytest_testnodedown(self, node: _Worker, error: object) -> None:  # noqa: ARG002 -- xdist's signature
        # A worker that crashed sends no output; xdist reports its error, and this must not raise over it.
        output = getattr(node, "workeroutput", {}).get(_WORKER_KEY, {})
        self.rows.extend(Row(**row) for row in output.get("rows", []))
        for source in self.sources:
            source.merge(output.get(source.invariant, []))

    def pytest_sessionfinish(self, session: pytest.Session) -> None:
        workeroutput = getattr(session.config, "workeroutput", None)
        if workeroutput is not None:
            workeroutput[_WORKER_KEY] = {
                "rows": [asdict(row) for row in self.rows],
                **{str(source.invariant): source.payload() for source in self.sources},
            }
            return
        # Pairs, not a dict: a dataclass source is unhashable.
        verdicts = [(source, source.verdict()) for source in self.sources]
        log_dir = session.config.stash.get(_log_dir_key, None)
        if log_dir is not None:
            report = {
                "tally": [asdict(entry) for entry in tally(self.rows)],
                "stale_allowances": [asdict(entry) for entry in stale(self.rows, self.passed)],
                "rows": [asdict(row) for row in self.rows if row.count],
                "sessions": {
                    str(source.invariant): {"mode": str(source.mode), **asdict(verdict)} for source, verdict in verdicts
                },
            }
            (log_dir / REPORT_FILE).write_text(json.dumps(report, indent=1) + "\n")
        gated = any(source.mode is Mode.GATE and verdict.violations for source, verdict in verdicts)
        if gated and session.exitstatus == pytest.ExitCode.OK:
            session.exitstatus = pytest.ExitCode.TESTS_FAILED

    def pytest_terminal_summary(self, terminalreporter: pytest.TerminalReporter) -> None:
        if hasattr(terminalreporter.config, "workeroutput"):
            return
        for source in self.sources:
            verdict = source.verdict()
            terminalreporter.write_line(f"invariant {source.invariant} ({source.mode}): {verdict.summary}")
            for line in verdict.violations:
                terminalreporter.write_line(f"{str(source.invariant).upper()}: {line}, {source.mode}")
            # Stale exemptions stay in the JSON: one suite alone does not reach the sites the others use.
        for entry in tally(self.rows):
            terminalreporter.write_line(
                f"invariant {entry.invariant} ({entry.mode}): {entry.broken} tests broke it, "
                f"{entry.allowed} under an allowance, {entry.violations} violations"
            )
        for allowance in stale(self.rows, self.passed):
            terminalreporter.write_line(
                f"STALE ALLOWANCE: {allowance.test} allows {allowance.invariant} and broke nothing "
                f"in {allowance.passed} passing runs ({allowance.reason})"
            )


class _Worker(Protocol):
    """What the controller reads of an xdist `WorkerController`; xdist ships no types."""

    workeroutput: dict[str, dict[str, list[dict[str, Any]]]]


_ledger_key: Final = pytest.StashKey[Ledger]()


def register(config: pytest.Config) -> None:
    """Every run keeps a ledger: the report costs nothing beyond the checks `test_logging` already runs."""
    ledger = Ledger()
    config.stash[_ledger_key] = ledger
    config.pluginmanager.register(ledger, "pynixd-invariants")


def add_source(config: pytest.Config, source: SessionSource) -> None:
    """Report and gate *source* with the session's ledger; `register` runs first."""
    config.stash[_ledger_key].sources.append(source)


def record(config: pytest.Config, rows: list[Row]) -> None:
    """Add one test's rows to the session's ledger; a config without one (a pytester run) keeps nothing."""
    ledger = config.stash.get(_ledger_key, None)
    if ledger is not None:
        ledger.rows.extend(rows)
