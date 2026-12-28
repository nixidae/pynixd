"""A run that names no test leaves out the slow ones of `tests/slow.toml` (nixidae/nixidae#1247).

`PYNIXD_SLOW=1` runs every test: before a landing, and every day (`ci/workflows/tests.nix`). `PYNIXD_SLOW=check` also
fails on a test far over the limit that the file lacks. A run that names a test, a file or a `-k` expression leaves
nothing out. In a guest the variable is a knob of the driver: it is read when Nix evaluates the driver, so setting it
in front of a driver that is already built changes nothing.

A listed test that is gone fails every run that would have collected it, so a rename cannot leave a stale entry.
"""

from __future__ import annotations

import os
import statistics
import tomllib
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path
from typing import TYPE_CHECKING, Final, Protocol

import pytest

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping, Sequence

ENV: Final = "PYNIXD_SLOW"
LIMIT: Final = 10.0
"""Seconds of a test's own call on a quiet host. Set-up is not counted: the session's server starts in the first test
of each worker, 24 s that belong to no test."""
MARGIN: Final = 4.0
"""An unlisted test fails `check` past this many times the limit; nearer it is only named. A GitHub runner with every
suite at once took up to 2.6 times what the listed tests led to expect."""
ROOT: Final = Path(__file__).resolve().parents[2]
SLOW_FILE: Final = ROOT / "tests" / "slow.toml"
_WORKER_KEY: Final = "pynixd_slow"


class Mode(StrEnum):
    SKIP = ""
    ALL = "1"
    CHECK = "check"


class _Worker(Protocol):
    """What the controller reads of an xdist `WorkerController`; xdist ships no types."""

    workeroutput: dict[str, dict[str, list[str]]]


@dataclass(frozen=True, slots=True)
class Listed:
    seconds: Mapping[str, float]
    """What each slow test takes, by node id: a run that names no test leaves these out."""
    kept: Mapping[str, str]
    """Why a test over the limit stays in every run, by node id."""


def load(path: Path = SLOW_FILE) -> Listed:
    with path.open("rb") as file:
        tables = tomllib.load(file)
    return Listed({name: float(seconds) for name, seconds in tables["seconds"].items()}, dict(tables["kept"]))


def names_tests(args: Iterable[str], keyword: str, root: Path) -> bool:
    """Whether a command line asks for particular tests and not for whole directories."""
    return bool(keyword) or any("::" in arg or (root / arg).is_file() for arg in args)


def stale(listed: Iterable[str], collected: Iterable[str], directories: Sequence[Path]) -> list[str]:
    """The listed tests that belong in *directories* and are not among *collected*."""
    found = set(collected)
    return sorted(
        name
        for name in listed
        if name not in found and any((ROOT / name.split("::")[0]).is_relative_to(path) for path in directories)
    )


def unlisted(seconds: Mapping[str, float], listed: Listed, margin: float) -> dict[str, float]:
    """The tests over *margin* times the limit that *listed* lacks, slowest first.

    A loaded host or a small runner slows every test, so the limit grows by what the listed tests took against their
    recorded time.
    """
    ratios = [seconds[name] / recorded for name, recorded in listed.seconds.items() if name in seconds]
    limit = LIMIT * margin * max(1.0, statistics.median(ratios) if ratios else 1.0)
    known = listed.seconds.keys() | listed.kept.keys()
    over = {name: took for name, took in seconds.items() if took > limit and name not in known}
    return dict(sorted(over.items(), key=lambda item: -item[1]))


class SlowTests:
    """The plugin. Workers collect and leave out; the controller counts and prints."""

    def __init__(self, mode: Mode, listed: Listed) -> None:
        self.mode = mode
        self.listed = listed
        self.left_out: set[str] = set()
        self.stale: set[str] = set()
        self.seconds: dict[str, float] = {}

    @pytest.hookimpl(tryfirst=True)
    def pytest_collection_modifyitems(self, config: pytest.Config, items: list[pytest.Item]) -> None:
        # First, so that `-m` has not yet taken an item the list names.
        here = config.invocation_params.dir
        if names_tests(config.args, config.option.keyword, here):
            return
        directories = [(here / arg).resolve() for arg in config.args]
        known = [*self.listed.seconds, *self.listed.kept]
        self.stale.update(stale(known, (item.nodeid for item in items), directories))
        if self.mode is not Mode.SKIP:
            return
        kept = [item for item in items if item.nodeid not in self.listed.seconds]
        gone = [item for item in items if item.nodeid in self.listed.seconds]
        self.left_out.update(item.nodeid for item in gone)
        config.hook.pytest_deselected(items=gone)
        items[:] = kept

    def pytest_runtest_logreport(self, report: pytest.TestReport) -> None:
        if report.when == "call" and not report.skipped:
            self.seconds[report.nodeid] = report.duration

    @pytest.hookimpl(optionalhook=True)
    def pytest_testnodedown(self, node: _Worker, error: object) -> None:  # noqa: ARG002 -- xdist's signature
        # A worker that crashed sends no output.
        output = getattr(node, "workeroutput", {}).get(_WORKER_KEY, {})
        self.left_out.update(output.get("left_out", []))
        self.stale.update(output.get("stale", []))

    def failures(self) -> list[str]:
        lines = [f"{SLOW_FILE.name} lists tests that do not exist: {', '.join(sorted(self.stale))}"] * bool(self.stale)
        over = unlisted(self.seconds, self.listed, MARGIN) if self.mode is Mode.CHECK else {}
        return [*lines, f"far over {LIMIT:.0f} s and not in {SLOW_FILE.name}: {_named(over)}"] if over else lines

    def near(self) -> list[str]:
        over = unlisted(self.seconds, self.listed, 1.0) if self.mode is not Mode.SKIP else {}
        return [f"over {LIMIT:.0f} s in this run and not in {SLOW_FILE.name}: {_named(over)}"] if over else []

    def pytest_sessionfinish(self, session: pytest.Session) -> None:
        workeroutput = getattr(session.config, "workeroutput", None)
        if workeroutput is not None:
            workeroutput[_WORKER_KEY] = {"left_out": sorted(self.left_out), "stale": sorted(self.stale)}
        elif self.failures() and session.exitstatus == pytest.ExitCode.OK:
            session.exitstatus = pytest.ExitCode.TESTS_FAILED

    @pytest.hookimpl(trylast=True)
    def pytest_terminal_summary(self, terminalreporter: pytest.TerminalReporter) -> None:
        # Last: the guest driver prints the end of a suite's output (vivarium's `recipes/suite.py`).
        for line in [*self.near(), *summary(self.failures(), len(self.left_out))]:
            terminalreporter.write_line(line)


def _named(tests: Mapping[str, float]) -> str:
    return ", ".join(f"{name} ({took:.0f} s)" for name, took in tests.items())


def summary(failures: Sequence[str], left_out: int) -> list[str]:
    lines = [f"SLOW TESTS: {failure}" for failure in failures]
    if left_out:
        lines.append(
            f"{left_out} slow tests left out ({SLOW_FILE.name}). A guest driver built with {ENV}=1 runs them; "
            "so does naming one."
        )
    return lines


def register(config: pytest.Config) -> None:
    config.pluginmanager.register(SlowTests(Mode(os.environ.get(ENV, "")), load()), "pynixd-slow")
