"""`tests/modes.toml` names a test for each mode a host runs, or a gap with its issue. nixidae/nixidae#1905.

The file is the list of pynixd's modes of operation: a local store and the place its builds run. These tests
hold it to the tests it names and to its own rules. Whether a named test really runs the two parts together
is a judgement this file does not check.
"""

from __future__ import annotations

import ast
import tomllib
from dataclasses import dataclass, replace
from enum import IntEnum
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
MODES = ROOT / "tests" / "modes.toml"


class Level(IntEnum):
    FUNCTIONAL = 1
    GUEST = 2
    CLUSTER = 3


@dataclass(frozen=True, slots=True)
class Reach:
    test: str
    level: Level


@dataclass(frozen=True, slots=True)
class Gap:
    issue: int
    level: Level


@dataclass(frozen=True, slots=True)
class Mode:
    store: str
    builds: str
    hosts: tuple[str, ...]
    target: tuple[str, ...]
    tests: tuple[Reach, ...]
    gap: Gap | None

    @property
    def name(self) -> str:
        return f"{self.store}/{self.builds}"


def _level(text: str) -> Level:
    return Level[text.upper()]


def parse(document: dict[str, object]) -> tuple[dict[str, tuple[str, ...]], list[Mode]]:
    """The axes and the modes of a loaded `modes.toml`."""
    axes_table = document["axes"]
    if not isinstance(axes_table, dict):
        raise TypeError("[axes] is a table")
    axes = {name: tuple(values) for name, values in axes_table.items()}
    rows = document["mode"]
    if not isinstance(rows, list):
        raise TypeError("[[mode]] is an array of tables")
    modes = []
    for row in rows:
        gap = row.get("gap")
        modes.append(
            Mode(
                store=row["store"],
                builds=row["builds"],
                hosts=tuple(row.get("hosts", ())),
                target=tuple(row.get("target", ())),
                tests=tuple(Reach(test=t["test"], level=_level(t["level"])) for t in row.get("tests", ())),
                gap=None if gap is None else Gap(issue=gap["issue"], level=_level(gap["level"])),
            )
        )
    return axes, modes


def problems(mode: Mode, axes: dict[str, tuple[str, ...]]) -> list[str]:
    """What is wrong with *mode* by the file's rules; the tests it names are not looked at."""
    found = [
        f"{mode.name}: {axis} {value!r} is not in [axes]"
        for axis, value in (("store", mode.store), ("builds", mode.builds))
        if value not in axes[axis]
    ]
    if not mode.tests and mode.gap is None:
        runs = mode.hosts + mode.target
        found.append(f"{mode.name}: {', '.join(runs) or 'no host'} runs it, and it names no test and no gap")
    if mode.gap is not None:
        if mode.gap.issue <= 0:
            found.append(f"{mode.name}: the gap names no issue")
        reached = [reach.test for reach in mode.tests if reach.level >= mode.gap.level]
        if reached:
            found.append(
                f"{mode.name}: {', '.join(reached)} reaches {mode.gap.level.name.lower()}; "
                f"close nixidae/nixidae#{mode.gap.issue} and remove the gap"
            )
    return found


def missing_test(reach: Reach) -> str | None:
    """Why *reach* names nothing under `pynixd/`, or None when its file and function exist."""
    path, _, function = reach.test.partition("::")
    source = ROOT / path
    if not source.is_file():
        return f"{reach.test}: no file {path}"
    if not function:
        return None
    tree = ast.parse(source.read_text(encoding="utf-8"))
    defined = {node.name for node in tree.body if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef)}
    return None if function in defined else f"{reach.test}: {path} defines no {function}"


def _load() -> tuple[dict[str, tuple[str, ...]], list[Mode]]:
    with MODES.open("rb") as file:
        return parse(tomllib.load(file))


BASE = Mode(
    store="managed",
    builds="here",
    hosts=("h",),
    target=(),
    tests=(Reach(test="t.py", level=Level.FUNCTIONAL),),
    gap=None,
)
AXES: dict[str, tuple[str, ...]] = {"store": ("managed",), "builds": ("here",)}


def test_the_scanner_finds_the_modes() -> None:
    """A store copy without the sources would pass every check below with nothing read."""
    axes, modes = _load()
    assert {"store", "builds"} == axes.keys()
    assert len(modes) >= 5
    assert any(mode.hosts for mode in modes)


def test_a_mode_a_host_runs_needs_a_test_or_a_gap() -> None:
    assert problems(BASE, AXES) == []
    assert problems(replace(BASE, tests=()), AXES) == ["managed/here: h runs it, and it names no test and no gap"]
    assert problems(replace(BASE, tests=(), gap=Gap(issue=7, level=Level.GUEST)), AXES) == []


def test_a_gap_goes_when_a_test_reaches_its_level() -> None:
    covered = replace(BASE, gap=Gap(issue=7, level=Level.FUNCTIONAL))
    assert problems(covered, AXES) == [
        "managed/here: t.py reaches functional; close nixidae/nixidae#7 and remove the gap"
    ]
    assert problems(replace(BASE, gap=Gap(issue=7, level=Level.CLUSTER)), AXES) == []


def test_an_axis_value_outside_the_axes_is_refused() -> None:
    assert problems(replace(BASE, store="bucket"), AXES) == ["bucket/here: store 'bucket' is not in [axes]"]


def test_a_named_test_must_exist() -> None:
    here = "tests/unit/test_modes.py"
    assert missing_test(Reach(test=f"{here}::test_a_named_test_must_exist", level=Level.FUNCTIONAL)) is None
    assert missing_test(Reach(test=here, level=Level.FUNCTIONAL)) is None
    assert missing_test(Reach(test=f"{here}::test_nothing", level=Level.FUNCTIONAL)) == (
        f"{here}::test_nothing: {here} defines no test_nothing"
    )
    assert missing_test(Reach(test="tests/none.py", level=Level.FUNCTIONAL)) == "tests/none.py: no file tests/none.py"


def test_each_mode_keeps_the_rules() -> None:
    axes, modes = _load()
    found = [problem for mode in modes for problem in problems(mode, axes)]
    names = [mode.name for mode in modes]
    found += [f"{name}: listed twice" for name in sorted(set(names)) if names.count(name) > 1]
    assert found == []


def test_each_named_test_exists() -> None:
    _axes, modes = _load()
    assert [why for mode in modes for reach in mode.tests if (why := missing_test(reach))] == []
