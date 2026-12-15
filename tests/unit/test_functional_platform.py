"""The functional suite skips off Linux, at collection (nixidae/nixidae#402)."""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING, cast

import pytest

from tests.functional import conftest

if TYPE_CHECKING:
    from _pytest.mark.structures import MarkDecorator


class _Item:
    def __init__(self, path: Path) -> None:
        self.path = path
        self.markers: list[MarkDecorator] = []

    def add_marker(self, marker: MarkDecorator) -> None:
        self.markers.append(marker)


def _collect(monkeypatch: pytest.MonkeyPatch, platform: str) -> tuple[_Item, _Item]:
    monkeypatch.setattr("sys.platform", platform)
    functional = _Item(Path("tests/functional/test_x.py"))
    unit = _Item(Path("tests/unit/test_y.py"))
    conftest.pytest_collection_modifyitems(cast("list[pytest.Item]", [functional, unit]))
    return functional, unit


def test_darwin_skips_the_functional_suite_with_the_reason(monkeypatch: pytest.MonkeyPatch) -> None:
    functional, unit = _collect(monkeypatch, "darwin")
    assert [m.name for m in functional.markers] == ["skip"]
    assert functional.markers[0].kwargs["reason"] == conftest.OFF_LINUX
    assert unit.markers == []


def test_linux_runs_the_functional_suite(monkeypatch: pytest.MonkeyPatch) -> None:
    functional, _ = _collect(monkeypatch, "linux")
    assert functional.markers == []
