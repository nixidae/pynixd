"""`pynixd roots` prints what each group of roots keeps, by exclusive bytes.

The daemon attributes; the command sorts, slices and words it. stdout is
the report alone, and `--json` is every row.
"""

from __future__ import annotations

import argparse
import contextlib
import json
import time
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any

import pytest

from nix_daemon_protocol.logs import LogNext
from pynixd.cli import roots as roots_cli
from pynixd.daemon_extensions.pynixd_roots_report import (
    PynixdRootsReportRequest,
    PynixdRootsReportResponse,
    RootsReportGroup,
    RootsReportRow,
)
from pynixd.exceptions import BackendError

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

LONG = "gcroot:/home/user/a/deep/directory/whose/name/passes/the/old/column/result"
NOW = int(time.time())
ROWS = [
    RootsReportRow(
        label="small", group="other links", full_paths=2, full_bytes=1500, exclusive_paths=1, exclusive_bytes=1000
    ),
    RootsReportRow(
        label=LONG,
        since=NOW - 3 * 86400 - 60,
        matched=True,
        full_paths=5,
        full_bytes=3_221_225_472,
        exclusive_paths=4,
        exclusive_bytes=2_147_483_648,
    ),
    RootsReportRow(
        label="mid", full_paths=3, full_bytes=2_147_483_648, exclusive_paths=2, exclusive_bytes=1_610_612_736
    ),
]
GROUPS = [
    RootsReportGroup(name="other links", roots=1, exclusive_bytes=1000),
    RootsReportGroup(name="system generations", roots=216, since=NOW - 7200, exclusive_paths=9, exclusive_bytes=2048),
]


class _FakeStore:
    """A daemon with three attributed roots."""

    def __init__(self, refusal: str | None = None) -> None:
        self.request: Any = None
        self.refusal = refusal

    async def call(self, request: Any, *, raise_on_error: bool, sink: Any) -> PynixdRootsReportResponse:
        assert raise_on_error
        self.request = request
        await sink.send(LogNext(text="reading the roots"))
        if self.refusal is not None:
            raise BackendError(self.refusal)
        return PynixdRootsReportResponse(rows=list(ROWS), groups=list(GROUPS), freed_paths=4, freed_bytes=2_147_483_648)


async def _roots(monkeypatch: pytest.MonkeyPatch, *argv: str, store: _FakeStore | None = None) -> _FakeStore:
    """The command as the shell runs it, with the daemon and the settings faked out."""
    daemon = store or _FakeStore()

    @contextlib.asynccontextmanager
    async def open_pynixd(*args: Any) -> AsyncIterator[_FakeStore]:
        yield daemon

    monkeypatch.setattr(roots_cli, "open_pynixd", open_pynixd)
    monkeypatch.setattr(roots_cli, "load_settings", lambda: SimpleNamespace(unix_path="/sock"))
    monkeypatch.setattr(roots_cli, "setup_logging", lambda settings: None)
    parser = argparse.ArgumentParser()
    roots_cli.register(parser.add_subparsers())
    await roots_cli._roots_main(parser.parse_args(["roots", *argv]))
    return daemon


@pytest.mark.anyio
async def test_the_default_is_a_row_per_group(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Roots that share their paths rank near zero alone, so the group is what shows them (nixidae/nixidae#2019)."""
    store = await _roots(monkeypatch)

    assert store.request == PynixdRootsReportRequest()
    said = capsys.readouterr()
    assert said.err == "reading the roots\n"
    lines = said.out.splitlines()
    assert lines[0].split() == ["EXCLUSIVE", "EXCL_PATHS", "FULL", "PATHS", "AGE", "ROOT"]
    assert lines[1].split() == ["2K", "9", "0B", "0", "2h", "system", "generations", "(216)"]
    assert lines[2].split()[-3:] == ["other", "links", "(1)"]
    assert len(lines) == 3


@pytest.mark.anyio
async def test_expand_is_a_row_per_root_and_a_long_label_moves_no_column(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    await _roots(monkeypatch, "--expand")

    lines = capsys.readouterr().out.splitlines()
    assert lines[1].split() == ["2G", "4", "3G", "5", "3d", LONG]
    assert lines[2].split() == ["1.5G", "2", "2G", "3", "-", "mid"]
    assert lines[3].split() == ["1000B", "1", "1.5K", "2", "-", "small"]
    assert {line.index(name) for line, name in zip(lines[1:], (LONG, "mid", "small"), strict=True)} == {
        lines[0].index("ROOT")
    }


@pytest.mark.anyio
async def test_a_group_shows_its_roots_and_who_holds_them(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """A process root is a number without the command behind it (nixidae/nixidae#2018)."""
    row = RootsReportRow(label="proc:run-7.scope:41", group="other links", detail="python -m pytest (and 3 more)")
    monkeypatch.setitem(globals(), "ROWS", [*ROWS, row])
    await _roots(monkeypatch, "--group", "other links")

    lines = capsys.readouterr().out.splitlines()
    assert len(lines) == 3
    assert lines[1].endswith("  small")
    assert lines[2].endswith("  proc:run-7.scope:41  python -m pytest (and 3 more)")


@pytest.mark.anyio
async def test_an_unknown_group_names_the_known_ones(monkeypatch: pytest.MonkeyPatch) -> None:
    with pytest.raises(SystemExit, match="no group 'procs'; the groups are other links, system generations"):
        await _roots(monkeypatch, "--group", "procs")


@pytest.mark.anyio
async def test_top_slices_after_sorting_and_says_so(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    await _roots(monkeypatch, "--expand", "--top", "1")

    lines = capsys.readouterr().out.splitlines()
    assert lines[1].endswith(LONG)
    assert lines[2:] == ["2 more; --top shows them"]


@pytest.mark.anyio
async def test_a_what_if_names_what_goes_and_which_roots(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    store = await _roots(monkeypatch, "--without", "*/result", "--older-than", "2d")

    assert store.request == PynixdRootsReportRequest(without=["*/result"], has_older_than=True, older_than=2 * 86400)
    lines = capsys.readouterr().out.splitlines()
    assert lines[0] == "without these 1 roots: 4 paths go dead, up to 2G"
    assert lines[2].endswith(LONG)
    assert len(lines) == 3


@pytest.mark.anyio
async def test_json_is_every_row_whatever_top_says(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    await _roots(monkeypatch, "--json", "--top", "1", "--older-than", "1h")

    report = json.loads(capsys.readouterr().out)
    assert [row["label"] for row in report["roots"]] == [LONG, "mid", "small"]
    assert report["roots"][1]["since"] is None
    assert [group["name"] for group in report["groups"]] == ["system generations", "other links"]
    assert report["without"] == {"roots": 1, "paths": 4, "bytes": 2_147_483_648}


@pytest.mark.anyio
async def test_a_refusal_exits_with_the_daemon_words(monkeypatch: pytest.MonkeyPatch) -> None:
    with pytest.raises(SystemExit, match="pynixd roots: error: not for you"):
        await _roots(monkeypatch, store=_FakeStore("not for you"))


@pytest.mark.parametrize("text", ["14", "d", "1.5d", "-1d", "14y"])
def test_an_age_needs_a_count_and_a_unit(text: str) -> None:
    with pytest.raises(ValueError, match=text):
        roots_cli.duration(text)


def test_top_refuses_zero() -> None:
    """A count that shows nothing is a mistake, not a report."""
    with pytest.raises(SystemExit):
        roots_cli.roots_main(argparse.Namespace(top=0))
