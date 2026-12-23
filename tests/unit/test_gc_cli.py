"""The `gc` command lists what it plans when asked, and stays quiet otherwise.

A dry-run that names 22,000 paths is evidence only when the paths can be
saved and compared: the count and the bytes say how much, `--show-paths`
says what. The daemon answers the set; the flag only prints it.
"""

from __future__ import annotations

import argparse
import contextlib
import json
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, ClassVar

import pytest

from nix_daemon_protocol.logs import LogNext
from pynixd.cli import gc as gc_cli
from pynixd.daemon_extensions.pynixd_collect_garbage import PynixdCollectGarbageResponse
from pynixd.exceptions import BackendError
from pynixd.serde import StorePath

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

PATH_B = "/nix/store/11111111111111111111111111111111-b"
PATH_C = "/nix/store/22222222222222222222222222222222-c"


class _FakeStore:
    """A daemon that planned two paths, and nothing else."""

    refusal: ClassVar[str | None] = None

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        self.request: Any = None

    async def start(self, **kwargs: Any) -> None:
        return None

    async def call(self, request: Any, *, raise_on_error: bool, sink: Any) -> PynixdCollectGarbageResponse:
        self.request = request
        assert raise_on_error
        if self.refusal is not None:
            raise BackendError(self.refusal)
        await sink.send(LogNext(text="deleted 1 of 2 paths so far\n"))
        return PynixdCollectGarbageResponse(
            store_paths={StorePath(PATH_C), StorePath(PATH_B)},
            bytes=30,
        )

    async def close(self) -> None:
        return None


def _args(monkeypatch: pytest.MonkeyPatch, **kwargs: Any) -> argparse.Namespace:
    """`_gc_main` with the daemon and the settings faked out."""

    @contextlib.asynccontextmanager
    async def open_pynixd(*args: Any) -> AsyncIterator[_FakeStore]:
        yield _FakeStore()

    monkeypatch.setattr(gc_cli, "open_pynixd", open_pynixd)
    monkeypatch.setattr(gc_cli, "load_settings", lambda: SimpleNamespace(unix_path="/sock"))
    monkeypatch.setattr(gc_cli, "setup_logging", lambda settings: None)
    fields = {"execute": False, "limit": None, "show_paths": False, "json": False, "socket": None}
    fields.update(kwargs)
    return argparse.Namespace(**fields)


def test_a_store_name_is_refused() -> None:
    """The daemon collects its local store alone: a name it would ignore must not parse (nixidae/nixidae#2015)."""
    parser = argparse.ArgumentParser()
    gc_cli.register(parser.add_subparsers())

    assert parser.parse_args(["gc", "--execute"]).execute
    with pytest.raises(SystemExit):
        parser.parse_args(["gc", "--store", "local"])


@pytest.mark.anyio
async def test_show_paths_lists_every_planned_path_sorted(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """The set, sorted: a cohort that can be saved and diffed later."""
    await gc_cli._gc_main(_args(monkeypatch, show_paths=True))

    out = capsys.readouterr().out.splitlines()
    assert out[0] == PATH_B
    assert out[1] == PATH_C
    assert out[2].startswith("dry-run: 2 paths, up to 30 bytes")


@pytest.mark.anyio
async def test_paths_stay_quiet_by_default(monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    """Count and bytes only: the flag is what names names."""
    await gc_cli._gc_main(_args(monkeypatch))

    out = capsys.readouterr().out
    assert out.startswith("dry-run: 2 paths, up to 30 bytes")
    assert "/nix/store" not in out


GIB = 1 << 30


def _planned(**fields: Any) -> PynixdCollectGarbageResponse:
    return PynixdCollectGarbageResponse(
        **{
            "store_paths": {StorePath(PATH_B), StorePath(PATH_C)},
            "bytes": 9 * GIB,
            "may_execute": True,
            "would_take": 2,
            "would_free": 9 * GIB,
            **fields,
        }
    )


@pytest.mark.parametrize(
    ("fields", "says"),
    [
        ({"may_execute": False}, "refused, the store does not set gc_allow_execute"),
        ({}, "all 2 paths"),
        ({"store_paths": set(), "bytes": 0, "would_take": 0, "would_free": 0}, "nothing"),
        (
            {"used": 74 * GIB, "capacity": 100 * GIB, "has_target": True, "target_used": 70 * GIB}
            | {"would_take": 1, "would_free": 4 * GIB},
            "1 paths, about 4.0 GiB, to go from 74.0% to 70.0% used",
        ),
        (
            {"used": 61 * GIB, "capacity": 100 * GIB, "has_target": True, "target_used": 70 * GIB}
            | {"would_take": 0, "would_free": 0},
            "no paths, 61.0% used is not over the target of 70.0%",
        ),
        (
            {"used": 95 * GIB, "capacity": 100 * GIB, "has_target": True, "target_used": 70 * GIB},
            "2 paths, about 9.0 GiB, to go from 95.0% to 86.0% used, over the target of 70.0%",
        ),
    ],
)
def test_a_dry_run_says_what_an_execute_takes(fields: dict[str, Any], says: str) -> None:
    """The plan is every droppable path, and an execute stops at the target (nixidae/nixidae#2017)."""
    assert gc_cli.dry_run_lines(_planned(**fields))[1] == f"--execute now: {says}"


def test_a_dry_run_names_what_stays_although_it_is_dead() -> None:
    lines = gc_cli.dry_run_lines(_planned(dead_bytes=20 * GIB, held_back=7))
    assert lines[2:] == [
        "dead in all: up to 20.0 GiB, with the paths used too recently or held back",
        "held back: 7 paths that the cold tier does not hold yet",
    ]


@pytest.mark.anyio
async def test_json_is_the_whole_of_stdout(monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    await gc_cli._gc_main(_args(monkeypatch, json=True, show_paths=True))

    result = json.loads(capsys.readouterr().out)
    assert (result["action"], result["paths"], result["bytes"]) == ("dry-run", 2, 30)
    assert result["store_paths"] == [PATH_B, PATH_C]
    assert result["capacity_bytes"] is None


@pytest.mark.anyio
async def test_the_daemon_lines_go_to_stderr(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Progress as it arrives, and stdout for the result alone (nixidae/nixidae#2016)."""
    await gc_cli._gc_main(_args(monkeypatch))

    said = capsys.readouterr()
    assert said.err.splitlines() == ["deleted 1 of 2 paths so far"]
    assert "so far" not in said.out


@pytest.mark.anyio
async def test_a_refusal_exits_with_the_daemon_words(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """A refused pass is a failure, not a pass that found nothing."""
    monkeypatch.setattr(_FakeStore, "refusal", "collector EXECUTE is not permitted")
    with pytest.raises(SystemExit, match="pynixd gc: error: collector EXECUTE is not permitted"):
        await gc_cli._gc_main(_args(monkeypatch, execute=True))

    assert capsys.readouterr().out == ""
