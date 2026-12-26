"""`pynixd gc` against a real daemon: what the dry-run foretells is what `--execute` does."""

from __future__ import annotations

import argparse
import json
import tempfile
from pathlib import Path
from typing import TYPE_CHECKING

import anyio
import pytest

from nix_daemon_protocol.ids import StoreId
from pynixd import Server
from pynixd.cli import gc as gc_cli, state as state_cli
from pynixd.gc import Collector
from pynixd.store import local_store_for
from pynixd_store.gc import GarbagePlanner
from tests.conftest import CLIENT_BIN, NIX_BIN, make_test_spec, run_subproc

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

    from pynixd.daemon_extensions import PynixdCollectGarbageResponse
    from pynixd.gc import _Job

CAPACITY = 100 << 20
OVER = 60 << 20
EACH = 4 << 20
COUNT = 4


@pytest.fixture
async def socket(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[Path]:
    """A daemon over four dead paths of 4 MiB, on a disk that holds 60 of 100 MiB with them; its target is half."""
    store_path = tmp_path / "store"
    await anyio.Path(store_path).mkdir()
    for index in range(COUNT):
        source = anyio.Path(tmp_path, f"dead-{index}")
        await source.write_bytes(bytes([index + 1]) * EACH)
        await run_subproc([str(NIX_BIN), "store", "add-path", "--store", str(store_path), str(source)], verbose=False)

    def usage(planner: GarbagePlanner) -> tuple[int, int]:
        assert planner.real_store_dir is not None
        held = sum(path.stat().st_size for path in planner.real_store_dir.glob("*-dead-*"))
        return OVER - COUNT * EACH + held, CAPACITY

    monkeypatch.setattr(GarbagePlanner, "disk_usage", usage)
    # The command's own setup caches loggers for the process, and no later test captures them again.
    monkeypatch.setattr(gc_cli, "setup_logging", lambda settings: None)
    monkeypatch.setattr(state_cli, "setup_logging", lambda settings: None)
    spec = make_test_spec(
        store_id="local",
        store_path=store_path,
        no_probe=True,
        postgres=None,
        gc_max_age=10**9,
        gc_target_usage=0.5,
        gc_allow_execute=True,
    )
    # Not `tmp_path`: a unix socket path holds at most 107 bytes.
    with tempfile.TemporaryDirectory(prefix="pynixd-gc-cli-") as directory:
        path = Path(directory) / "sock"
        async with Server(
            stores={StoreId("local"): local_store_for(spec)}, unix_path=path, ssh_port=None, http_port=None
        ):
            yield path


async def _gc(socket: Path, *, execute: bool = False, as_json: bool = True) -> None:
    await gc_cli._gc_main(
        argparse.Namespace(execute=execute, limit=None, show_paths=False, json=as_json, socket=socket)
    )


async def test_an_execute_takes_what_the_dry_run_foretold(socket: Path, capsys: pytest.CaptureFixture[str]) -> None:
    """Four paths may go; three bring the disk under its target; three go, and the next dry-run foretells none."""
    await _gc(socket)
    planned = json.loads(capsys.readouterr().out)
    assert planned["paths"] == COUNT
    assert planned["execute"]["permitted"]
    assert planned["execute"]["paths"] == 3
    assert planned["execute"]["bytes"] >= OVER - CAPACITY // 2
    assert (planned["used_bytes"], planned["target_bytes"]) == (OVER, CAPACITY // 2)

    await _gc(socket, execute=True)
    said = capsys.readouterr()
    done = json.loads(said.out)
    assert (done["action"], done["paths"]) == ("execute", 3)
    lines = said.err.splitlines()
    assert sum(line.startswith("volatile veto") for line in lines) == 1
    assert any(line.startswith("target: the first 3 paths free about") for line in lines)
    assert any(line == "deleting 3 paths" for line in lines)
    assert not any(line.startswith("deleting '") for line in lines)

    await _gc(socket, as_json=False)
    after = capsys.readouterr().out.splitlines()
    assert after[0] == "dry-run: no paths eligible"
    assert after[1].startswith("--execute now: no paths, ")
    assert after[2].startswith("dead in all: up to 4.0 MiB")

    await state_cli._state_main(argparse.Namespace(section=["gc"], federated=False, json=True, socket=socket))
    state = json.loads(capsys.readouterr().out)["gc"]
    assert state["running"] == []
    assert state["last"]["paths"] == 3
    assert state["target_percent"] == 50


async def test_a_path_a_client_asked_about_after_the_plan_can_still_be_copied(
    socket: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """A substituting client reads the path info, and copies later: a pass between the two leaves the path (nixidae/nixidae#2219)."""
    uri = f"unix://{socket}"
    delete = Collector._delete
    asked: list[str] = []

    async def asked_first(self: Collector, batch: list[str], job: _Job) -> PynixdCollectGarbageResponse:
        if not asked:
            asked.append(batch[-1])
            await run_subproc([CLIENT_BIN, "path-info", "--store", uri, batch[-1]], verbose=False)
        return await delete(self, batch, job)

    monkeypatch.setattr(Collector, "_delete", asked_first)
    await _gc(socket, execute=True)

    # Three paths bring the disk under its target: the pass kept one of its three, and took the fourth in its place.
    assert json.loads(capsys.readouterr().out)["paths"] == 3
    await run_subproc([CLIENT_BIN, "path-info", "--store", uri, asked[0]], verbose=False)
