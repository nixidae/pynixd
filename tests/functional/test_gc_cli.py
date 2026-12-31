"""`pynixd gc` against a real daemon: what the dry-run foretells is what `--execute` does."""

from __future__ import annotations

import argparse
import json
import tempfile
from contextlib import asynccontextmanager
from pathlib import Path
from typing import TYPE_CHECKING

import anyio
import pytest
import structlog

from nix_daemon_protocol.ids import StoreId
from pynixd import Server
from pynixd.cli import gc as gc_cli, state as state_cli
from pynixd.connection import Connection
from pynixd.gc import Collector
from pynixd.serde import QueryPathInfoRequest, StorePath
from pynixd.store import local_store_for
from pynixd.store.engine_store import EngineStore
from pynixd.unix_socket import open_unix_connection
from pynixd.wire import UnixNixReader, UnixNixWriter
from pynixd_store.gc import GarbagePlanner
from tests.conftest import CLIENT_BIN, NIX_BIN, make_test_spec, run_subproc
from tests.functional.test_gc_max_age import _freeze_tracker, backdate_in

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

    from pynixd.daemon_extensions import PynixdCollectGarbageResponse
    from pynixd.gc import _Job

CAPACITY = 100 << 20
OVER = 60 << 20
EACH = 4 << 20
COUNT = 4


@pytest.fixture
async def daemon(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[tuple[Server, Path]]:
    """A daemon over four dead paths of 4 MiB, unused for 7 hours, on a disk that holds 60 of 100 MiB with them; its
    target is half."""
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
        gc_min_life=6 * 3600,
        gc_target_usage=0.5,
        gc_allow_execute=True,
    )
    # Not `tmp_path`: a unix socket path holds at most 107 bytes.
    with tempfile.TemporaryDirectory(prefix="pynixd-gc-cli-") as directory:
        path = Path(directory) / "sock"
        async with Server(
            stores={StoreId("local"): local_store_for(spec)}, unix_path=path, ssh_port=None, http_port=None
        ) as server:
            local = server.ctx.local_store
            assert isinstance(local, EngineStore)
            # Out of `gc_min_life`, which would keep each of them.
            await backdate_in(local.db, {str(p) for p in await local.engine.query_all_valid_paths()}, 7 * 3600)
            yield server, path


@pytest.fixture
def socket(daemon: tuple[Server, Path]) -> Path:
    return daemon[1]


@asynccontextmanager
async def _client(path: Path) -> AsyncIterator[Connection]:
    """One session, open for as long as the block."""
    link = await open_unix_connection(path)
    conn = Connection(UnixNixReader(link, identifier="test"), UnixNixWriter(link, identifier="test"), "test")
    await conn.connect()
    try:
        yield conn
    finally:
        await conn.close()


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

    async def asked_first(
        self: Collector, batch: list[str], job: _Job, counted: int | None = None
    ) -> PynixdCollectGarbageResponse:
        if not asked:
            asked.append(batch[-1])
            await run_subproc([CLIENT_BIN, "path-info", "--store", uri, batch[-1]], verbose=False)
        return await delete(self, batch, job, counted)

    monkeypatch.setattr(Collector, "_delete", asked_first)
    await _gc(socket, execute=True)

    # Three paths bring the disk under its target: the pass kept one of its three, and took the fourth in its place.
    assert json.loads(capsys.readouterr().out)["paths"] == 3
    await run_subproc([CLIENT_BIN, "path-info", "--store", uri, asked[0]], verbose=False)


async def test_an_open_session_keeps_what_it_named_through_every_pass(
    daemon: tuple[Server, Path], capsys: pytest.CaptureFixture[str]
) -> None:
    """`nix copy` names its closure, then reads the files itself for longer than an answer holds (nixidae/nixidae#2257)."""
    server, socket = daemon
    local = server.ctx.local_store
    assert isinstance(local, EngineStore)
    local.engine.asked.hold_seconds = 0
    # The last pass takes what the client named, so these uses must not become times.
    _freeze_tracker(server)
    store = {str(path) for path in await local.engine.query_all_valid_paths()}
    async with _client(socket) as copying:
        for path in store:
            assert (await copying.call(QueryPathInfoRequest(path=StorePath(path)))).valid
        await _gc(socket, execute=True)
        assert json.loads(capsys.readouterr().out)["paths"] == 0, "a pass over its target took a path in use"
        rc, _, _, said = await run_subproc(
            [CLIENT_BIN, "store", "delete", "--store", f"unix://{socket}", min(store)],
            verbose=False,
            expected_retcode=None,
        )
        assert rc != 0
        assert "in use by a connected client" in said
        assert {str(path) for path in await local.engine.query_all_valid_paths()} == store

    with anyio.fail_after(5):
        while local.engine.asked.held():  # noqa: ASYNC110 -- the server ends the session some turns after the close
            await anyio.sleep(0.01)
    await _gc(socket, execute=True)
    assert json.loads(capsys.readouterr().out)["paths"] == 3


async def test_a_draining_pynixd_roots_what_its_sessions_named(daemon: tuple[Server, Path]) -> None:
    """After a hand-over the successor collects, and it sees the old process's sessions only by their roots files."""
    server, socket = daemon
    local = server.ctx.local_store
    path = min(str(path) for path in await local.query_all_valid_paths())
    async with _client(socket) as client:
        await client.call(QueryPathInfoRequest(path=StorePath(path)))
        await server._root_held_paths()
        [proxy] = server.ctx.sessions.proxies()
        # The other file, of what the session named, ends with it.
        handed = next(name for name in proxy.temp_roots_names if name != local.holds_file(proxy.session))
        held = (local.layout.state_dir / "temproots" / handed).read_text()
    assert path in held


async def test_a_target_out_of_reach_keeps_what_was_used_a_short_time_ago(
    daemon: tuple[Server, Path], capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """dynhetz deleted 91,817 paths, the youngest used 41 s before, because all of them freed too little (#2362)."""
    server, socket = daemon
    local = server.ctx.local_store
    assert isinstance(local, EngineStore)
    local.engine.asked.hold_seconds = 0
    _freeze_tracker(server)
    paths = sorted(str(path) for path in await local.engine.query_all_valid_paths())
    old, recent = set(paths[:1]), set(paths[1:])
    await backdate_in(local.db, old, 7 * 3600)
    await backdate_in(local.db, recent, 60)

    with structlog.testing.capture_logs() as logs:
        await _gc(socket, execute=True)

    assert json.loads(capsys.readouterr().out)["paths"] == 1
    assert {str(path) for path in await local.engine.query_all_valid_paths()} == recent
    [event] = [entry for entry in logs if entry["event"] == "gc_target_out_of_reach"]
    assert event["recent_paths"] == len(recent)
    assert event["recent_bytes"] >= len(recent) * EACH
    shown = server.ctx.gc_activity.recent
    assert shown is not None
    assert (shown.paths, shown.bytes) == (event["recent_paths"], event["recent_bytes"])

    # The same store on a disk that counts as full at 54 %: the young ones go, down to that mark and not to the target.
    monkeypatch.setattr(local, "gc_full_usage", 0.54)
    await _gc(socket, execute=True)

    left = {str(path) for path in await local.engine.query_all_valid_paths()}
    assert left < recent
    assert len(left) == len(recent) - 1
    assert server.ctx.gc_activity.recent is None


async def test_a_large_path_in_its_minimum_life_outlives_small_older_ones(
    daemon: tuple[Server, Path], tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """By size times idle time the large path leads: 5 MiB for 5.9 hours against 4 MiB for 7."""
    server, socket = daemon
    local = server.ctx.local_store
    assert isinstance(local, EngineStore)
    local.engine.asked.hold_seconds = 0
    _freeze_tracker(server)
    old = {str(path) for path in await local.engine.query_all_valid_paths()}
    source = anyio.Path(tmp_path, "dead-large")
    await source.write_bytes(b"large" * (1 << 20))
    await run_subproc([CLIENT_BIN, "store", "add-path", "--store", f"unix://{socket}", str(source)], verbose=False)
    (large,) = {str(path) for path in await local.engine.query_all_valid_paths()} - old
    await backdate_in(local.db, old, 7 * 3600)
    await backdate_in(local.db, {large}, 59 * 360)

    await _gc(socket, execute=True)

    assert json.loads(capsys.readouterr().out)["paths"] == COUNT
    assert {str(path) for path in await local.engine.query_all_valid_paths()} == {large}
