"""Two pynixd serve one store with files, as a node builder beside the node's pynixd does (nixidae/nixidae#2310).

Both run in this process: `flock` conflicts between two open files of one process as between two processes.
"""

from __future__ import annotations

import os
import socket
import sqlite3
from contextlib import asynccontextmanager, closing, contextmanager
from typing import TYPE_CHECKING, Any, Final

import anyio
import pytest
from structlog.testing import capture_logs

from nix_daemon_protocol.ids import StoreId
from nix_daemon_protocol.store_path import StorePath
from pynixd import Server
from pynixd.store import Store, local_store_for, start_check
from pynixd.store.engine_store import EngineStore
from pynixd_store import background_sync, unclean
from pynixd_store.engine import StoreEngine
from tests._conftest.nix_config import for_test_store
from tests.conftest import NIX_BIN, make_test_spec, run_subproc

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Iterator
    from pathlib import Path

pytestmark = pytest.mark.anyio


@asynccontextmanager
async def _serve(tmp_path: Path, name: str) -> AsyncIterator[str]:
    root, socket = tmp_path / "store", tmp_path / f"{name}.sock"
    spec = make_test_spec(
        store_id="local",
        store_path=root,
        no_probe=True,
        managed=True,
        nix_config=for_test_store(substituters=()),
        # Under a lease the second one is a standby: it waits for the first to end.
        postgres=None,
    )
    stores: dict[StoreId, Store] = {StoreId("local"): local_store_for(spec)}
    async with Server(stores=stores, unix_path=socket, ssh_port=None, http_port=None):
        yield f"unix://{socket}?root={root}"


async def _add(url: str, tmp_path: Path, name: str) -> str:
    source = tmp_path / "files" / name
    source.parent.mkdir(exist_ok=True)
    source.write_text(f"{name}\n")  # noqa: ASYNC240 -- test setup
    _rc, out, _err, _both = await run_subproc([NIX_BIN, "store", "add-path", "--store", url, str(source)])
    return out.strip()


async def _valid(url: str) -> set[str]:
    _rc, out, _err, _both = await run_subproc([NIX_BIN, "path-info", "--store", url, "--all"])
    return set(out.split())


def _marker(tmp_path: Path) -> Path:
    return tmp_path / "store/nix/var/nix" / unclean.MARKERS / "1-dead"


def _crashed(tmp_path: Path, *, older: bool = False) -> None:
    """What a machine that stopped leaves: a row for each path that no step covered; of an *older* pynixd, a marker."""
    if older:
        _marker(tmp_path).write_text("100\n")
        return
    with closing(sqlite3.connect(tmp_path / "store/nix/var/nix/db/db.sqlite")) as db, db:
        db.execute("INSERT INTO PynixdUnsynced (id) SELECT id FROM ValidPaths")


def _rows(tmp_path: Path) -> int:
    with closing(sqlite3.connect(tmp_path / "store/nix/var/nix/db/db.sqlite")) as db:
        return int(db.execute("SELECT count(*) FROM PynixdUnsynced").fetchone()[0])


def _damage(tmp_path: Path, path: str) -> None:
    file = tmp_path / "store" / path.removeprefix("/")
    file.chmod(0o644)
    os.truncate(file, 0)


async def test_a_start_beside_a_live_one_checks_nothing(tmp_path: Path) -> None:
    """The damaged file stands for a path the check would take: with the machine up, no start may judge it."""
    with capture_logs() as logs:
        async with _serve(tmp_path, "node") as node:
            path = await _add(node, tmp_path, "from-node")
            _damage(tmp_path, path)
            async with _serve(tmp_path, "builder") as builder:
                assert path in await _valid(builder)
                other = await _add(builder, tmp_path, "from-builder")
            assert {path, other} <= await _valid(node)
            assert unclean.find(tmp_path / "store/nix/var/nix").live, "the builder's clean stop took the node's marker"
    assert "unclean_stop_checked" not in {entry["event"] for entry in logs}


@pytest.mark.parametrize("older", [False, True])
async def test_a_start_after_a_crash_checks_once(tmp_path: Path, older: bool) -> None:
    async with _serve(tmp_path, "node") as node:
        damaged, good = await _add(node, tmp_path, "damaged"), await _add(node, tmp_path, "good")
    _damage(tmp_path, damaged)
    _crashed(tmp_path, older=older)
    with capture_logs() as logs:
        async with _serve(tmp_path, "node") as node, _serve(tmp_path, "builder") as builder:
            assert good in await _valid(builder)
            assert damaged not in await _valid(node)
    checks = [entry for entry in logs if entry["event"] == "unclean_stop_checked"]
    assert [(entry["removed"], entry["paths"]) for entry in checks] == [([damaged], 2)]
    assert not _marker(tmp_path).exists()
    assert _rows(tmp_path) == 0


EXTENDED: Final = b"EXTEND_TIMEOUT_USEC=1800000000"


@contextmanager
def _systemd(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[socket.socket]:
    with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as manager:
        manager.bind(str(tmp_path / "notify"))
        manager.settimeout(0)
        monkeypatch.setenv("NOTIFY_SOCKET", str(tmp_path / "notify"))
        yield manager


async def test_a_check_asks_systemd_for_time_at_each_path(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A check of six hours of paths was ended after 90 s, again and again (nixidae/nixidae#2404)."""
    async with _serve(tmp_path, "node") as node:
        await _add(node, tmp_path, "one")
        await _add(node, tmp_path, "two")
    _crashed(tmp_path)
    monkeypatch.setattr(start_check, "_EXTEND_EVERY", 0)
    with _systemd(tmp_path, monkeypatch) as manager:
        async with _serve(tmp_path, "node"):
            pass
        # Before the listing, after it, and after each of the two paths.
        assert [manager.recv(64) for _ in range(4)] == [EXTENDED] * 4
        with pytest.raises(BlockingIOError):
            manager.recv(64)


async def test_a_start_that_waits_for_another_check_asks_for_time(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def start() -> None:
        async with _serve(tmp_path, "node"):
            pass

    state_dir = tmp_path / "store/nix/var/nix"
    state_dir.mkdir(parents=True)
    with _systemd(tmp_path, monkeypatch) as manager:
        async with anyio.create_task_group() as tasks, unclean.checking(state_dir):
            tasks.start_soon(start)
            with anyio.fail_after(20):
                await anyio.wait_readable(manager)
            assert manager.recv(64) == EXTENDED


@pytest.mark.parametrize("older", [False, True])
async def test_a_start_with_no_store_directory_leaves_the_check_to_the_next(tmp_path: Path, older: bool) -> None:
    """Nor does a second pynixd beside that one, or a clean stop of either, forget what is to check."""
    async with _serve(tmp_path, "node") as node:
        damaged, good = await _add(node, tmp_path, "damaged"), await _add(node, tmp_path, "good")
    _damage(tmp_path, damaged)
    _crashed(tmp_path, older=older)
    store_dir, mounted = tmp_path / "store/nix/store", tmp_path / "elsewhere"
    store_dir.rename(mounted)
    store_dir.mkdir()
    async with _serve(tmp_path, "node"), _serve(tmp_path, "builder"):
        pass
    # With the row that stops each step.
    assert (_marker(tmp_path).exists(), _rows(tmp_path)) == ((True, 1) if older else (False, 3))

    (store_dir / ".links").rmdir()
    store_dir.rmdir()
    mounted.rename(store_dir)
    async with _serve(tmp_path, "node") as node:
        assert await _valid(node) == {good}
    assert not _marker(tmp_path).exists()
    assert _rows(tmp_path) == 0


@pytest.mark.parametrize("fails", [False, True])
async def test_the_marker_of_an_older_pynixd_stays_until_its_paths_are_on_the_disk(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, fails: bool
) -> None:
    """That process was killed, and the machine went on. So the check reads its paths from memory, and none has a row."""
    async with _serve(tmp_path, "node") as node:
        await _add(node, tmp_path, "good")
    _crashed(tmp_path, older=True)
    marker: list[bool] = []

    def syncfs(_fd: int, _directory: Path) -> None:
        marker.append(_marker(tmp_path).exists())
        if fails:
            raise OSError(5, "Input/output error")

    monkeypatch.setattr(background_sync, "sync_filesystem_of", syncfs)
    async with _serve(tmp_path, "node"):
        assert marker == [True], "the marker went before the syncfs, or there was none"
        assert _marker(tmp_path).exists() == fails


async def test_a_path_that_synced_itself_has_no_row_and_one_placed_by_another_program_has(tmp_path: Path) -> None:
    """The mode is ``path``: pynixd syncs what it writes. An in-place substituter writes the files on its own."""
    spec = make_test_spec(
        store_id="local",
        store_path=tmp_path / "store",
        no_probe=True,
        managed=True,
        nix_config=for_test_store(substituters=()).model_copy(update={"fsync_metadata": True}),
        postgres=None,
    )
    store = local_store_for(spec)
    assert isinstance(store, EngineStore)
    async with Server(stores={StoreId("local"): store}, unix_path=tmp_path / "s", ssh_port=None, http_port=None):
        url = f"unix://{tmp_path / 's'}?root={tmp_path / 'store'}"
        path = await _add(url, tmp_path, "synced")
        assert _rows(tmp_path) == 0
        info = await store.query_path_info(StorePath(path=path))
        assert info is not None
        await store.engine.invalidate_path(path)
        await store.router.register_in_place([info], dont_check_sigs=True)
        assert _rows(tmp_path) == 1
    assert _rows(tmp_path) == 0, "the last step ran after the database closed, or not at all"


@pytest.mark.parametrize("killed", ["the checker", "a waiter"])
async def test_a_start_that_dies_leaves_the_check_to_one_that_waits(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, killed: str
) -> None:
    """The checker's lock goes with it. A start that waited finds no other pynixd, and checks."""
    async with _serve(tmp_path, "node") as node:
        damaged = await _add(node, tmp_path, "damaged")
    _damage(tmp_path, damaged)
    _crashed(tmp_path)
    checks: list[anyio.Event] = []
    check = StoreEngine.check_after_unclean_stop

    async def held(engine: StoreEngine, *args: Any) -> Any:  # noqa: ANN401 -- as the method it wraps
        checks.append(anyio.Event())
        await checks[-1].wait()
        return await check(engine, *args)

    monkeypatch.setattr(StoreEngine, "check_after_unclean_stop", held)
    scopes = [anyio.CancelScope() for _ in range(3)]
    serving: list[int] = []
    done = anyio.Event()

    async def start(number: int) -> None:
        with scopes[number]:
            async with _serve(tmp_path, f"s{number}") as url:
                assert damaged not in await _valid(url)
                serving.append(number)
                await done.wait()

    with anyio.fail_after(60):
        async with anyio.create_task_group() as tasks:
            tasks.start_soon(start, 0)
            while not checks:
                await anyio.sleep(0.01)  # The start of a server has no event for its check.
            tasks.start_soon(start, 1)
            tasks.start_soon(start, 2)
            await anyio.sleep(1)
            assert (len(checks), serving) == (1, [])
            if killed == "the checker":
                scopes[0].cancel()
                while len(checks) < 2:
                    await anyio.sleep(0.01)
            else:
                scopes[2].cancel()
            checks[-1].set()
            while len(serving) < 2:
                await anyio.sleep(0.01)
            done.set()
    assert len(checks) == (2 if killed == "the checker" else 1)
