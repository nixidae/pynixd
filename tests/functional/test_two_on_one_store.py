"""Two pynixd serve one store with files, as a node builder beside the node's pynixd does (nixidae/nixidae#2310).

Both run in this process: `flock` conflicts between two open files of one process as between two processes.
"""

from __future__ import annotations

import os
import socket
from contextlib import asynccontextmanager, contextmanager
from typing import TYPE_CHECKING, Final

import anyio
import pytest
from structlog.testing import capture_logs

from nix_daemon_protocol.ids import StoreId
from pynixd import Server
from pynixd.store import Store, local_store_for, start_check
from pynixd_store import unclean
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


def _crashed(tmp_path: Path) -> Path:
    """What a crash leaves: a marker that no process holds."""
    marker = tmp_path / "store/nix/var/nix" / unclean.MARKERS / "1-dead"
    marker.write_text("100\n")
    return marker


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


async def test_a_start_after_a_crash_checks_once(tmp_path: Path) -> None:
    async with _serve(tmp_path, "node") as node:
        damaged, good = await _add(node, tmp_path, "damaged"), await _add(node, tmp_path, "good")
    _damage(tmp_path, damaged)
    marker = _crashed(tmp_path)
    with capture_logs() as logs:
        async with _serve(tmp_path, "node") as node, _serve(tmp_path, "builder") as builder:
            assert good in await _valid(builder)
            assert damaged not in await _valid(node)
    checks = [entry for entry in logs if entry["event"] == "unclean_stop_checked"]
    assert [entry["removed"] for entry in checks] == [[damaged]]
    assert not marker.exists()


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


async def test_a_start_with_no_store_directory_leaves_the_check_to_the_next(tmp_path: Path) -> None:
    """Nor does a second pynixd beside that one take the marker: it leaves the check to the first."""
    async with _serve(tmp_path, "node") as node:
        damaged, good = await _add(node, tmp_path, "damaged"), await _add(node, tmp_path, "good")
    _damage(tmp_path, damaged)
    marker = _crashed(tmp_path)
    store_dir, mounted = tmp_path / "store/nix/store", tmp_path / "elsewhere"
    store_dir.rename(mounted)
    store_dir.mkdir()
    async with _serve(tmp_path, "node"), _serve(tmp_path, "builder"):
        pass
    assert marker.exists()

    (store_dir / ".links").rmdir()
    store_dir.rmdir()
    mounted.rename(store_dir)
    async with _serve(tmp_path, "node") as node:
        assert await _valid(node) == {good}
    assert not marker.exists()
