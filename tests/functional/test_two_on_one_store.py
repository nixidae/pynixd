"""Two pynixd serve one store with files, as a node builder beside the node's pynixd does (nixidae/nixidae#2310).

Both run in this process: `flock` conflicts between two open files of one process as between two processes.
"""

from __future__ import annotations

import os
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING

import pytest
from structlog.testing import capture_logs

from nix_daemon_protocol.ids import StoreId
from pynixd import Server
from pynixd.store import Store, local_store_for
from pynixd_store import unclean
from tests._conftest.nix_config import for_test_store
from tests.conftest import NIX_BIN, make_test_spec, run_subproc

if TYPE_CHECKING:
    from collections.abc import AsyncIterator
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
