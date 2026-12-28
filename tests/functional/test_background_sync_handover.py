"""A store in the ``background`` sync mode hands over to a new process: docs/design/unsynced-paths.md.

Both processes run here, as in ``test_two_on_one_store.py``: the new one starts beside the old one, and the old one
stops. Its paths skipped their own sync, so each has a row in ``PynixdUnsynced`` until a step of either one.
"""

from __future__ import annotations

import sqlite3
from contextlib import asynccontextmanager, closing
from typing import TYPE_CHECKING

import anyio
import anyio.abc
import pytest
from structlog.testing import capture_logs

from nix_daemon_protocol.ids import StoreId
from pynixd import Server
from pynixd.store import Store, local_store_for
from pynixd_store import add, background_sync, gc, unclean
from pynixd_store.builder import local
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
        nix_config=for_test_store(substituters=()).model_copy(update={"fsync_metadata": True, "trusted_users": ["*"]}),
        postgres=None,
        sync="background",
    )
    stores: dict[StoreId, Store] = {StoreId("local"): local_store_for(spec)}
    async with Server(stores=stores, unix_path=socket, ssh_port=None, http_port=None):
        yield f"unix://{socket}?root={root}"


async def _add(url: str, tmp_path: Path, name: str) -> str:
    source = tmp_path / "files" / name
    source.parent.mkdir(exist_ok=True)
    source.write_text(f"{name}\n")  # noqa: ASYNC240 -- test setup
    rc, out, err, _both = await run_subproc([NIX_BIN, "store", "add-path", "--store", url, str(source)])
    assert rc == 0, err
    return out.strip()


def _unsynced(tmp_path: Path) -> set[str]:
    with closing(sqlite3.connect(tmp_path / "store/nix/var/nix/db/db.sqlite")) as db:
        rows = db.execute("SELECT v.path FROM PynixdUnsynced u LEFT JOIN ValidPaths v ON v.id = u.id")
        return {str(path) for (path,) in rows}


async def test_the_old_process_leaves_no_path_that_nobody_synced(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    at_syncfs: list[set[str]] = []
    own_syncs: list[Path] = []
    real = gc.sync_filesystem_of

    def recorded(fd: int, directory: Path) -> None:
        at_syncfs.append(_unsynced(tmp_path))
        real(fd, directory)

    monkeypatch.setattr(background_sync, "sync_filesystem_of", recorded)
    monkeypatch.setattr(add, "sync_store_path", own_syncs.append)

    stop, stopped = anyio.Event(), anyio.Event()

    async def old(*, task_status: anyio.abc.TaskStatus[str]) -> None:
        async with _serve(tmp_path, "old") as url:
            task_status.started(url)
            await stop.wait()
        stopped.set()

    with capture_logs() as logs:
        async with anyio.create_task_group() as tasks:
            url = await tasks.start(old)
            assert at_syncfs == [], "a store with no new path ran a syncfs"
            first = await _add(url, tmp_path, "first")
            async with _serve(tmp_path, "new") as new:
                assert at_syncfs == [{first}], "the new process synced what the old one wrote"
                second = await _add(url, tmp_path, "second")
                stop.set()
                await stopped.wait()
                assert at_syncfs == [{first}, {second}], "the old process left before a syncfs covered its path"
                assert _unsynced(tmp_path) == set()
                third = await _add(new, tmp_path, "third")
    assert at_syncfs[2:] == [{third}]
    assert _unsynced(tmp_path) == set(), "a clean stop left rows"
    assert own_syncs == [], "a path synced on its own"
    assert not unclean.find(tmp_path / "store/nix/var/nix").dead, "a clean stop left its lock file"
    assert "unclean_stop_checked" not in {entry["event"] for entry in logs}


async def test_a_repaired_output_syncs_where_a_new_one_does_not(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The row of a repaired output is there already: a stop of the machine leaves it over files nobody synced."""
    synced: list[str] = []
    monkeypatch.setattr(local, "sync_store_path", lambda path: synced.append(path.name))
    expression = (
        'derivation { name = "repaired"; system = builtins.currentSystem; builder = "/bin/sh"; '
        'args = [ "-c" "echo good > $out" ]; }'
    )
    async with _serve(tmp_path, "one") as url:
        build = [NIX_BIN, "build", "--store", url, "--impure", "--no-link", "--print-out-paths", "--expr", expression]
        _rc, out, _err, _both = await run_subproc(build)
        name = out.strip().rsplit("/", 1)[-1]
        assert synced == []
        file = tmp_path / "store/nix/store" / name
        file.chmod(0o644)  # noqa: ASYNC240 -- test setup
        file.write_text("bad\n")  # noqa: ASYNC240 -- test setup
        await run_subproc([*build, "--repair"])
        assert file.read_text() == "good\n"  # noqa: ASYNC240 -- the check
    assert synced == [name]
