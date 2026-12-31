"""Decided builds freshen their closure; observations freshen what they name.

A build decision queues its derivation plus its declared inputs as build
seeds, and the flush expands them over the build closure into the same
access table runtime seeds reach. Planning queries stay silent. The
planner therefore judges every path by when something genuinely used
it -- served, ensured, or built -- and by nothing else. Issue #65.
"""

from __future__ import annotations

import time
from pathlib import Path

import aiosqlite
import anyio
import pytest

from nix_daemon_protocol.ids import StoreId
from pynixd import Server, instance
from pynixd.daemon_extensions import PynixdGCAction
from pynixd.gc import Collector
from pynixd.store import local_store_for
from pynixd_store.db_migrations import PATH_ACCESS_TABLE
from tests._conftest.engines import write_path_use
from tests.conftest import NIX_BIN, make_test_spec, run_subproc

STALE_AGE = 7200
MAX_AGE = 3600


async def _add(store_path: Path, work: Path, name: str, text: str) -> str:
    source = work / name
    source.write_text(text)  # noqa: ASYNC240 -- test setup
    _rc, stdout, _stderr, _both = await run_subproc(
        [str(NIX_BIN), "store", "add-path", "--store", str(store_path), str(source)],
        verbose=False,
    )
    return stdout.strip()


async def _backdate(store_path: Path, paths: set[str], age: int) -> None:
    (db,) = list(store_path.rglob("db.sqlite"))
    async with aiosqlite.connect(db) as conn:
        await conn.executemany(
            f"INSERT OR REPLACE INTO {PATH_ACCESS_TABLE} (path, lastReferencedAt) VALUES (?, ?)",
            [(path, int(time.time()) - age) for path in sorted(paths)],
        )
        await conn.executemany(
            "UPDATE ValidPaths SET registrationTime = ? WHERE path = ?",
            [(int(time.time()) - age, path) for path in sorted(paths)],
        )
        await conn.commit()


async def test_build_seeds_freshen_the_closure_they_name(tmp_path: Path) -> None:
    """An old input queued as a build seed reads fresh afterwards."""
    store_path = tmp_path / "store"
    store_path.mkdir()
    compiler = await _add(store_path, tmp_path, "compiler.txt", "old, but a build names it\n")
    idle = await _add(store_path, tmp_path, "idle.txt", "old, and nothing names it\n")

    spec = make_test_spec(
        store_id="local",
        store_path=store_path,
        no_probe=True,
        # Nix's own CLI made the store, so its paths are in `db.sqlite`; `_backdate` writes there too.
        postgres=None,
        gc_max_age=MAX_AGE,
        gc_allow_execute=True,
    )
    async with Server(
        stores={StoreId("local"): local_store_for(spec)},
        ssh_port=None,
        http_port=None,
    ) as server:
        await _backdate(store_path, {compiler, idle}, STALE_AGE)
        db = getattr(server.ctx.local_store, "db", None)
        assert db is not None
        db.mark_paths([compiler], kind="build")
        await write_path_use(db)

        resp = await Collector(server.ctx).run(PynixdGCAction.DRY_RUN)

    assert {str(path) for path in resp.store_paths} == {idle}


async def test_the_server_drops_the_access_times_of_deleted_paths(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """With no caller of the prune, dynhetz kept 2.2 million rows of paths that were gone (nixidae/nixidae#2231)."""
    monkeypatch.setattr(instance, "_PATH_ACCESS_PRUNE_S", 0.05)
    store_path = tmp_path / "store"
    store_path.mkdir()
    held = await _add(store_path, tmp_path, "held.txt", "in the store\n")
    gone = f"/nix/store/{'0' * 32}-gone"

    spec = make_test_spec(store_id="local", store_path=store_path, no_probe=True, postgres=None)
    async with Server(
        stores={StoreId("local"): local_store_for(spec)},
        ssh_port=None,
        http_port=None,
    ) as server:
        db = server.ctx.db
        assert db is not None
        await _backdate(store_path, {held, gone}, STALE_AGE)
        with anyio.fail_after(30):
            # Polled: the loop tells nobody that it pruned.
            while gone in (rows := {row[0] for row in await db.fetchall(f"SELECT path FROM {PATH_ACCESS_TABLE}")}):
                await anyio.sleep(0.05)
    assert held in rows
