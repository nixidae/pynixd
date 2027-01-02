"""pynixd opens a new local store as Nix's `LocalStore` constructor does (`local-store.cc:122`).

Nix opens one chroot root and pynixd another, with the same settings. The
directories, their modes, the schema file, the tables and the migrations must
then be the same.
"""

from __future__ import annotations

import contextlib
import os
import sqlite3
import threading
from functools import partial
from typing import TYPE_CHECKING, Any

import anyio
import anyio.from_thread
import anyio.to_thread
import pytest

from pynixd_store.create_store import open_local_store
from pynixd_store.nix_config import nix_environment, read_nix_config, read_nix_version
from pynixd_store.store_layout import StoreLayout
from tests._conftest.config import NIX_FLOOR_BIN
from tests.conftest import NIX_BIN, run_subproc

if TYPE_CHECKING:
    from collections.abc import Callable
    from pathlib import Path


def _tree(root: Path) -> dict[str, int]:
    """Each directory and file under *root*, with its mode, but the database's own files."""
    found = {}
    for path in root.rglob("*"):
        if path.name.startswith("db.sqlite") or path.name == "big-lock":
            continue
        found[str(path.relative_to(root))] = path.lstat().st_mode
    return found


def _db(root: Path) -> tuple[list[tuple[str, str, str]], set[str], str]:
    db = root / "nix" / "var" / "nix" / "db"
    with contextlib.closing(sqlite3.connect(f"file:{db / 'db.sqlite'}?mode=ro", uri=True)) as conn:
        master = conn.execute("SELECT type, name, sql FROM sqlite_master ORDER BY type, name").fetchall()
        migrations = {row[0] for row in conn.execute("SELECT migration FROM SchemaMigrations")}
        mode = conn.execute("pragma journal_mode").fetchone()[0]
    return master, migrations, mode + ":" + (db / "schema").read_text()


@pytest.mark.parametrize("nix", ["current", "floor"])
@pytest.mark.parametrize("features", ["nix-command", "nix-command ca-derivations"])
async def test_pynixd_opens_a_new_store_as_nix_does(tmp_path: Path, features: str, nix: str) -> None:
    """Nix 2.34, the floor, keeps `IndexReferrer` and keys its realisations by the derivation's hash."""
    nix_bin = NIX_BIN if nix == "current" else NIX_FLOOR_BIN
    if nix_bin is None:
        pytest.skip("NIX_FLOOR_BIN names no Nix 2.34")
    by_nix, by_pynixd = tmp_path / "nix", tmp_path / "pynixd"
    env = {**os.environ, "NIX_CONFIG": f"experimental-features = {features}"}
    await run_subproc([nix_bin, "store", "info", "--store", str(by_nix)], env=env)

    layout = StoreLayout.chroot(by_pynixd)
    store_env = nix_environment(layout, {"NIX_CONFIG": env["NIX_CONFIG"]})
    config = await read_nix_config(str(nix_bin), store_env)
    version = await read_nix_version(str(nix_bin), store_env)
    lock = await anyio.to_thread.run_sync(open_local_store, layout, config, version)
    os.close(lock)

    assert _tree(by_pynixd) == _tree(by_nix)
    assert _db(by_pynixd) == _db(by_nix)


async def test_a_second_open_changes_nothing(tmp_path: Path) -> None:
    layout = StoreLayout.chroot(tmp_path)
    config = await read_nix_config(str(NIX_BIN), nix_environment(layout))
    version = await read_nix_version(str(NIX_BIN), nix_environment(layout))
    os.close(await anyio.to_thread.run_sync(open_local_store, layout, config, version))
    first = _tree(tmp_path), _db(tmp_path)
    os.close(await anyio.to_thread.run_sync(open_local_store, layout, config, version))
    assert (_tree(tmp_path), _db(tmp_path)) == first


async def test_two_that_make_one_new_store_at_once_both_open_it(tmp_path: Path) -> None:
    """One of them got "database is locked" in about half of the rounds: the switch to WAL needs the database alone,
    and Nix tries it again (`LocalStore::openDB`)."""
    opened: list[int] = []

    def opens(layout: StoreLayout, together: threading.Barrier) -> None:
        together.wait()
        opened.append(open_local_store(layout, {}, "2.35.0"))

    try:
        for n in range(20):
            layout, together = StoreLayout.chroot(tmp_path / str(n)), threading.Barrier(2, timeout=20)
            async with anyio.create_task_group() as tg:
                for _ in range(2):
                    tg.start_soon(anyio.to_thread.run_sync, opens, layout, together)
            assert (layout.db_path.parent / "schema").read_text() == "10"
    finally:
        for lock in opened:
            os.close(lock)
    assert len(opened) == 40


async def test_the_schema_file_is_never_seen_half_written(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A second open that read the file between its creation and its content said that it is corrupt."""
    layout = StoreLayout.chroot(tmp_path)
    schema = layout.db_path.parent / "schema"
    seen: list[str | None] = []

    def look(call: Callable[..., Any]) -> Callable[..., Any]:
        def looks(*args: Any) -> Any:
            result = call(*args)
            seen.append(schema.read_text() if schema.exists() else None)
            return result

        return looks

    for name in ("open", "write", "fsync"):
        monkeypatch.setattr(os, name, look(getattr(os, name)))
    lock = await anyio.to_thread.run_sync(open_local_store, layout, {}, "2.35.0")
    os.close(lock)

    assert None in seen
    assert set(seen) <= {None, "10"}
    assert schema.read_text() == "10"
    assert [path.name for path in schema.parent.iterdir() if path.name.startswith(".schema")] == []


async def _old_store_held_open(layout: StoreLayout) -> int:
    """A store that lacks Nix 2.35's migration, and the shared lock of the process that has it open."""
    return await anyio.to_thread.run_sync(open_local_store, layout, {}, "2.34.0")


async def test_an_open_does_not_wait_for_a_process_that_ran_the_migration(tmp_path: Path) -> None:
    """Two processes open a store at once, and the first migrates it and stays: the second opens beside it."""
    layout = StoreLayout.chroot(tmp_path)
    held = await _old_store_held_open(layout)
    opened: list[int] = []

    async def second() -> None:
        # Abandoned at the deadline: a wait in `flock` itself does not end.
        opened.append(await anyio.to_thread.run_sync(open_local_store, layout, {}, "2.35.0", abandon_on_cancel=True))

    try:
        with anyio.fail_after(10):
            async with anyio.create_task_group() as tg:
                tg.start_soon(second)
                await anyio.sleep(0.5)
                assert opened == []
                with contextlib.closing(sqlite3.connect(layout.db_path)) as conn, conn:
                    conn.execute("insert into SchemaMigrations values ('20260309-drop-redundant-indexreferrer')")
    finally:
        os.close(held)
    os.close(opened[0])


async def test_a_wait_for_the_migration_ends_when_the_start_is_cancelled(tmp_path: Path) -> None:
    layout = StoreLayout.chroot(tmp_path)
    held = await _old_store_held_open(layout)
    release = anyio.Event()

    async def let_go() -> None:
        # A wait that ignores the cancel would hold the test for good.
        with anyio.move_on_after(10):
            await release.wait()
        os.close(held)

    async with anyio.create_task_group() as tg:
        tg.start_soon(let_go)
        with anyio.move_on_after(0.5):
            await anyio.to_thread.run_sync(
                partial(open_local_store, layout, {}, "2.35.0", check_cancelled=anyio.from_thread.check_cancelled)
            )
            pytest.fail("the open did not wait for the process that has the store open")
        with contextlib.closing(sqlite3.connect(layout.db_path)) as conn:
            assert conn.execute("select migration from SchemaMigrations").fetchall() == []
        release.set()
