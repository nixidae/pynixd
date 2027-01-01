"""The steps that sync a store's new paths and empty ``PynixdUnsynced``: docs/design/unsynced-paths.md, nixidae/nixidae#2404."""

from __future__ import annotations

import contextlib
import threading
from pathlib import Path
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any

import anyio
import pytest

from pynixd_store import background_sync
from pynixd_store.add import ImportSettings, syncs_each_path
from pynixd_store.background_sync import BackgroundSync
from pynixd_store.database import DatabaseError
from pynixd_store.db_migrations import SchemaState
from tests.unit.test_unsynced_statements import HELLO, LIBC, _registration

if TYPE_CHECKING:
    from collections.abc import Callable

    from pynixd_store.local_store_db import LocalStoreDB

pytestmark = pytest.mark.anyio


async def _new(db: LocalStoreDB, path: str) -> None:
    await db.nix.register_valid_paths([_registration(path)], unsynced=[path])


def _steps(db: LocalStoreDB, store_dir: Path, *, background: bool = True) -> BackgroundSync:
    return BackgroundSync(db.unsynced, store_dir, background=background)


def _syncfs(monkeypatch: pytest.MonkeyPatch, call: Callable[[], None]) -> None:
    monkeypatch.setattr(background_sync, "sync_filesystem_of", lambda _fd, _directory: call())


def _open_at(directory: Path) -> int:
    """How many descriptors of this process are *directory*."""
    found = 0
    for link in Path("/proc/self/fd").iterdir():
        with contextlib.suppress(OSError):  # The listing's own descriptor is closed by now.
            found += link.readlink() == directory
    return found


def _broken() -> None:
    raise OSError(5, "Input/output error")


async def test_a_step_syncs_and_then_deletes_the_rows(
    store_db: LocalStoreDB, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    rows: list[int] = []
    # The thread asks the loop, so the count is the one during the `syncfs`.
    _syncfs(monkeypatch, lambda: rows.append(anyio.from_thread.run(store_db.unsynced.count)))
    await _new(store_db, LIBC)
    steps = _steps(store_db, tmp_path)
    await steps.step()
    assert (rows, await store_db.unsynced.count(), steps.waiting) == ([1], 0, 0)
    assert steps.synced is not None


async def test_an_idle_store_runs_no_syncfs(
    store_db: LocalStoreDB, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    calls: list[None] = []
    _syncfs(monkeypatch, lambda: calls.append(None))
    steps = _steps(store_db, tmp_path)
    await steps.step()
    await steps.step()
    assert (calls, steps.synced) == ([], None)
    assert steps.finished is not None


async def test_a_path_registered_during_the_syncfs_keeps_its_row(
    store_db: LocalStoreDB, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    await _new(store_db, LIBC)
    _syncfs(monkeypatch, lambda: anyio.from_thread.run(_new, store_db, HELLO))
    steps = _steps(store_db, tmp_path)
    await steps.step()
    assert (await store_db.unsynced.paths(), steps.waiting) == ([HELLO], 1)


async def test_no_process_deletes_a_row_after_one_syncfs_failed(
    store_db: LocalStoreDB, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Linux marks the pages of the failed write clean: each later ``syncfs`` succeeds, also that of another process."""
    await _new(store_db, LIBC)
    own, other = _steps(store_db, tmp_path), _steps(store_db, tmp_path)
    _syncfs(monkeypatch, _broken)
    await own.step()
    assert (own.failed, own.covers) == (True, False)
    _syncfs(monkeypatch, lambda: None)
    await own.step()
    await other.step()
    assert await store_db.unsynced.paths() == [LIBC]
    assert (other.failed, other.covers) == (True, False), "the other one goes on, and its paths skip their sync"


async def test_a_barrier_that_could_not_be_written_is_written_later(
    store_db: LocalStoreDB, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    await _new(store_db, LIBC)
    steps = _steps(store_db, tmp_path)
    _syncfs(monkeypatch, _broken)
    block = store_db.unsynced.block

    async def busy() -> None:
        raise DatabaseError("database is locked")

    monkeypatch.setattr(store_db.unsynced, "block", busy)
    await steps.step()
    assert (steps.failed, await store_db.unsynced.blocked()) == (True, False)
    monkeypatch.setattr(store_db.unsynced, "block", block)
    await steps.step()
    assert await store_db.unsynced.blocked()


async def test_a_failure_after_the_step_was_cancelled_reaches_the_next_one(
    store_db: LocalStoreDB, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The kernel told the thread that the cancelled step left behind, and tells this descriptor only once."""
    await _new(store_db, LIBC)
    steps = _steps(store_db, tmp_path)
    began, fails = threading.Event(), threading.Event()

    def slow() -> None:
        began.set()
        fails.wait(20)
        _broken()

    _syncfs(monkeypatch, slow)
    async with anyio.create_task_group() as tasks:
        tasks.start_soon(steps.step)
        with anyio.fail_after(20):
            while not began.is_set():
                await anyio.sleep(0.01)  # A thread sets it.
        tasks.cancel_scope.cancel()
    _syncfs(monkeypatch, lambda: None)
    fails.set()
    await steps.step()
    assert (steps.failed, await store_db.unsynced.paths()) == (True, [LIBC])


async def test_a_new_path_skips_its_sync_only_where_a_step_covers_it(store_db: LocalStoreDB, tmp_path: Path) -> None:
    settings = ImportSettings(fsync_metadata=True)

    def each(steps: BackgroundSync | None, settings: ImportSettings = settings) -> bool:
        engine: Any = SimpleNamespace(background_sync=steps)
        return syncs_each_path(engine, settings)

    steps = _steps(store_db, tmp_path)
    assert (each(None), each(_steps(store_db, tmp_path, background=False)), each(steps)) == (True, True, False)
    await steps.fail()
    assert each(steps)
    assert not each(None, ImportSettings(fsync_metadata=False))


async def test_a_step_that_waited_behind_the_last_one_does_nothing(
    store_db: LocalStoreDB, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """At a stop the loop's own step can come during the last one. It hung for ever, and so did the process."""
    await _new(store_db, LIBC)
    steps = _steps(store_db, tmp_path)
    began, ends = threading.Event(), threading.Event()
    calls: list[None] = []

    def slow() -> None:
        calls.append(None)
        began.set()
        ends.wait(20)

    _syncfs(monkeypatch, slow)
    done: list[bool] = []

    async def step() -> None:
        done.append(await steps.step())

    async with anyio.create_task_group() as tasks:
        with anyio.fail_after(20):
            tasks.start_soon(step)
            while not began.is_set():
                await anyio.sleep(0.01)  # A thread sets it.
            tasks.start_soon(step)
            await anyio.wait_all_tasks_blocked()
            # The bound of the last step has passed, so the store closes beside the `syncfs`.
            await anyio.to_thread.run_sync(steps.close)
            assert _open_at(tmp_path) == 1, "the `syncfs` uses it"
            await _new(store_db, HELLO)
            ends.set()
            while len(done) < 2:
                await anyio.sleep(0.01)
    assert (done, len(calls)) == ([True, False], 1)
    assert (await store_db.unsynced.paths(), steps.failed) == ([HELLO], False)
    assert _open_at(tmp_path) == 0, "the `syncfs` ended last, so it closes the directory"


async def test_a_syncfs_after_the_close_deletes_nothing_and_blocks_nobody(
    store_db: LocalStoreDB, tmp_path: Path
) -> None:
    """A step that is past its first look when the store closes."""
    await _new(store_db, LIBC)
    steps = _steps(store_db, tmp_path)
    steps.close()
    steps._closed = False
    newest = store_db.unsynced.newest

    async def closes() -> int | None:
        steps._closed = True
        return await newest()

    store_db.unsynced.newest = closes  # type: ignore[method-assign]
    assert not await steps.step()
    assert await store_db.unsynced.paths() == [LIBC]
    assert (steps.failed, await store_db.unsynced.blocked()) == (False, False)


async def test_a_store_without_the_table_syncs_each_path(
    store_db: LocalStoreDB, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A schema step can fail, as on a full disk. The store still serves, or nobody could free space on it."""
    calls: list[None] = []
    _syncfs(monkeypatch, lambda: calls.append(None))
    steps = _steps(store_db, tmp_path)
    await store_db.execute("DROP TABLE PynixdUnsynced")
    store_db.schema = SchemaState(version=0, usable=False)
    assert not steps.covers
    assert await steps.step()
    assert calls == []
    assert await steps.step(always=True)
    assert len(calls) == 1
    assert await store_db.unsynced.paths() == []
