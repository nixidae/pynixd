"""An added path's files and its row are one unit: durable before the row commits, gone when the row does not.

sg1's central lost power with rows committed over files that never reached the disk: zero-length files under
valid paths (nixidae/nixidae#1699). A store that keeps its database durable (`fsync-metadata`, on by default)
keeps the files under each row durable as well.
"""

from __future__ import annotations

import asyncio
import os
import threading
from functools import partial
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, cast

import anyio
import pytest

from pynixd_store import engine as engine_module, links_tables, native, nix_tables, register
from pynixd_store.add import add_dump, delete_path
from pynixd_store.background_sync import BackgroundSync
from pynixd_store.content_address import Method
from pynixd_store.db_migrations import SchemaState
from pynixd_store.gc import GarbagePlanner
from pynixd_store.payload import Nar
from pynixd_store.source import Pieces
from tests._conftest.sqlite import sqlite_backend
from tests.unit.test_import_off_loop import CONFIG, PATH, _engine, _info, _pieces, _tree

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable
    from pathlib import Path

    from pynixd_store.engine import StoreEngine

pytestmark = pytest.mark.anyio


def _with(**settings: object) -> dict[str, Any]:
    return CONFIG | {name: {"value": value} for name, value in settings.items()}


def _record_fsyncs(monkeypatch: pytest.MonkeyPatch, events: list[str]) -> None:
    real_fsync = os.fsync

    def fsync(fd: int) -> None:
        events.append(f"fsync {os.readlink(f'/proc/self/fd/{fd}')}")
        real_fsync(fd)

    monkeypatch.setattr(os, "fsync", fsync)
    if (found := native.module) is None:
        return
    built = found

    class Recorder:
        """The extension, with each ``sync_tree`` noted: its fsyncs happen in Rust, past ``os.fsync``."""

        def __getattr__(self, name: str) -> object:
            return getattr(built, name)

        def sync_tree(self, path: Path, threads: int) -> tuple[int, int]:
            events.append(f"sync_tree {path}")
            counts: tuple[int, int] = built.sync_tree(path, threads)
            return counts

    monkeypatch.setattr(native, "module", Recorder())


def _synced(events: list[str], wanted: Path) -> bool:
    """Whether *wanted* had its own fsync, or sits under a tree ``sync_tree`` synced."""
    for event in events:
        kind, _, path = event.partition(" ")
        if kind == "fsync" and path == str(wanted):
            return True
        if kind == "sync_tree" and (str(wanted) == path or str(wanted).startswith(path + "/")):
            return True
    return False


def _wrap_commit(engine: StoreEngine, before: Callable[[], Awaitable[None]]) -> None:
    commit = engine.db.nix.register_valid_paths

    async def wrapped(*args: Any, **kwargs: Any) -> None:  # noqa: ANN401 -- passes the real call through
        await before()
        await commit(*args, **kwargs)

    engine.db.nix.register_valid_paths = wrapped  # type: ignore[method-assign]


async def test_a_durable_store_syncs_every_file_and_the_store_dir_before_the_row_commits(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    nar = _tree(tmp_path / "src")
    events: list[str] = []
    async with _engine(tmp_path / "root") as engine:
        engine._read_config = lambda: _async(_with(**{"fsync-store-paths": False, "fsync-metadata": True}))

        async def mark() -> None:
            events.append("commit")

        _wrap_commit(engine, mark)
        _record_fsyncs(monkeypatch, events)
        await engine.add_to_store(_info(nar), Nar(Pieces(_pieces(nar))), repair=False)
        real = engine.layout.real_path(PATH)

    assert "commit" in events
    before = events[: events.index("commit")]
    for wanted in (real / "data", real / "bin" / "tool", real / "bin", real, real.parent):
        assert _synced(before, wanted), f"{wanted} was not synced before the commit"


async def test_a_store_without_fsync_metadata_syncs_no_file(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A throwaway store (tests, a build pod's) asks for no durability, and pays for none."""
    nar = _tree(tmp_path / "src")
    events: list[str] = []
    async with _engine(tmp_path / "root") as engine:
        engine._read_config = lambda: _async(_with(**{"fsync-store-paths": False, "fsync-metadata": False}))
        _record_fsyncs(monkeypatch, events)
        await engine.add_to_store(_info(nar), Nar(Pieces(_pieces(nar))), repair=False)
    assert events == []


async def _failing() -> None:
    raise RuntimeError("the database refused the row")


async def test_a_failed_registration_leaves_no_files(tmp_path: Path) -> None:
    nar = _tree(tmp_path / "src")
    async with _engine(tmp_path / "root") as engine:
        _wrap_commit(engine, _failing)
        with pytest.raises(RuntimeError, match="refused the row"):
            await engine.add_to_store(_info(nar), Nar(Pieces(_pieces(nar))), repair=False)
        assert not await engine.is_valid_path_uncached(str(PATH))
        assert not os.path.lexists(engine.layout.real_path(PATH))


async def test_a_nar_that_breaks_off_leaves_no_files_and_no_row(tmp_path: Path) -> None:
    """sg1, 2026-12-03: "257016 bytes read on a total of 1048576 expected bytes"."""
    nar = _tree(tmp_path / "src")
    async with _engine(tmp_path / "root") as engine:
        with pytest.raises(Exception):  # noqa: B017, PT011 -- the reader's own error, whichever it is
            await engine.add_to_store(_info(nar), Nar(Pieces(_pieces(nar[: len(nar) // 2]))), repair=False)
        assert not await engine.is_valid_path_uncached(str(PATH))
        assert not os.path.lexists(engine.layout.real_path(PATH))
        left = [entry.name for entry in engine.layout.real_store_dir.iterdir() if not entry.name.endswith(".lock")]
        assert [name for name in left if not name.startswith(".")] == []


async def test_a_failed_registration_of_a_dump_leaves_no_files(tmp_path: Path) -> None:
    async with _engine(tmp_path / "root") as engine:
        _wrap_commit(engine, _failing)
        made: list[str] = []

        async def root(path: str) -> None:
            made.append(path)

        with pytest.raises(RuntimeError, match="refused the row"):
            await add_dump(
                engine, "file", Method.FLAT, "sha256", frozenset(), Pieces(_pieces(b"x" * 64 * 1024 * 1024)), root=root
            )
        assert made
        assert not os.path.lexists(engine.layout.real_store_dir / made[-1].rsplit("/", 1)[-1])


@pytest.mark.parametrize("how", ["scope", "task"])
async def test_a_cancel_during_registration_keeps_the_row_and_the_files(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, how: str
) -> None:
    """A cancel may not split the unit: the write under way finishes, its files stay, and what follows a commit runs."""
    nar = _tree(tmp_path / "src")
    writing, go = threading.Event(), threading.Event()
    write = register.register_valid_paths

    async def slow(*args: Any) -> None:  # noqa: ANN401 -- passes the real call through
        writing.set()
        go.wait(30)
        await write(*args)

    monkeypatch.setattr(register, "register_valid_paths", slow)
    changed: list[str] = []
    async with _engine(tmp_path / "root") as engine:
        engine._on_change = lambda path: changed.append(str(path))
        scope = anyio.CancelScope()

        async def add() -> None:
            with scope:
                await engine.add_to_store(_info(nar), Nar(Pieces(_pieces(nar))), repair=False)

        task = asyncio.create_task(add())  # noqa: TID251 -- `Task.cancel()` is a subject here
        assert await anyio.to_thread.run_sync(writing.wait, 30)
        if how == "scope":
            scope.cancel()
        else:
            task.cancel()
        await anyio.sleep(0.05)
        assert not task.done()
        go.set()
        with anyio.fail_after(30):
            await asyncio.wait({task})
        assert await engine.is_valid_path_uncached(str(PATH))
        assert (engine.layout.real_path(PATH) / "data").stat().st_size == 100_000
    assert changed == [str(PATH)]


@pytest.mark.parametrize("links", [False, True])
async def test_a_client_that_leaves_while_its_write_waits_for_its_turn_leaves_nothing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, links: bool
) -> None:
    """It kept the lock of its path until its turn came, for up to five minutes.

    With links, the write that waits is that of the entries for which the registration has no room.
    """
    monkeypatch.setattr(links_tables, "_TRANSACTION_ROWS", 1)
    nar = _tree(tmp_path / "src")
    async with _engine(tmp_path / "root") as engine:
        backend = sqlite_backend(engine.db)
        turn = await backend.writers.acquire()
        async with anyio.create_task_group() as tg:
            add = partial(engine.add_to_store, _info(nar), repair=False, auto_optimise=links)
            tg.start_soon(add, Nar(Pieces(_pieces(nar))))
            while not backend.writers.waiting:
                await anyio.sleep(0.01)
            assert os.path.lexists(engine.layout.real_path(PATH))
            with anyio.fail_after(10):
                tg.cancel_scope.cancel()
        assert not os.path.lexists(engine.layout.real_path(PATH))
        assert not await engine.is_valid_path_uncached(str(PATH))
        backend.writers.release(turn)
        with anyio.fail_after(10):
            await engine.add_to_store(_info(nar), Nar(Pieces(_pieces(nar))), repair=False)
        assert await engine.is_valid_path_uncached(str(PATH))


@pytest.mark.parametrize("way", ["nar", "links", "dump"])
async def test_a_repair_whose_client_leaves_gets_its_row(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, way: str
) -> None:
    """The path is valid, so its new files stay. Without the new row they stood under the hash of the old ones.

    With links, the first write that waits after the files are in place is that of the entries for which the
    registration has no room.
    """
    monkeypatch.setattr(links_tables, "_TRANSACTION_ROWS", 1)
    dump = way == "dump"
    nar = _tree(tmp_path / "src")
    data = b"x" * 1000
    made: list[str] = []

    async def root(path: str) -> None:
        made.append(path)

    async with _engine(tmp_path / "root") as engine:

        async def put(*, repair: bool) -> None:
            if dump:
                source = Pieces(_pieces(data))
                await add_dump(engine, "f", Method.FLAT, "sha256", frozenset(), source, root=root, repair=repair)
            else:
                links = repair and way == "links"
                await engine.add_to_store(_info(nar), Nar(Pieces(_pieces(nar))), repair=repair, auto_optimise=links)

        await put(repair=False)
        path = made[0] if dump else str(PATH)
        # What a damaged row or another build of the path leaves.
        await engine.db.nix.update_path_hashes(path, nar_hash=bytes(range(32)), nar_size=1)
        backend = sqlite_backend(engine.db)
        turn = await backend.writers.acquire()
        left = anyio.Event()

        async def client() -> None:
            try:
                await put(repair=True)
            finally:
                left.set()

        async with anyio.create_task_group() as tg:
            tg.start_soon(client)
            while not backend.writers.waiting:
                await anyio.sleep(0.01)
            tg.cancel_scope.cancel()
            with anyio.CancelScope(shield=True):
                await anyio.sleep(0.05)
                assert not left.is_set()
                backend.writers.release(turn)
        found = await engine.db.nix.path_info(path)
        assert found is not None
        current, _size = await engine.content.hash_of(path)
        assert str(found.info.nar_hash) == current


async def test_the_optimiser_wakes_for_a_build_that_is_cancelled_in_its_registration(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Its outputs are queued with their rows, and nothing else tells the optimiser before the next start."""
    nar = _tree(tmp_path / "src")
    write = register.register_valid_paths
    woken: list[int] = []
    async with _engine(tmp_path / "root") as engine:
        engine.optimiser = cast("Any", SimpleNamespace(wake=lambda: woken.append(1)))
        loop = asyncio.get_running_loop()
        task = asyncio.create_task(  # noqa: TID251 -- `Task.cancel()` is a subject here
            engine.register_valid_paths([_info(nar)], optimise=[str(PATH)], synced=True)
        )

        async def cancelled(*args: Any) -> None:  # noqa: ANN401 -- passes the real call through
            loop.call_soon_threadsafe(partial(task.cancel, None))
            await write(*args)

        monkeypatch.setattr(register, "register_valid_paths", cancelled)
        with anyio.fail_after(30):
            await asyncio.wait({task})
        assert task.cancelled()
        assert await engine.is_valid_path_uncached(str(PATH))
    assert woken == [1]


async def _async(value: dict[str, Any]) -> dict[str, Any]:
    return value


def _covered(engine: StoreEngine) -> None:
    """The ``background`` mode after its first step: a new path skips its own sync."""
    engine.background_sync = cast("Any", SimpleNamespace(covers=True))


async def test_a_repair_syncs_its_files_where_a_new_path_does_not(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A lost registration of a repair leaves the old row over the new files, and nothing checks them."""
    nar = _tree(tmp_path / "src")
    events: list[str] = []
    async with _engine(tmp_path / "root") as engine:
        engine._read_config = lambda: _async(_with(**{"fsync-store-paths": False, "fsync-metadata": True}))
        _covered(engine)
        _record_fsyncs(monkeypatch, events)
        real = engine.layout.real_path(PATH)
        await engine.add_to_store(_info(nar), Nar(Pieces(_pieces(nar))), repair=False)
        assert not _synced(events, real / "data")

        async def mark() -> None:
            events.append("commit")

        _wrap_commit(engine, mark)
        await engine.add_to_store(_info(nar), Nar(Pieces(_pieces(nar))), repair=True)
    assert _synced(events[: events.index("commit")], real / "data")


async def test_a_path_that_comes_back_waits_until_its_delete_is_on_the_disk(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The stop of a machine can lose the delete and the new row: the old row then names files that nobody synced."""
    nar = _tree(tmp_path / "src")
    async with _engine(tmp_path / "root") as engine:
        real = engine.layout.real_path(PATH)
        in_place: list[bool] = []
        sync_log = engine.db.backend.sync_log

        async def noted() -> None:
            in_place.append(os.path.lexists(real))
            await sync_log()

        monkeypatch.setattr(engine.db.backend, "sync_log", noted)
        await engine.add_to_store(_info(nar), Nar(Pieces(_pieces(nar))), repair=False)
        assert in_place == [], "a new path pays nothing"

        await engine.invalidate_path(str(PATH))
        delete_path(real)
        await engine.add_to_store(_info(nar), Nar(Pieces(_pieces(nar))), repair=False)
        assert in_place == [False]

        await engine.db.nix.sync_deletes([str(PATH)])
        assert in_place == [False], "one sync settles the delete"


async def test_the_deletes_in_memory_are_bounded(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A sync of the log settles them all. One that fails does not undo the delete that asked for it."""
    monkeypatch.setattr(nix_tables, "_DELETED_MAX", 2)
    async with _engine(tmp_path / "root") as engine:
        nix = engine.db.nix

        async def fails() -> None:
            raise OSError(5, "Input/output error")

        with monkeypatch.context() as broken:
            broken.setattr(engine.db.backend, "sync_log", fails)
            await nix.invalidate_path("/nix/store/a")
            await nix.invalidate_path("/nix/store/b")
        assert set(nix._deleted) == {"/nix/store/a", "/nix/store/b"}
        await nix.invalidate_path("/nix/store/c")
        assert not nix._deleted


async def test_a_step_that_fails_during_an_add_leaves_the_path_its_row(tmp_path: Path) -> None:
    """The add decided before the failure that a step would sync its files. Asked again, it would say it synced them."""
    nar = _tree(tmp_path / "src")
    async with _engine(tmp_path / "root") as engine:
        steps = SimpleNamespace(covers=True)
        engine.background_sync = cast("Any", steps)

        async def fails() -> None:
            steps.covers = False

        _wrap_commit(engine, fails)
        prepare = engine.prepare_registrations

        async def prepared(*args: Any) -> Any:  # noqa: ANN401 -- as the method it wraps
            await fails()
            return await prepare(*args)

        engine.prepare_registrations = prepared  # type: ignore[assignment]
        await engine.add_to_store(_info(nar), Nar(Pieces(_pieces(nar))), repair=False)
        assert await engine.db.unsynced.paths() == [str(PATH)]


async def test_a_failed_syncfs_of_the_collector_stops_the_steps(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Linux tells of the lost write once to a descriptor that opens later, and the collector's was the one."""

    def broken(_directory: Path) -> None:
        raise OSError(5, "Input/output error")

    monkeypatch.setattr(engine_module, "sync_filesystem", broken)
    async with _engine(tmp_path / "root") as engine:
        engine.background_sync = BackgroundSync(engine.db.unsynced, tmp_path, background=True)
        planner = GarbagePlanner(engine.layout, engine.db, sync_files=engine.sync_files)
        assert await planner.settled_usage() is not None
        assert engine.background_sync.failed
        assert await engine.db.unsynced.blocked()


async def test_a_path_that_nothing_would_remember_is_synced_before_its_row(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Without the table, the files that another program placed have no other cover."""
    nar = _tree(tmp_path / "src")
    events: list[str] = []
    monkeypatch.setattr(engine_module, "sync_filesystem", lambda _directory: events.append("syncfs"))
    async with _engine(tmp_path / "root") as engine:
        await engine.add_to_store(_info(nar), Nar(Pieces(_pieces(nar))), repair=False)
        assert events == []
        engine.db.schema = SchemaState(version=0, usable=False)

        async def mark() -> None:
            events.append("commit")

        _wrap_commit(engine, mark)
        await engine.register_valid_paths([_info(nar)])
    assert events == ["syncfs", "commit"]
