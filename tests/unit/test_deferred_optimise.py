"""``auto-optimise-store`` after the build answers: a queue the registration writes, and a pass that links later.

A Domicile pin bump spent 94 s linking 1.18M files before its build answered (nixidae/nixidae#2186). The deferred
pass hashes the files when it links them, not at the build, so a path rebuilt with other bytes is never linked to
the old content.
"""

from __future__ import annotations

import contextlib
import os
import stat
from typing import TYPE_CHECKING

import anyio
import anyio.from_thread
import anyio.to_thread
import pytest

from pynixd_store import optimise
from pynixd_store.active_builds import ActiveBuild, ActiveBuilds
from pynixd_store.deferred_optimise import DeferredOptimiser, yield_to_builds
from pynixd_store.nar_fs import dump_path
from pynixd_store.utils import MTIME_STORE
from tests.unit.test_import_off_loop import CONFIG, PATH, _engine, _info

if TYPE_CHECKING:
    from pathlib import Path

    from pynixd_store.engine import StoreEngine

pytestmark = pytest.mark.anyio

TWIN = b"twin\n" * 100


def _place(engine: StoreEngine, twin: bytes = TWIN) -> Path:
    """*PATH*'s tree in the store as an output leaves it: two files of one content, read-only, at the store's mtime."""
    root = engine.layout.real_path(PATH)
    root.mkdir(parents=True)
    (root / "sub").mkdir()
    for file in (root / "a", root / "sub" / "b"):
        file.write_bytes(twin)
        file.chmod(0o444)
    for directory in (root / "sub", root):
        directory.chmod(0o555)
    for entry in (root / "a", root / "sub" / "b", root / "sub", root):
        os.utime(entry, (MTIME_STORE, MTIME_STORE), follow_symlinks=False)
    return root


async def _register(engine: StoreEngine, root: Path, *, queue: bool = True) -> None:
    nar = b"".join(dump_path(root))
    await engine.register_valid_paths([_info(nar)], optimise=[str(PATH)] if queue else ())


def _links(engine: StoreEngine) -> dict[str, int]:
    links_dir = engine.layout.links_dir
    return {entry.name: entry.inode() for entry in os.scandir(links_dir)} if links_dir.exists() else {}


async def test_registration_queues_the_path_and_links_nothing(tmp_path: Path) -> None:
    async with _engine(tmp_path / "root") as engine, engine.roots:
        root = _place(engine)
        await _register(engine, root)

        assert await engine.db.optimise_queue.pending() == [str(PATH)]
        assert (root / "a").stat().st_nlink == 1
        assert _links(engine) == {}


async def test_a_registration_without_the_option_queues_nothing(tmp_path: Path) -> None:
    async with _engine(tmp_path / "root") as engine, engine.roots:
        await _register(engine, _place(engine), queue=False)

        assert await engine.db.optimise_queue.pending() == []


async def test_the_pass_links_the_queued_path_and_indexes_each_entry(tmp_path: Path) -> None:
    async with _engine(tmp_path / "root") as engine, engine.roots:
        root = _place(engine)
        await _register(engine, root)

        await DeferredOptimiser(engine).drain()

        a, b = (root / "a").stat(), (root / "sub" / "b").stat()
        assert a.st_ino == b.st_ino
        assert a.st_nlink == 3
        name = optimise.link_name(root / "a")
        assert _links(engine) == {name: a.st_ino}
        assert await engine.db.links.named({a.st_ino}) == {a.st_ino: name}
        assert await engine.db.optimise_queue.pending() == []


async def test_the_pass_reports_what_it_linked_and_when_it_drained(tmp_path: Path) -> None:
    """``pynixd state`` reads this on a builder: the pass runs after the build answers, so no build span holds it."""
    async with _engine(tmp_path / "root") as engine, engine.roots:
        await _register(engine, _place(engine))
        optimiser = DeferredOptimiser(engine)
        assert optimiser.progress.drain_started_at is None

        await optimiser.drain()

        progress = optimiser.progress
        assert (progress.paths, progress.files_linked, progress.bytes_freed) == (1, 1, len(TWIN))
        assert not progress.busy
        assert progress.drain_started_at is not None
        assert progress.drain_finished_at is not None
        assert progress.drain_finished_at >= progress.drain_started_at
        assert progress.link_seconds >= 0


async def test_a_path_collected_before_the_pass_leaves_no_link(tmp_path: Path) -> None:
    """A collection invalidates a path, then deletes its files. A link made in between keeps one name in ``.links``,
    where an automatic collection never looks."""
    async with _engine(tmp_path / "root") as engine, engine.roots:
        root = _place(engine)
        await _register(engine, root)
        await engine.invalidate_path(str(PATH))

        optimiser = DeferredOptimiser(engine)
        await optimiser.drain()

        assert _links(engine) == {}
        assert await engine.db.optimise_queue.pending() == []
        assert optimiser.progress.paths == 0


async def test_the_pass_hashes_the_bytes_that_are_there_when_it_links(tmp_path: Path) -> None:
    """A path deleted and built again before the pass, with other bytes of the same size, links to its own content."""
    async with _engine(tmp_path / "root") as engine, engine.roots:
        root = _place(engine)
        await _register(engine, root)
        for directory in (root, root / "sub"):
            directory.chmod(0o755)
        (root / "a").unlink()
        (root / "a").write_bytes(TWIN.upper())
        (root / "a").chmod(0o444)
        for directory in (root / "sub", root):
            directory.chmod(0o555)

        await DeferredOptimiser(engine).drain()

        a, b = (root / "a").stat(), (root / "sub" / "b").stat()
        assert a.st_ino != b.st_ino
        assert set(_links(engine)) == {optimise.link_name(root / "a"), optimise.link_name(root / "sub" / "b")}


async def test_a_pass_cut_short_leaves_no_writable_directory_after_recovery(tmp_path: Path) -> None:
    """A crash inside ``_share`` leaves the directory it toggled writable, under a path that is valid now."""
    async with _engine(tmp_path / "root") as engine, engine.roots:
        root = _place(engine)
        # A directory with no file to link: only the recovery changes it, not the toggle around a rename.
        root.chmod(0o755)
        (root / "left").mkdir(mode=0o755)
        root.chmod(0o555)
        os.utime(root, (MTIME_STORE, MTIME_STORE))
        await _register(engine, root)

        optimiser = DeferredOptimiser(engine)
        await optimiser.recover()
        await optimiser.drain()

        st = (root / "left").lstat()
        assert stat.S_IMODE(st.st_mode) == 0o555
        assert int(st.st_mtime) == MTIME_STORE


def _build_running(engine: StoreEngine) -> contextlib.AbstractContextManager[None]:
    return engine.active_builds.running(ActiveBuild(os.getpid(), os.getuid(), None, 0, "x.drv"))


async def test_the_pass_waits_while_a_build_runs_on_the_store(tmp_path: Path) -> None:
    """The pass and a build share one disk: run 30 doubled the next build's unpack (nixidae/nixidae#2203)."""
    async with _engine(tmp_path / "root") as engine, engine.roots:
        root = _place(engine)
        await _register(engine, root)
        optimiser = DeferredOptimiser(engine)
        async with anyio.create_task_group() as tg:
            with _build_running(engine):
                tg.start_soon(optimiser.drain)
                await anyio.wait_all_tasks_blocked()
                assert optimiser.progress.waiting
                assert (root / "a").stat().st_nlink == 1
            with anyio.fail_after(10):
                await optimiser.settled()

        assert (root / "a").stat().st_nlink == 3
        assert not optimiser.progress.waiting
        assert optimiser.progress.wait_seconds > 0


class _Watched(ActiveBuilds):
    """Says when a wait for the builds starts: the walk's thread reaches it at its own pace."""

    def __init__(self) -> None:
        super().__init__()
        self.waited = anyio.Event()

    async def wait_idle(self) -> None:
        self.waited.set()
        await super().wait_idle()


async def test_a_build_that_starts_mid_tree_pauses_the_walk_at_its_next_batch(tmp_path: Path) -> None:
    async with _engine(tmp_path / "root") as engine:
        builds = _Watched()
        checkpoint = yield_to_builds(builds, DeferredOptimiser(engine).progress)
        passed = anyio.Event()

        async def walk() -> None:
            await anyio.to_thread.run_sync(checkpoint)
            passed.set()

        async with anyio.create_task_group() as tg:
            with builds.running(ActiveBuild(os.getpid(), os.getuid(), None, 0, "x.drv")):
                tg.start_soon(walk)
                with anyio.fail_after(10):
                    await builds.waited.wait()
                await anyio.wait_all_tasks_blocked()
                assert not passed.is_set()
            with anyio.fail_after(10):
                await passed.wait()


async def test_the_walk_checkpoint_without_builds_does_not_enter_the_loop(tmp_path: Path) -> None:
    """It runs before each batch of files, often in a pass of many small outputs."""
    async with _engine(tmp_path / "root") as engine:
        checkpoint = yield_to_builds(engine.active_builds, DeferredOptimiser(engine).progress)
        calls: list[object] = []
        original = anyio.from_thread.run

        def counting(*args: object, **kwargs: object) -> object:
            calls.append(args)
            return original(*args, **kwargs)  # type: ignore[arg-type]

        def walk() -> None:
            for _ in range(100):
                checkpoint()

        with pytest.MonkeyPatch.context() as patch:
            patch.setattr(anyio.from_thread, "run", counting)
            await anyio.to_thread.run_sync(walk)

        assert calls == []


async def test_the_worker_links_a_path_once_woken(tmp_path: Path) -> None:
    async with _engine(tmp_path / "root") as engine, engine.roots:
        optimiser = DeferredOptimiser(engine)
        async with anyio.create_task_group() as tg:
            tg.start_soon(optimiser.run)
            root = _place(engine)
            await _register(engine, root)
            optimiser.wake()
            with anyio.fail_after(10):
                await optimiser.settled()
            tg.cancel_scope.cancel()

        assert (root / "a").stat().st_nlink == 3
        assert await engine.db.optimise_queue.pending() == []


async def test_a_wake_during_a_drain_holds_the_settle(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A path queued after a drain read the queue empty, before it settled: :meth:`settled` waits for it."""
    async with _engine(tmp_path / "root") as engine, engine.roots:
        optimiser = DeferredOptimiser(engine)
        queue = engine.db.optimise_queue
        read = queue.pending
        root = _place(engine)
        queued = False

        async def pending(limit: int = 1000) -> list[str]:
            nonlocal queued
            rows = await read(limit)
            if not rows and not queued and optimiser.progress.busy:
                queued = True
                await _register(engine, root)
                optimiser.wake()
            return rows

        monkeypatch.setattr(queue, "pending", pending)
        async with anyio.create_task_group() as tg:
            tg.start_soon(optimiser.run)
            with anyio.fail_after(10):
                await optimiser.settled()
            tg.cancel_scope.cancel()

        assert queued
        assert (root / "a").stat().st_nlink == 3


@pytest.mark.parametrize("durable", [True, False])
async def test_the_pass_syncs_a_file_that_another_path_made(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, *, durable: bool
) -> None:
    """The queued path is registered, so no start checks it for a file that it shares since."""
    synced: list[int] = []
    fsync = os.fsync

    def record(fd: int) -> None:
        synced.append(os.fstat(fd).st_ino)
        fsync(fd)

    async with _engine(tmp_path / "root") as engine, engine.roots:
        config = CONFIG | {"fsync-metadata": {"value": durable}}

        async def read() -> dict[str, object]:
            return config

        engine._read_config = read  # type: ignore[assignment]  # a test's own settings
        root = _place(engine)
        await _register(engine, root)
        links_dir = engine.layout.links_dir
        links_dir.mkdir(exist_ok=True)
        entry = links_dir / optimise.link_name(root / "a")
        entry.write_bytes(TWIN)
        entry.chmod(0o444)
        monkeypatch.setattr(os, "fsync", record)
        await DeferredOptimiser(engine).drain()
        assert (root / "a").stat().st_ino == entry.stat().st_ino
        assert (entry.stat().st_ino in synced) is durable
