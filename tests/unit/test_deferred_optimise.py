"""``auto-optimise-store`` after the build answers: a queue the registration writes, and a pass that links later.

A Domicile pin bump spent 94 s linking 1.18M files before its build answered (nixidae/nixidae#2186). The deferred
pass hashes the files when it links them, not at the build, so a path rebuilt with other bytes is never linked to
the old content.
"""

from __future__ import annotations

import os
import stat
from typing import TYPE_CHECKING

import anyio
import pytest

from pynixd_store import optimise
from pynixd_store.deferred_optimise import DeferredOptimiser
from pynixd_store.nar_fs import dump_path
from pynixd_store.utils import MTIME_STORE
from tests.unit.test_import_off_loop import PATH, _engine, _info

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
