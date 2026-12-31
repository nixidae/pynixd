"""An import into pynixd's own store makes no file call on the event loop (nixidae/nixidae#1545), NAR or tree.

The functional suite hung 8 tests under host I/O load with the loop inside `PathLock.release`.
`LoopFileCalls` records every audited file call on the loop's thread while the import runs.
"""

from __future__ import annotations

import hashlib
import os
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, Any

import anyio
import anyio.to_thread
import pytest

from nix_daemon_protocol.content_address import ContentAddress as WireContentAddress
from nix_daemon_protocol.nar_hash import NARHash
from nix_daemon_protocol.path_info import UnkeyedValidPathInfo
from nix_daemon_protocol.store_path import StorePath
from nix_daemon_protocol.valid_path_info import ValidPathInfo
from nix_daemon_protocol.wire_time import Time
from pynixd_store import add
from pynixd_store.add import AddError, add_dump
from pynixd_store.content_address import Method
from pynixd_store.create_store import open_local_store
from pynixd_store.engine import StoreEngine
from pynixd_store.local_store_db import LocalStoreDB
from pynixd_store.nar_fs import copy_path, dump_path
from pynixd_store.payload import Nar, Tree
from pynixd_store.source import Pieces
from pynixd_store.store_layout import StoreLayout
from tests._conftest.loop_files import LoopFileCalls

if TYPE_CHECKING:
    from collections.abc import AsyncIterator
    from pathlib import Path

NIX_VERSION = "2.34.0"


CONFIG: dict[str, Any] = {
    name: {"value": value}
    for name, value in {
        "require-sigs": False,
        "trusted-public-keys": [],
        "secret-key-files": [],
        "auto-optimise-store": False,
        "fsync-store-paths": False,
        "experimental-features": [],
    }.items()
}


async def _config() -> dict[str, Any]:
    return CONFIG


@asynccontextmanager
async def _engine(root: Path) -> AsyncIterator[StoreEngine]:
    layout = StoreLayout.chroot(root)
    big_lock = await anyio.to_thread.run_sync(open_local_store, layout, {}, NIX_VERSION)
    try:
        engine = StoreEngine(layout, writes=True, read_config=_config, on_change=lambda _: None, name="test")
        async with await LocalStoreDB.open(layout) as engine.db:
            yield engine
    finally:
        os.close(big_lock)


async def _pieces(data: bytes) -> AsyncIterator[bytes]:
    for start in range(0, len(data), 4096):
        yield data[start : start + 4096]


def _tree(at: Path, *, files: int = 0) -> bytes:
    """The NAR of a tree with two files and a symlink, and *files* more files that differ."""
    at.mkdir()
    for number in range(files):
        (at / f"more-{number}").write_bytes(b"%d" % number * 500)
    (at / "bin").mkdir()
    (at / "bin" / "tool").write_bytes(b"#!/bin/sh\n" * 500)
    (at / "bin" / "tool").chmod(0o555)
    (at / "data").write_bytes(b"x" * 100_000)
    (at / "link").symlink_to("data")
    return b"".join(dump_path(at))


PATH = StorePath(path=f"/nix/store/{'1' * 32}-tree")


def _info(nar: bytes) -> ValidPathInfo:
    return ValidPathInfo(
        path=PATH,
        info=UnkeyedValidPathInfo(
            nar_hash=NARHash(hash=hashlib.sha256(nar).hexdigest()),
            references=set(),
            registration_time=Time(ts=0),
            nar_size=len(nar),
            ultimate=False,
            sigs=set(),
            ca=WireContentAddress(value=""),
        ),
    )


async def test_add_to_store_makes_no_file_call_on_the_loop(tmp_path: Path) -> None:
    nar = _tree(tmp_path / "src")
    path = PATH
    info = _info(nar)
    async with _engine(tmp_path / "root") as engine:
        with LoopFileCalls() as loop:
            await engine.add_to_store(info, Nar(Pieces(_pieces(nar))), repair=False, auto_optimise=False, fsync=False)
        assert await engine.is_valid_path_uncached(str(path))
    assert loop.calls == []


async def test_imports_of_one_path_past_the_thread_limit_finish(tmp_path: Path) -> None:
    """sg1's central deadlocked when 40 uploads of one path filled anyio's 40 worker threads waiting for its lock."""
    nar = _tree(tmp_path / "src")
    info = _info(nar)
    threads = 2
    limiter = anyio.to_thread.current_default_thread_limiter()
    before = limiter.total_tokens
    limiter.total_tokens = threads
    deadlocked = False

    async def watchdog() -> None:
        # A thread in `flock` takes no cancellation: only more threads end the deadlock.
        nonlocal deadlocked
        await anyio.sleep(10)
        deadlocked = True
        limiter.total_tokens = before

    async def upload() -> None:
        await engine.add_to_store(info, Nar(Pieces(_pieces(nar))), repair=False, auto_optimise=False, fsync=False)

    try:
        async with _engine(tmp_path / "root") as engine, anyio.create_task_group() as outer:
            outer.start_soon(watchdog)
            async with anyio.create_task_group() as tg:
                for _ in range(threads + 4):
                    tg.start_soon(upload)
            outer.cancel_scope.cancel()
            assert await engine.is_valid_path_uncached(str(PATH))
    finally:
        limiter.total_tokens = before
    assert not deadlocked, "the import holding the path lock found no worker thread"


async def test_add_dump_makes_no_file_call_on_the_loop(tmp_path: Path) -> None:
    nar = _tree(tmp_path / "src")

    async def root(_path: str) -> None:
        return

    async with _engine(tmp_path / "root") as engine:
        with LoopFileCalls() as loop:
            path = await add_dump(
                engine,
                "tree",
                Method.NAR,
                "sha256",
                frozenset(),
                Pieces(_pieces(nar)),
                root=root,
                auto_optimise=False,
                fsync=False,
            )
        assert await engine.is_valid_path_uncached(path)
    assert loop.calls == []


async def test_a_tree_import_copies_the_files_and_makes_no_file_call_on_the_loop(tmp_path: Path) -> None:
    nar = _tree(tmp_path / "src")
    async with _engine(tmp_path / "root") as engine, engine.roots:
        with LoopFileCalls() as loop:
            await engine.import_nar(_info(nar), Tree(tmp_path / "src"), dont_check_sigs=True)
        assert await engine.is_valid_path_uncached(str(PATH))
        real = engine.layout.real_store_dir / PATH.name
        assert b"".join(dump_path(real)) == nar
    assert loop.calls == []


async def test_a_tree_import_hashes_the_copy_not_the_source(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A copy that differs from its source fails the NAR hash, so a changed source cannot register a wrong hash."""
    nar = _tree(tmp_path / "src")

    def corrupting(src: Path, dest: Path) -> None:
        copy_path(src, dest)
        (dest / "data").chmod(0o644)
        (dest / "data").write_bytes(b"y" * 100_000)

    monkeypatch.setattr(add, "copy_path", corrupting)
    async with _engine(tmp_path / "root") as engine, engine.roots:
        with pytest.raises(AddError, match="hash mismatch"):
            await engine.import_nar(_info(nar), Tree(tmp_path / "src"), dont_check_sigs=True)
        assert not await engine.is_valid_path_uncached(str(PATH))
