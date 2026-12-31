"""An import that fails part way leaves the store as it found it, and the next import of the path works.

The NAR is unpacked while it streams in (`add.nar_stage`), into a locked `tmp-` directory of the store. Each way
the stream or the disk can fail must remove that directory, write no `.links` entry, keep the path invalid and
release its lock. A cancel must reach the worker thread that unpacks, or the cleanup waits for a client that
never sends again.
"""

from __future__ import annotations

import errno
import hashlib
import os
import struct
import threading
import tracemalloc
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
from pynixd_store import nar_fs, native
from pynixd_store.add import AddError
from pynixd_store.create_store import open_local_store
from pynixd_store.engine import StoreEngine
from pynixd_store.local_store_db import LocalStoreDB
from pynixd_store.nar_fs import dump_path
from pynixd_store.payload import Nar
from pynixd_store.source import Pieces
from pynixd_store.store_layout import StoreLayout
from tests._conftest.file_limit import largest_file
from tests._conftest.rust import NEEDS_RUST

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Iterator
    from pathlib import Path
    from typing import BinaryIO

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

PATH = StorePath(path=f"/nix/store/{'1' * 32}-tree")

LARGE = 1024 * 1024
"""Past `INLINE_LINK_LIMIT`, so the file is written as it arrives, not held."""


async def _config() -> dict[str, Any]:
    return CONFIG


@asynccontextmanager
async def _engine(root: Path) -> AsyncIterator[StoreEngine]:
    layout = StoreLayout.chroot(root)
    big_lock = await anyio.to_thread.run_sync(open_local_store, layout, {}, "2.34.0")
    try:
        engine = StoreEngine(layout, writes=True, read_config=_config, on_change=lambda _: None, name="test")
        async with await LocalStoreDB.open(layout) as engine.db:
            yield engine
    finally:
        os.close(big_lock)


def _tree(at: Path) -> bytes:
    at.mkdir()
    (at / "small").write_bytes(b"small\n")
    (at / "large").write_bytes(bytes(range(256)) * (LARGE // 256))
    (at / "link").symlink_to("large")
    return b"".join(dump_path(at))


def _info(nar_hash: bytes, nar_size: int) -> ValidPathInfo:
    return ValidPathInfo(
        path=PATH,
        info=UnkeyedValidPathInfo(
            nar_hash=NARHash(hash=nar_hash.hex()),
            references=set(),
            registration_time=Time(ts=0),
            nar_size=nar_size,
            ultimate=False,
            sigs=set(),
            ca=WireContentAddress(value=""),
        ),
    )


async def _pieces(data: bytes, *, then_stall: bool = False) -> AsyncIterator[bytes]:
    for start in range(0, len(data), 32 * 1024):
        yield data[start : start + 32 * 1024]
    if then_stall:
        await anyio.sleep_forever()


def _store_entries(engine: StoreEngine) -> set[str]:
    """What the store directory holds besides lock files: a failed import keeps its lock file, as Nix's does."""
    return {name for name in os.listdir(engine.layout.real_store_dir) if not name.endswith(".lock")}


def _links(engine: StoreEngine) -> list[str]:
    links = engine.layout.real_store_dir / ".links"
    return sorted(os.listdir(links)) if links.exists() else []


async def _left_clean(engine: StoreEngine, before: set[str], nar: bytes, *, auto_optimise: bool) -> None:
    """No temporary directory, no `.links` entry, the path invalid; then the whole NAR imports."""
    assert _store_entries(engine) == before
    assert _links(engine) == []
    assert not await engine.is_valid_path_uncached(PATH.path)
    with anyio.fail_after(30):
        await engine.add_to_store(
            _info(hashlib.sha256(nar).digest(), len(nar)),
            Nar(Pieces(_pieces(nar))),
            repair=False,
            auto_optimise=auto_optimise,
            fsync=False,
        )
    assert await engine.is_valid_path_uncached(PATH.path)


@pytest.mark.parametrize("auto_optimise", [False, True])
@pytest.mark.parametrize("cut", [0.1, 0.5, 0.99])
async def test_a_truncated_stream_leaves_nothing(tmp_path: Path, auto_optimise: bool, cut: float) -> None:
    """The client goes away mid-NAR: the source ends, and the parser raises `ArchiveEnded`."""
    nar = _tree(tmp_path / "src")
    async with _engine(tmp_path / "root") as engine:
        before = _store_entries(engine)
        with pytest.raises(AddError, match="unexpected end of the archive"):
            await engine.add_to_store(
                _info(hashlib.sha256(nar).digest(), len(nar)),
                Nar(Pieces(_pieces(nar[: int(len(nar) * cut)]))),
                repair=False,
                auto_optimise=auto_optimise,
                fsync=False,
            )
        await _left_clean(engine, before, nar, auto_optimise=auto_optimise)


@pytest.mark.parametrize("auto_optimise", [False, True])
async def test_a_cancel_reaches_the_unpacking_thread(tmp_path: Path, auto_optimise: bool) -> None:
    """The client stops sending mid-NAR and the session is cancelled: the import ends at once, and cleans up.

    The unpack runs on a worker thread blocked in `BlockingReader`'s read on the loop. Unless the cancel reaches
    that read, the shielded cleanup waits for the thread, and the thread waits for a client that never sends.
    """
    nar = _tree(tmp_path / "src")
    caught: list[bool] = []
    errors: list[BaseException] = []

    async def scenario() -> None:
        async with _engine(tmp_path / "root") as engine:
            before = _store_entries(engine)
            with anyio.move_on_after(0.5) as scope:
                await engine.add_to_store(
                    _info(hashlib.sha256(nar).digest(), len(nar)),
                    Nar(Pieces(_pieces(nar[: len(nar) // 2], then_stall=True))),
                    repair=False,
                    auto_optimise=auto_optimise,
                    fsync=False,
                )
            caught.append(scope.cancelled_caught)
            await _left_clean(engine, before, nar, auto_optimise=auto_optimise)

    def run() -> None:
        try:
            anyio.run(scenario)
        except BaseException as error:  # noqa: BLE001 -- handed to the test's thread, which raises it
            errors.append(error)

    # Its own loop on a daemon thread: an import the cancel cannot reach blocks its loop for good, and neither
    # `fail_after` nor the per-test timeout can end a wait that a shield holds. Measured: the unit phase hung.
    thread = threading.Thread(target=run, name="cancelled-import", daemon=True)
    thread.start()
    await anyio.to_thread.run_sync(thread.join, 30, abandon_on_cancel=True)
    assert not thread.is_alive(), "the cancelled import never ended"
    if errors:
        raise errors[0]
    assert caught == [True]


class _FullDisk:
    """A file that takes *room* bytes, then fails as a full file system does."""

    def __init__(self, file: BinaryIO, room: int) -> None:
        self._file = file
        self._room = room

    def write(self, data: bytes) -> int:
        if len(data) > self._room:
            raise OSError(errno.ENOSPC, os.strerror(errno.ENOSPC))
        self._room -= len(data)
        return self._file.write(data)

    def close(self) -> None:
        self._file.close()


@NEEDS_RUST
@pytest.mark.parametrize("auto_optimise", [False, True])
async def test_a_write_that_fails_in_rust_leaves_nothing(tmp_path: Path, auto_optimise: bool) -> None:
    nar = _tree(tmp_path / "src")
    async with _engine(tmp_path / "root") as engine:
        before = _store_entries(engine)
        with largest_file(LARGE // 2), pytest.raises(OSError, match="File too large"):
            await engine.add_to_store(
                _info(hashlib.sha256(nar).digest(), len(nar)),
                Nar(Pieces(_pieces(nar))),
                repair=False,
                auto_optimise=auto_optimise,
                fsync=False,
            )
        await _left_clean(engine, before, nar, auto_optimise=auto_optimise)


@pytest.mark.parametrize("auto_optimise", [False, True])
async def test_a_full_disk_mid_file_leaves_nothing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, auto_optimise: bool
) -> None:
    nar = _tree(tmp_path / "src")
    monkeypatch.setattr(native, "module", None)
    create = nar_fs.create_file

    def full(at: bytes, *, executable: bool) -> Any:
        return _FullDisk(create(at, executable=executable), LARGE // 2)

    async with _engine(tmp_path / "root") as engine:
        before = _store_entries(engine)
        monkeypatch.setattr(nar_fs, "create_file", full)
        with pytest.raises(OSError, match="No space left on device") as raised:
            await engine.add_to_store(
                _info(hashlib.sha256(nar).digest(), len(nar)),
                Nar(Pieces(_pieces(nar))),
                repair=False,
                auto_optimise=auto_optimise,
                fsync=False,
            )
        assert raised.value.errno == errno.ENOSPC
        monkeypatch.setattr(nar_fs, "create_file", create)
        await _left_clean(engine, before, nar, auto_optimise=auto_optimise)


def _string(data: bytes) -> bytes:
    return struct.pack("<Q", len(data)) + data + b"\0" * (-len(data) % 8)


def _one_file_nar(size: int) -> Iterator[bytes]:
    """The NAR of one regular file of *size* bytes, made as it is read: no piece is ever all of it."""
    yield b"".join(_string(tag) for tag in (b"nix-archive-1", b"(", b"type", b"regular", b"contents"))
    yield struct.pack("<Q", size)
    piece = bytes(range(256)) * 128
    left = size
    while left:
        out = piece[: min(len(piece), left)]
        left -= len(out)
        yield out
    yield b"\0" * (-size % 8) + _string(b")")


async def _lazy(pieces: Iterator[bytes]) -> AsyncIterator[bytes]:
    for piece in pieces:
        yield piece


@pytest.mark.parametrize("auto_optimise", [False, True])
async def test_a_size_that_lies_fails_without_space(tmp_path: Path, auto_optimise: bool) -> None:
    """A NAR that claims a 1 TiB file and ends after 1 MiB: nothing is allocated from the claim."""
    claimed = 1 << 40
    pieces = _one_file_nar(claimed)
    head = [next(pieces), next(pieces)]
    body = b"".join(next(pieces) for _ in range(LARGE // (256 * 128)))
    async with _engine(tmp_path / "root") as engine:
        before = _store_entries(engine)
        with anyio.fail_after(10), pytest.raises(AddError, match="unexpected end of the archive"):
            await engine.add_to_store(
                _info(bytes(32), claimed),
                Nar(Pieces(_lazy(iter([*head, body])))),
                repair=False,
                auto_optimise=auto_optimise,
                fsync=False,
            )
        assert _store_entries(engine) == before
        assert _links(engine) == []


async def test_a_large_file_streams_through_a_bounded_buffer(tmp_path: Path) -> None:
    """A 256 MiB file imports with a few MiB of Python memory: no stage holds a file or the NAR whole."""
    size = 256 * 1024 * 1024
    digest = hashlib.sha256()
    nar_size = 0
    for piece in _one_file_nar(size):
        digest.update(piece)
        nar_size += len(piece)
    async with _engine(tmp_path / "root") as engine:
        tracemalloc.start()
        try:
            await engine.add_to_store(
                _info(digest.digest(), nar_size),
                Nar(Pieces(_lazy(_one_file_nar(size)))),
                repair=False,
                auto_optimise=True,
                fsync=False,
            )
            _, peak = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()
        assert await engine.is_valid_path_uncached(PATH.path)
    assert peak < 16 * 1024 * 1024, f"peak {peak} bytes"
