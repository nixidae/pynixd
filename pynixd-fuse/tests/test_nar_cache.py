"""`NarCache` evicts the least recently used file that no read holds, and `OpenFiles` closes no descriptor a read
holds."""

from __future__ import annotations

import errno
import os
import tempfile
from typing import TYPE_CHECKING

import pytest

from pynixd_fuse.nar_cache import INLINE_READ, CacheRefused, Gone, Identity, NarCache, OpenFiles, pread

if TYPE_CHECKING:
    from collections.abc import Callable
    from pathlib import Path

pytestmark = pytest.mark.anyio


def _idle(key: str) -> bool:
    return False


def _put(cache: NarCache, key: str, size: int) -> list[str]:
    cache.file(key).write_bytes(b"x" * size)
    return cache.reserve(size, _idle) + cache.add(key, size, _idle)


def _identity(path: Path) -> Identity:
    fd = os.open(path, os.O_RDONLY)
    try:
        return Identity.of(fd)
    finally:
        os.close(fd)


async def test_a_scan_orders_by_mtime_and_takes_leftover_parts(tmp_path: Path) -> None:
    for at, key in enumerate(["b", "a", "c"]):
        (tmp_path / f"{key}.nar").write_bytes(b"x" * 10)
        os.utime(tmp_path / f"{key}.nar", ns=(at * 10**9, at * 10**9))
    (tmp_path / ".part-1.nar").write_bytes(b"half")
    cache = NarCache(tmp_path, budget=20)
    await cache.scan()
    assert not (tmp_path / ".part-1.nar").exists()
    assert cache.used == 30
    assert _put(cache, "d", 0) == ["b"]


@pytest.mark.parametrize("mode", [0o770, 0o707, 0o777])
async def test_a_scan_refuses_a_directory_others_can_write(tmp_path: Path, mode: int) -> None:
    directory = tmp_path / "cache"
    directory.mkdir()
    directory.chmod(mode)
    with pytest.raises(CacheRefused):
        await NarCache(directory).scan()
    directory.chmod(0o755)
    await NarCache(directory).scan()


async def test_eviction_takes_the_least_recently_used(tmp_path: Path) -> None:
    cache = NarCache(tmp_path, budget=20)
    await cache.scan()
    assert _put(cache, "a", 10) == []
    assert _put(cache, "b", 10) == []
    cache.use("a")
    assert _put(cache, "c", 10) == ["b"]


async def test_eviction_spares_a_busy_file_and_the_newest(tmp_path: Path) -> None:
    cache = NarCache(tmp_path, budget=5)
    await cache.scan()
    _put(cache, "a", 10)
    cache.file("b").write_bytes(b"x" * 10)
    assert cache.reserve(10, lambda key: key == "a") == []
    assert cache.add("b", 10, lambda key: key == "a") == []
    assert "a" in cache
    assert "b" in cache
    assert cache.add("c", 0, _idle) == ["a", "b"]


async def test_the_used_bytes_follow_every_change(tmp_path: Path) -> None:
    """`used` is a running total: each way a file enters or leaves the cache moves it."""
    cache = NarCache(tmp_path, budget=25)
    await cache.scan()
    _put(cache, "a", 10)
    _put(cache, "b", 10)
    assert cache.used == 20
    cache.discard("a")
    cache.discard("a")
    cache.remove(["a"])
    assert cache.used == 10
    _put(cache, "b", 4)
    assert cache.used == 4
    assert _put(cache, "c", 25) == ["b"]
    cache.remove(["b"])
    assert cache.used == 25
    await cache.scan()
    assert cache.used == 25


async def test_a_reservation_makes_room_before_the_download(tmp_path: Path) -> None:
    cache = NarCache(tmp_path, budget=15)
    await cache.scan()
    _put(cache, "a", 10)
    assert cache.reserve(10, _idle) == ["a"]
    cache.release(10)
    assert cache.used == 0


async def test_a_held_descriptor_stays_open_past_forget_and_capacity(tmp_path: Path) -> None:
    files = OpenFiles(capacity=0)
    path = tmp_path / "a.nar"
    path.write_bytes(b"abc")
    identity = _identity(path)
    fd = await files.hold("a", path, identity)
    files.forget("a")
    assert files.busy("a")
    assert os.pread(fd, 3, 0) == b"abc"
    files.release("a")
    assert not files.busy("a")
    with pytest.raises(OSError):
        os.fstat(fd)


async def test_idle_descriptors_past_the_capacity_close(tmp_path: Path) -> None:
    files = OpenFiles(capacity=1)
    held = []
    for key in ("a", "b"):
        path = tmp_path / f"{key}.nar"
        path.write_bytes(b"abc")
        held.append(await files.hold(key, path, _identity(path)))
        files.release(key)
    with pytest.raises(OSError):
        os.fstat(held[0])
    os.fstat(held[1])
    files.close()


async def test_a_replaced_file_is_gone(tmp_path: Path) -> None:
    path = tmp_path / "a.nar"
    path.write_bytes(b"abc")
    identity = _identity(path)
    (tmp_path / "b").write_bytes(b"abd")
    (tmp_path / "b").replace(path)
    with pytest.raises(Gone):
        await OpenFiles().hold("a", path, identity)
    path.unlink()
    with pytest.raises(Gone):
        await OpenFiles().hold("a", path, identity)


def _nowait(cached: int | None) -> Callable[[int, list[bytearray], int, int], int]:
    """`os.preadv` as the kernel answers `RWF_NOWAIT` when only *cached* bytes of the range are in the page cache:
    all of them with `None`, and EAGAIN with 0."""
    real = os.preadv

    def preadv(fd: int, buffers: list[bytearray], offset: int, flags: int) -> int:
        assert flags == os.RWF_NOWAIT
        if cached == 0:
            raise BlockingIOError(errno.EAGAIN, os.strerror(errno.EAGAIN))
        [buffer] = buffers
        view = memoryview(buffer)[: len(buffer) if cached is None else cached]
        return real(fd, [view], offset, flags)

    return preadv


@pytest.mark.parametrize("cached", [None, 0, 3])
@pytest.mark.parametrize("length", [0, 5, INLINE_READ, INLINE_READ + 1])
async def test_a_read_returns_the_range_however_much_is_cached(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, length: int, cached: int | None
) -> None:
    path = tmp_path / "a.nar"
    data = os.urandom(3 * INLINE_READ)
    path.write_bytes(data)
    monkeypatch.setattr(os, "preadv", _nowait(cached))
    fd = os.open(path, os.O_RDONLY)
    try:
        assert await pread(fd, length, 7) == data[7 : 7 + length]
        assert await pread(fd, length, len(data) - 2) == data[-2:][:length]
    finally:
        os.close(fd)


@pytest.mark.skipif(not os.path.isdir("/dev/shm"), reason="no tmpfs at /dev/shm")
async def test_a_read_works_where_the_filesystem_refuses_nowait() -> None:
    """tmpfs answers `RWF_NOWAIT` with EOPNOTSUPP, not EAGAIN: the read goes to a thread."""
    data = os.urandom(64)
    fd, name = tempfile.mkstemp(dir="/dev/shm")
    try:
        os.write(fd, data)
        assert await pread(fd, 16, 8) == data[8:24]
    finally:
        os.close(fd)
        os.unlink(name)
