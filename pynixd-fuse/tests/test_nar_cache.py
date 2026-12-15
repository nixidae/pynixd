"""`NarCache` evicts the least recently used file that no read holds, and `OpenFiles` closes no descriptor a read
holds."""

from __future__ import annotations

import os
from typing import TYPE_CHECKING

import pytest

from pynixd_fuse.nar_cache import CacheRefused, Gone, Identity, NarCache, OpenFiles

if TYPE_CHECKING:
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
    async with files.reading("a", path, identity) as fd:
        files.forget("a")
        assert files.busy("a")
        assert os.pread(fd, 3, 0) == b"abc"
    assert not files.busy("a")
    with pytest.raises(OSError):
        os.fstat(fd)


async def test_a_replaced_file_is_gone(tmp_path: Path) -> None:
    path = tmp_path / "a.nar"
    path.write_bytes(b"abc")
    identity = _identity(path)
    (tmp_path / "b").write_bytes(b"abd")
    (tmp_path / "b").replace(path)
    with pytest.raises(Gone):
        async with OpenFiles().reading("a", path, identity):
            pass
    path.unlink()
    with pytest.raises(Gone):
        async with OpenFiles().reading("a", path, identity):
            pass
