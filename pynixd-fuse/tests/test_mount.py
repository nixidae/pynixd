"""A real mount of a two-file file system, read from worker threads, on uvloop as pynixd runs.

Needs `/dev/fuse` and a setuid `fusermount3`, which a build sandbox lacks.
"""

from __future__ import annotations

import errno
import stat
from pathlib import Path
from typing import Final

import anyio
import pyfuse3
import pytest

from pynixd_fuse import Operations, mounted

pytestmark = [
    pytest.mark.anyio,
    pytest.mark.skipif(not Path("/dev/fuse").exists(), reason="no /dev/fuse"),
]

HELLO: Final = pyfuse3.InodeT(pyfuse3.ROOT_INODE + 1)
BROKEN: Final = pyfuse3.InodeT(pyfuse3.ROOT_INODE + 2)
NAMES: Final = {b"hello": HELLO, b"broken": BROKEN}
TEXT: Final = b"hello\n"


@pytest.fixture
def anyio_backend() -> tuple[str, dict[str, bool]]:
    return ("asyncio", {"use_uvloop": True})


class Hello(Operations):
    async def getattr(
        self, inode: pyfuse3.InodeT, ctx: pyfuse3.RequestContext | None = None
    ) -> pyfuse3.EntryAttributes:
        attrs = pyfuse3.EntryAttributes()
        attrs.st_ino = inode
        if inode == pyfuse3.ROOT_INODE:
            attrs.st_mode = stat.S_IFDIR | 0o555
        elif inode in NAMES.values():
            attrs.st_mode = stat.S_IFREG | 0o444
            attrs.st_size = len(TEXT)
        else:
            raise pyfuse3.FUSEError(errno.ENOENT)
        return attrs

    async def lookup(
        self, parent_inode: pyfuse3.InodeT, name: pyfuse3.FileNameT, ctx: pyfuse3.RequestContext
    ) -> pyfuse3.EntryAttributes:
        if parent_inode != pyfuse3.ROOT_INODE or name not in NAMES:
            raise pyfuse3.FUSEError(errno.ENOENT)
        return await self.getattr(NAMES[name])

    async def opendir(self, inode: pyfuse3.InodeT, ctx: pyfuse3.RequestContext) -> pyfuse3.FileHandleT:
        return pyfuse3.FileHandleT(inode)

    async def readdir(self, fh: pyfuse3.FileHandleT, start_id: int, token: pyfuse3.ReaddirToken) -> None:
        for index, (name, inode) in enumerate(NAMES.items()):
            if index >= start_id and not pyfuse3.readdir_reply(token, name, await self.getattr(inode), index + 1):
                return

    async def open(self, inode: pyfuse3.InodeT, flags: pyfuse3.FlagT, ctx: pyfuse3.RequestContext) -> pyfuse3.FileInfo:
        return pyfuse3.FileInfo(fh=inode)

    async def read(self, fh: pyfuse3.FileHandleT, off: int, size: int) -> bytes:
        if fh == BROKEN:
            raise RuntimeError("a bug in a handler")
        return TEXT[off : off + size]


async def test_reads_and_unmounts(tmp_path: Path) -> None:
    mnt = anyio.Path(tmp_path)
    async with mounted(Hello(), tmp_path):
        assert await mnt.is_mount()
        assert sorted([p.name async for p in mnt.iterdir()]) == ["broken", "hello"]
        assert await (mnt / "hello").read_bytes() == TEXT
    assert not await mnt.is_mount()


async def test_handler_exception_is_eio_and_mount_survives(tmp_path: Path) -> None:
    mnt = anyio.Path(tmp_path)
    async with mounted(Hello(), tmp_path):
        with pytest.raises(OSError, match="Input/output error") as raised:
            await (mnt / "broken").read_bytes()
        assert raised.value.errno == errno.EIO
        assert await (mnt / "hello").read_bytes() == TEXT
    assert not await mnt.is_mount()


async def test_outer_cancel_unmounts(tmp_path: Path) -> None:
    mnt = anyio.Path(tmp_path)
    with anyio.CancelScope() as scope:
        async with mounted(Hello(), tmp_path):
            assert await mnt.is_mount()
            scope.cancel()
            await anyio.sleep_forever()
    assert scope.cancelled_caught
    assert not await mnt.is_mount()
