"""NAR files on disk, named by NAR hash, kept across mounts within a byte budget.

A file here is only a copy: a view checks it against a signed NAR hash before its first read, so a damaged file costs
a download. The check holds only until another write: so the directory must be the view's user's alone, and the
scan refuses one that another user owns or can write to. A file being written has a `.part-` name; one left by a
crash goes at the next scan.

`OpenFiles` shares one descriptor per NAR among the reads. It closes a descriptor only when no read holds it: a
read on a worker thread that outlives its descriptor would read whatever file the number names next.
"""

from __future__ import annotations

import collections
import contextlib
import errno
import os
from dataclasses import dataclass
from typing import TYPE_CHECKING, Final

import anyio
import structlog

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable
    from pathlib import Path

    from pynixd_store.nar_info import NarInfo

_log = structlog.get_logger()

CACHE_BYTES: Final = 8 * 2**30
OPEN_FILES: Final = 64
"""Descriptors kept open with no read on them. A read in flight holds its own past this bound."""

INLINE_READ: Final = 2**17
"""Bytes a read copies on the loop from the page cache. Measured on btrfs: 1 µs for 4 KiB and 12 µs for 128 KiB
inline, against 26 and 37 µs through a worker thread. A larger copy runs on a thread, so it does not delay the small
reads behind it: 1 MiB takes 97 µs."""

PART_PREFIX: Final = ".part-"
SUFFIX: Final = ".nar"


def cache_key(info: NarInfo) -> str:
    algorithm, digest = info.nar_hash
    return f"{algorithm}-{digest.hex()}"


@dataclass(frozen=True, slots=True)
class Identity:
    """The file a descriptor names. A file put in a NAR's place by name has another identity."""

    device: int
    inode: int

    @classmethod
    def of(cls, fd: int) -> Identity:
        st = os.fstat(fd)
        return cls(st.st_dev, st.st_ino)


class CacheRefused(Exception):
    """A cache directory another user could change files in."""


class NarCache:
    """*directory*'s NAR files, least recently used first, at most about *budget* bytes.

    The budget is soft: a file in use stays, and so does the newest file, even past it.
    """

    def __init__(self, directory: Path, budget: int = CACHE_BYTES) -> None:
        self.directory = directory
        self.budget = budget
        self._sizes: collections.OrderedDict[str, int] = collections.OrderedDict()
        self._stored = 0
        """The sum of `_sizes`: a sum per eviction step held the loop 23 ms to admit a NAR among 10,000."""
        self._reserved = 0

    def file(self, key: str) -> Path:
        return self.directory / f"{key}{SUFFIX}"

    def __contains__(self, key: str) -> bool:
        return key in self._sizes

    @property
    def used(self) -> int:
        return self._stored + self._reserved

    async def scan(self) -> None:
        found = await anyio.to_thread.run_sync(self._scan)
        self._sizes = collections.OrderedDict((key, size) for _, key, size in sorted(found))
        self._stored = sum(self._sizes.values())

    def _scan(self) -> list[tuple[int, str, int]]:
        self.directory.mkdir(mode=0o700, parents=True, exist_ok=True)
        st = self.directory.stat()
        if st.st_uid != os.geteuid() or st.st_mode & 0o022:
            raise CacheRefused(f"{self.directory} is not the view's alone: another user owns it or can write to it")
        found = []
        for entry in os.scandir(self.directory):
            if entry.name.startswith(PART_PREFIX):
                with contextlib.suppress(FileNotFoundError):  # another scan of the same directory took it
                    os.unlink(entry.path)
            elif entry.name.endswith(SUFFIX) and entry.is_file(follow_symlinks=False):
                st = entry.stat(follow_symlinks=False)
                found.append((st.st_mtime_ns, entry.name.removesuffix(SUFFIX), st.st_size))
        return found

    def fits(self, size: int) -> bool:
        """Whether *size* more bytes fit the budget with no file evicted."""
        return self.used + size <= self.budget

    def use(self, key: str) -> None:
        if key in self._sizes:
            self._sizes.move_to_end(key)

    def reserve(self, size: int, busy: Callable[[str], bool]) -> list[str]:
        """Room for a NAR of *size* bytes about to be written; the keys that go to make it."""
        self._reserved += size
        return self._evict(busy, keep=None)

    def release(self, size: int) -> None:
        self._reserved -= size

    def add(self, key: str, size: int, busy: Callable[[str], bool]) -> list[str]:
        """*key*'s file is in place, *size* bytes of what `reserve` held; the keys that go to make room."""
        self._reserved -= size
        self._stored += size - self._sizes.get(key, 0)
        self._sizes[key] = size
        self._sizes.move_to_end(key)
        return self._evict(busy, keep=key)

    def discard(self, key: str) -> None:
        self._stored -= self._sizes.pop(key, 0)

    def _evict(self, busy: Callable[[str], bool], keep: str | None) -> list[str]:
        """The least recently used keys whose files make room, dropped from the cache. Walks only as far as it
        must."""
        excess = self.used - self.budget
        gone: list[str] = []
        for key, size in self._sizes.items():
            if excess <= 0:
                break
            if key != keep and not busy(key):
                gone.append(key)
                excess -= size
        for key in gone:
            self.discard(key)
        return gone

    def remove(self, keys: Iterable[str]) -> None:
        """Unlink *keys*' files. Blocking: a caller runs it on a worker thread."""
        for key in keys:
            with contextlib.suppress(FileNotFoundError):  # gone already, by hand say
                self.file(key).unlink()


class Gone(Exception):
    """The NAR's file is not the one that was checked: removed, or replaced by name."""


class OpenFiles:
    def __init__(self, capacity: int = OPEN_FILES) -> None:
        self._capacity = capacity
        self._fds: collections.OrderedDict[str, int] = collections.OrderedDict()
        self._holds: collections.Counter[str] = collections.Counter()
        self._stale: set[str] = set()

    def busy(self, key: str) -> bool:
        return self._holds[key] > 0

    async def hold(self, key: str, path: Path, identity: Identity) -> int:
        """A descriptor of *path* that no other task closes until `release`."""
        fd = self._fds.get(key)
        if fd is None:
            fd = await anyio.to_thread.run_sync(_open, path, identity)
            if key in self._fds:
                os.close(fd)
                fd = self._fds[key]
            else:
                self._fds[key] = fd
                self._stale.discard(key)
        self._fds.move_to_end(key)
        self._holds[key] += 1
        return fd

    def release(self, key: str) -> None:
        self._holds[key] -= 1
        # `_trim` walks every descriptor: 4 µs a read with 64 open, against a read's 5 µs.
        if self._stale or len(self._fds) > self._capacity:
            self._trim()

    def forget(self, key: str) -> None:
        """Close *key*'s descriptor once no read holds it."""
        self._stale.add(key)
        self._trim()

    def _trim(self) -> None:
        for key in [key for key in self._stale if not self.busy(key)]:
            if key in self._fds:
                self._close(key)
            self._stale.discard(key)
        idle = [key for key in self._fds if not self.busy(key)]
        for key in idle[: max(0, len(self._fds) - self._capacity)]:
            self._close(key)

    def _close(self, key: str) -> None:
        os.close(self._fds.pop(key))
        self._holds.pop(key, None)
        self._stale.discard(key)

    def close(self) -> None:
        for key in list(self._fds):
            self._close(key)


async def pread(fd: int, length: int, offset: int) -> bytes:
    """*length* bytes of *fd* at *offset*, or fewer at its end.

    A read the page cache holds, up to `INLINE_READ`, runs on the loop: `RWF_NOWAIT` makes the kernel refuse it
    rather than wait for the disk. Every other read runs on a worker thread.
    """
    if length <= INLINE_READ:
        buffer = bytearray(length)
        try:
            done = os.preadv(fd, [buffer], offset, os.RWF_NOWAIT)
        except OSError as e:
            # EAGAIN: not in the page cache. EOPNOTSUPP: a filesystem without `RWF_NOWAIT`, tmpfs among them.
            if e.errno not in {errno.EAGAIN, errno.EOPNOTSUPP}:
                raise
            done = 0
        if done == length:
            return bytes(buffer)
        # Part of the range is not in the page cache.
        rest = await anyio.to_thread.run_sync(os.pread, fd, length - done, offset + done)
        return bytes(buffer[:done]) + rest
    return await anyio.to_thread.run_sync(os.pread, fd, length, offset)


def _open(path: Path, identity: Identity) -> int:
    try:
        fd = os.open(path, os.O_RDONLY | os.O_CLOEXEC)
    except FileNotFoundError:
        raise Gone(str(path)) from None
    if Identity.of(fd) != identity:
        os.close(fd)
        raise Gone(str(path))
    return fd
