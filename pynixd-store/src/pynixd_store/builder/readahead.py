"""Ask the kernel for a new output's files, many at once, while its first pass reads them one by one.

A build output the kernel has not cached (a reflink copy keeps none of its source's page cache) is read
at queue depth 1 by the reference scan: 691 s for Domicile's 17 GB, 1.08 M-file tree on a gp3 volume
that serves about 1470 of its 6000 IOPS that way (nixidae/nixidae#2145). ``POSIX_FADV_WILLNEED`` starts
each file's read and returns, so :data:`WORKERS` threads keep that many reads in flight ahead of the scan.

On a cached tree that work only competes with the scan: 46 s against 16.6 s for 550 k files on aws-arm-big.
So the walk first asks whether its first :data:`SAMPLE` files are cached, and reads ahead only a tree that is
not. A tree is cold or warm as a whole: the build wrote it, or a reflink copy made it.
"""

from __future__ import annotations

import contextlib
import itertools
import os
import queue
import stat
import threading
from typing import TYPE_CHECKING, Final

if TYPE_CHECKING:
    from collections.abc import Iterable, Iterator
    from pathlib import Path

WORKERS: Final = 32
QUEUED: Final = 4096
"""Paths listed ahead of the workers: the walk never holds a whole tree's names."""
_DONE: Final = ""
SAMPLE: Final = 64
COLD_SHARE: Final = 0.125
"""The part of the sample that must be uncached for the read-ahead to run."""


def in_cache(path: str) -> bool | None:
    """Whether the first byte of *path* is in the page cache; ``None`` when the kernel cannot say.

    ``RWF_NOWAIT`` makes the read fail with ``EAGAIN`` instead of waiting for the disk. An empty file is cached.
    """
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NOCTTY | os.O_NONBLOCK)
    except OSError:
        return None
    try:
        os.preadv(fd, [bytearray(1)], 0, os.RWF_NOWAIT)
    except BlockingIOError:
        return False
    except OSError:
        return None
    finally:
        os.close(fd)
    return True


def worth_reading_ahead(answers: Iterable[bool | None]) -> bool:
    """Whether a tree whose sampled files gave *answers* is cold enough to read ahead.

    Unknown answers count for nothing: a kernel that cannot tell keeps the cached tree's cost away.
    """
    known = [answer for answer in answers if answer is not None]
    return bool(known) and known.count(False) >= COLD_SHARE * len(known)


def will_need(path: str) -> None:
    """Start reading *path* into the page cache, and return before the read ends."""
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NOCTTY | os.O_NONBLOCK)
    except OSError:
        return
    try:
        os.posix_fadvise(fd, 0, 0, os.POSIX_FADV_WILLNEED)
    except OSError:
        pass
    finally:
        os.close(fd)


def regular_files(root: Path, stop: threading.Event) -> Iterator[str]:
    """Every regular file under *root*, or *root* itself, in no fixed order; symlinks are not followed."""
    pending = [os.fspath(root)]
    while pending and not stop.is_set():
        path = pending.pop()
        try:
            st = os.lstat(path)
        except OSError:
            continue
        if stat.S_ISREG(st.st_mode):
            yield path
            continue
        if not stat.S_ISDIR(st.st_mode):
            continue
        try:
            with os.scandir(path) as entries:
                for entry in entries:
                    if entry.is_dir(follow_symlinks=False):
                        pending.append(entry.path)
                    elif entry.is_file(follow_symlinks=False):
                        yield entry.path
        except OSError:
            continue


@contextlib.contextmanager
def reading_ahead(roots: Iterable[Path], workers: int = WORKERS) -> Iterator[None]:
    """Read *roots* ahead in the background for the body's length. Nothing it does can fail the body."""
    stop = threading.Event()
    paths: queue.Queue[str] = queue.Queue(QUEUED)

    def walk() -> None:
        found = (path for root in roots for path in regular_files(root, stop))
        sample = list(itertools.islice(found, SAMPLE))
        if worth_reading_ahead(in_cache(path) for path in sample):
            for path in itertools.chain(sample, found):
                # A stop drains the queue, so this put returns, and the walk ends at the check after it.
                paths.put(path)
                if stop.is_set():
                    return
        for _ in range(workers):
            paths.put(_DONE)

    def work() -> None:
        while (path := paths.get()) != _DONE and not stop.is_set():
            will_need(path)

    threads = [threading.Thread(target=walk, name="readahead-walk", daemon=True)]
    threads += [threading.Thread(target=work, name="readahead", daemon=True) for _ in range(workers)]
    for thread in threads:
        thread.start()
    try:
        yield
    finally:
        stop.set()
        with contextlib.suppress(queue.Empty):
            while True:
                paths.get_nowait()
        # A worker blocked on the empty queue wakes on its marker. The walk adds at most one path and its own
        # markers after the drain, which :data:`QUEUED` holds.
        for _ in range(workers):
            paths.put_nowait(_DONE)
        for thread in threads:
            thread.join()
