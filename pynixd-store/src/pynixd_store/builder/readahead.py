"""Ask the kernel for a new output's files, many at once, while its first pass reads them one by one.

A build output the kernel has not cached (a reflink copy keeps none of its source's page cache) is read
at queue depth 1 by the reference scan: 691 s for Domicile's 17 GB, 1.08 M-file tree on a gp3 volume
that serves about 1470 of its 6000 IOPS that way (nixidae/nixidae#2145). ``POSIX_FADV_WILLNEED`` starts
each file's read and returns, so :data:`WORKERS` threads keep that many reads in flight ahead of the scan.
On a cached tree each file costs an open, an fadvise and a close, beside the scan.
"""

from __future__ import annotations

import contextlib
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
        for root in roots:
            for path in regular_files(root, stop):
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
