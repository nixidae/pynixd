"""What the kernel says the calling thread did: how long it waited for a processor, and what it read from disk.

A clock on the wall cannot tell a slow disk from a busy machine. :mod:`crossings` reports both for a write that holds the
write lock (nixidae/nixidae#2364), so nothing here gives up the interpreter lock: to get it back can take 20 ms.
"""

from __future__ import annotations

import ctypes
import resource
import threading
from pathlib import Path
from typing import TYPE_CHECKING, Final

if TYPE_CHECKING:
    from io import FileIO

__all__ = ["blocks_read", "runnable_s"]

_SCHEDSTAT: Final = Path("/proc/thread-self/schedstat")
_WHO: Final[int | None] = getattr(resource, "RUSAGE_THREAD", None)
"""Linux only."""
_LINE: Final = 64
"""Three numbers of 20 digits at most, and in practice far fewer."""

# `PyDLL` keeps the interpreter lock during the call. `os.pread` gives it up, and beside a busy thread it then takes 5.8 ms
# at 95 %, not 0.05 ms.
_PREAD: Final = ctypes.PyDLL(None).pread
_PREAD.argtypes = [ctypes.c_int, ctypes.c_void_p, ctypes.c_size_t, ctypes.c_int64]
_PREAD.restype = ctypes.c_ssize_t


class _Mine(threading.local):
    """The file of this thread. It closes with the thread."""

    def __init__(self) -> None:
        self.line = ctypes.create_string_buffer(_LINE)
        self.file: FileIO | None
        try:
            self.file = _SCHEDSTAT.open("rb", buffering=0)
        except OSError:
            self.file = None


_MINE: Final = _Mine()


def runnable_s() -> float:
    """How long this thread was ready to run and had no processor, since it began; 0 where the kernel does not say.

    The first call of a thread opens a file, which gives up the interpreter lock: make it before the lock that counts.
    """
    if _MINE.file is None:
        return 0.0
    read = _PREAD(_MINE.file.fileno(), _MINE.line, _LINE, 0)
    # The time on a processor, the time without one, and the number of turns, in nanoseconds.
    numbers = _MINE.line.raw[: max(read, 0)].split()
    return int(numbers[1]) / 1e9 if len(numbers) == 3 else 0.0


def blocks_read() -> int:
    """How many blocks of 512 bytes this thread read from a disk, since it began; 0 where the kernel does not say."""
    return 0 if _WHO is None else resource.getrusage(_WHO).ru_inblock
