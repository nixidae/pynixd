"""``RLIMIT_FSIZE``: a write past a size fails with an errno partway through a file, in Rust as in Python, as on a full disk."""

from __future__ import annotations

import resource
import signal
from contextlib import contextmanager
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Iterator


@contextmanager
def largest_file(size: int) -> Iterator[None]:
    """No file of this process grows past *size* bytes: the write fails with ``EFBIG``."""
    before = resource.getrlimit(resource.RLIMIT_FSIZE)
    # Its default action ends the process.
    handler = signal.signal(signal.SIGXFSZ, signal.SIG_IGN)
    resource.setrlimit(resource.RLIMIT_FSIZE, (size, before[1]))
    try:
        yield
    finally:
        resource.setrlimit(resource.RLIMIT_FSIZE, before)
        signal.signal(signal.SIGXFSZ, handler)
