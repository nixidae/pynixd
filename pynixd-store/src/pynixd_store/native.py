"""``pynixd_native``, the per-file work in Rust off the GIL, when the package carries it (nixidae/nixidae#2153).

Each caller keeps a Python path for a build without the extension, and for the case hack, which the Rust NAR does
not do. :func:`backend` says which one ran, for the build span.
"""

from __future__ import annotations

import os
from typing import TYPE_CHECKING, Final

if TYPE_CHECKING:
    from types import ModuleType

_built: ModuleType | None
try:
    import pynixd_native as _built
except ImportError:  # A build without the extension: each caller takes its Python path, and `backend` says so.
    _built = None

module: ModuleType | None = _built
"""The extension, or None. Read it at each call, so a test can take it away."""

MAX_THREADS: Final = 32
"""The most threads one call starts."""


def threads() -> int:
    """Threads for one call: :data:`MAX_THREADS`, or the processors this process may run on if fewer."""
    return min(MAX_THREADS, os.process_cpu_count() or 1)


def backend() -> str:
    """``native`` when the extension is built, ``python`` when every caller falls back."""
    return "python" if module is None else "native"
