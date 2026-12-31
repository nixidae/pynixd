"""What one piece of work waited for, told once when the wait is over (``docs/design/slow-operations.md``).

The store tells of each use of its database, and of each wait that several callers can share. It knows no tracer: one
observer of the process hears of every :class:`Part`, in the task that waited, and gives it to a trace.
"""

from __future__ import annotations

import contextlib
import time
from enum import StrEnum
from typing import TYPE_CHECKING, Final, NamedTuple

import structlog

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator, Mapping

log = structlog.get_logger(__name__)

__all__ = ["Kind", "Part", "observe", "tell", "timed"]


class Kind(StrEnum):
    """What the time of a part went to."""

    WRITE_QUEUE = "write_queue"
    """The turn among the writers of this process."""
    CONNECTION = "connection"
    WRITE_LOCK = "write_lock"
    """SQLite's own lock, after the turn: another process has it, or a checkpoint."""
    SQLITE = "sqlite"
    """In SQLite, with the disk sync of a COMMIT and each wait for Python's interpreter lock."""
    LOOP = "loop"
    """To the thread of the connection, and back to the event loop."""
    SHARED_READ = "shared_read"
    """A read that another caller does for this one, and the end of the read before it."""
    CALLER = "caller"
    """The caller's own work while it had the connection."""
    WORKER_THREAD = "worker_thread"
    """The wait for a free worker thread."""
    IN_THREAD = "in_thread"
    """The work in the worker thread: files, hashes, locks of paths."""
    STORE_CONNECTION = "store_connection"
    """The wait for a connection to another store."""
    IMPORT_SLOT = "import_slot"
    """The turn to import a path from a cache."""
    SHARED_IMPORT = "shared_import"
    """An import that another caller started."""
    CACHE_ANSWER = "cache_answer"
    """The answers of the caches about one path."""
    CACHE_DOWNLOAD = "cache_download"
    """The bytes of a path from a cache, without the time to write them."""
    STORE_ANSWER = "store_answer"
    """The answer of a builder about paths. It can load them from its caches first."""


class Part(NamedTuple):
    """One wait, or one use of a database, when it is over."""

    name: str
    """The function that used the database, or what was waited for. Never a value: a trace leaves the machine."""
    seconds: float
    spent: Mapping[Kind, float]
    db: str | None = None
    """The file name of the database that was used."""
    behind: str | None = None
    """The write of this process that had the turn when this one asked. There can be more in the queue."""
    error: str | None = None
    """The class of the error or the cancellation that ended it."""


class _Observer:
    """One for the process, as the metrics are."""

    def __init__(self) -> None:
        self.hears: Callable[[Part], None] | None = None
        self.failed = False


_OBSERVER: Final = _Observer()


def observe(hears: Callable[[Part], None] | None) -> None:
    """*hears* gets each :class:`Part` from now on; ``None`` for nobody."""
    _OBSERVER.hears = hears
    _OBSERVER.failed = False


@contextlib.contextmanager
def timed(name: str, kind: Kind) -> Iterator[None]:
    """The body is one wait of *kind*, told when it is over, well or not."""
    asked = time.monotonic()
    error: str | None = None
    try:
        yield
    except BaseException as e:
        error = type(e).__name__
        raise
    finally:
        waited = time.monotonic() - asked
        tell(Part(name, waited, {kind: waited}, error=error))


def tell(part: Part) -> None:
    """Give *part* to the observer. Never raises: a write is committed by now, and an error would say that it failed."""
    if _OBSERVER.hears is None:
        return
    try:
        _OBSERVER.hears(part)
    except Exception:
        if not _OBSERVER.failed:
            _OBSERVER.failed = True
            log.exception("part_not_observed", part=part.name)
