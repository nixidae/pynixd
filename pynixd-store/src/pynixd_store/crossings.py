"""Where the time of a database call goes: its thread, SQLite, or the way back to the event loop.

Every statement on a connection of :class:`SqliteBackend <pynixd_store.sqlite_db.SqliteBackend>` runs in that connection's thread. The caller waits for the thread to start, for
SQLite, and for its turn in the event loop; a writer waits for the write lock too. From outside these look the same. On dynhetz a registration took 26 ms,
and none of the load, the write lock and the disk explained it (nixidae/nixidae#2364). So once a minute one line says,
for each kind of use of a connection, how long each part took. :func:`pynixd_store.parts.tell` hears of every single use.
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Final, NamedTuple

import structlog

from .parts import Kind, Part, tell

if TYPE_CHECKING:
    from pathlib import Path

log = structlog.get_logger(__name__)

__all__ = ["REPORT_EVERY_S", "Crossings", "Spent", "Use"]

REPORT_EVERY_S: Final = 60.0
_KINDS_IN_REPORT: Final = 12
_SAMPLES_PER_KIND: Final = 5_000
"""Uses of one kind that a report keeps the times of. It counts the rest."""


@dataclass(slots=True)
class Spent:
    """The parts of the calls of one use, added up."""

    calls: int = 0
    to_thread_s: float = 0.0
    """From the call until the thread runs it."""
    sqlite_s: float = 0.0
    """In the thread. Each wait for the interpreter lock is in here, and the Python code of a whole write
    (:meth:`Backend.run_write <pynixd_store.database.Backend.run_write>`); the wait for the write lock is not."""
    back_s: float = 0.0
    """From the end in the thread until the caller goes on."""
    lock_s: float = 0.0
    """The wait for the write lock: ``BEGIN IMMEDIATE`` in the thread."""
    locked_s: float = 0.0
    """From the write lock until the end of COMMIT in the thread. A checkpoint in that COMMIT counts, though the lock is
    free by then."""
    commit_s: float = 0.0
    """COMMIT in the thread. *sqlite_s* and *locked_s* have it too."""
    cpu_s: float = 0.0
    """Of *locked_s*, how long the thread computed. A whole write only, as the next two."""
    runnable_s: float = 0.0
    """Of *locked_s*, how long the thread waited for a processor."""
    blocks: int = 0
    """The blocks that the thread read from a disk with the write lock in hand."""
    commit_blocks: int = 0
    """Of these, the ones that COMMIT read."""


class Use(NamedTuple):
    """One use of a reader's connection, or of the one that writes, in seconds."""

    queue: float
    """The wait for the turn among this process's writers."""
    slot: float
    """The wait for a reader's connection. A write has none."""
    to_thread: float
    sqlite: float
    back: float
    lock: float
    """The wait for the write lock."""
    locked: float
    """How long it held the write lock, the ways to and from the thread in that time included."""
    commit: float
    """How long COMMIT took, which *sqlite* and *locked* have too."""
    cpu: float
    """Of *locked*, how long the thread computed. This and the next two are 0 for all but a whole write."""
    runnable: float
    """Of *locked*, how long the thread waited for a processor. The rest is a wait for the disk or for the interpreter lock."""
    held: float
    """From the connection until it went back. What the parts before *locked* do not add up to is the caller's own work."""
    blocks: int
    """What the thread read from a disk with the write lock in hand, in blocks of 512 bytes. Not a time."""
    commit_blocks: int
    """Of these, what COMMIT read. A frame that goes over an old one in the WAL does that when the kernel has dropped the
    old one: no cache of SQLite helps there."""

    @classmethod
    def of(cls, spent: Spent, *, queue_s: float, slot_s: float, held_s: float) -> Use:
        return cls(
            queue=queue_s,
            slot=slot_s,
            to_thread=spent.to_thread_s,
            sqlite=spent.sqlite_s,
            back=spent.back_s,
            lock=spent.lock_s,
            locked=spent.locked_s,
            commit=spent.commit_s,
            cpu=spent.cpu_s,
            runnable=spent.runnable_s,
            held=held_s,
            blocks=spent.blocks,
            commit_blocks=spent.commit_blocks,
        )


_TIMES: Final = tuple(part for part in Use._fields if part not in {"blocks", "commit_blocks"})


@dataclass(slots=True)
class _Kind:
    uses: int = 0
    calls: int = 0
    held_s: float = 0.0
    locked_s: float = 0.0
    from_disk: int = 0
    """The uses that read from a disk with the write lock in hand."""
    blocks: int = 0
    commit_blocks: int = 0
    samples: list[Use] = field(default_factory=list)


class Crossings:
    """The uses of the connections of the database at *db_path*, by kind, for one line each :data:`REPORT_EVERY_S`."""

    def __init__(self, db_path: Path) -> None:
        self._db_path = db_path
        self._since = time.monotonic()
        self._kinds: dict[str, _Kind] = {}

    def add(
        self, kind: str, use: Use, calls: int = 0, *, behind: str | None = None, error: BaseException | None = None
    ) -> None:
        """One use is over. One that ended with an *error* is not in the line, which says how long good ones take."""
        tell(self._part(kind, use, behind, error))
        if error is not None:
            return
        of = self._kinds.get(kind)
        if of is None:
            of = self._kinds[kind] = _Kind()
        of.uses += 1
        of.calls += calls
        of.held_s += use.held
        of.locked_s += use.locked
        of.from_disk += use.blocks > 0
        of.blocks += use.blocks
        of.commit_blocks += use.commit_blocks
        if len(of.samples) < _SAMPLES_PER_KIND:
            of.samples.append(use)
        now = time.monotonic()
        if now - self._since >= REPORT_EVERY_S:
            self._report(now)

    def _part(self, kind: str, use: Use, behind: str | None, error: BaseException | None) -> Part:
        spent = {
            Kind.WRITE_QUEUE: use.queue,
            Kind.CONNECTION: use.slot,
            Kind.WRITE_LOCK: use.lock,
            Kind.SQLITE: use.sqlite,
            Kind.LOOP: use.to_thread + use.back,
        }
        spent[Kind.CALLER] = max(use.held - use.lock - use.sqlite - use.to_thread - use.back, 0.0)
        failed = None if error is None else type(error).__name__
        return Part(kind, use.queue + use.slot + use.held, spent, self._db_path.name, behind, failed)

    def _report(self, now: float) -> None:
        kinds, seconds = self._kinds, now - self._since
        self._kinds, self._since = {}, now
        most = sorted(kinds.items(), key=lambda item: -item[1].held_s)[:_KINDS_IN_REPORT]
        log.info(
            "db_crossings",
            db_path=str(self._db_path),
            seconds=round(seconds, 1),
            uses=sum(of.uses for of in kinds.values()),
            calls=sum(of.calls for of in kinds.values()),
            # [median, 95 %, maximum] of one use, in ms.
            kinds=[
                {"kind": kind, "uses": of.uses, "calls": of.calls, "locked_s": round(of.locked_s, 2)}
                | {"from_disk": of.from_disk}
                # The sum of all uses, in KiB: before COMMIT, and in it.
                | {"read_kib": [(of.blocks - of.commit_blocks) // 2, of.commit_blocks // 2]}
                | {f"{part}_ms": _spread([getattr(use, part) for use in of.samples]) for part in _TIMES}
                for kind, of in most
            ],
        )


def _spread(seconds: list[float]) -> list[float]:
    ordered = sorted(seconds)
    last = len(ordered) - 1
    return [round(ordered[int(last * share)] * 1000, 2) for share in (0.5, 0.95, 1.0)]
