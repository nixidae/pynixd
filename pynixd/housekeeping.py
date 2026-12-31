"""What a rented machine does after its builds: the uploads of :class:`~pynixd.large_results.LargeResults`, or the rounds of
:class:`~pynixd.pool_store_writer.PoolStoreWriter`.

A build leaves a note and answers. The work starts when the machine has built nothing for :data:`START_SECONDS`, goes
aside for a new build, and the controller keeps the machine until a sample of its health says ``done``.
``docs/design/shared-pool-store.md``, "Housekeeping".
"""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Final, Protocol

import anyio
import structlog

from pynixd_store.temp_roots import ROOTS_CLOSE_SECONDS, RootWriteError

from .psi import HousekeepingState

if TYPE_CHECKING:
    from collections.abc import Callable, Collection, Sequence

    from pynixd_store.store_path import StorePath
    from pynixd_store.temp_roots import TempRoots

    from .large_results import LargeResults

log = structlog.get_logger(__name__)

START_SECONDS: Final = 5.0
"""How long the machine has built nothing when the work starts. By then the controller reads the results."""
SAID_CHARACTERS: Final = 1000
"""How much of its last round a machine tells: it goes with each sample."""
NOTE_SECONDS: Final = 10.0
"""What the note of a build may take. The build waits for it, and a temporary root waits for a collector that runs."""
LIMIT_SECONDS: Final = 600.0
"""How long after its last build a machine works whose controller names no limit."""
MARGIN_SECONDS: Final = 60.0
"""How long before that limit a round stops, so that it can end the paths that it is at."""
MOST_NOTES: Final = 100
"""A machine that always builds does no housekeeping, and each note holds a temporary root."""


@dataclass(slots=True, eq=False)
class Note:
    """What one build left."""

    outputs: set[StorePath]
    """What it made, when that may go to other machines."""
    inputs: set[StorePath]
    """What it could read, when that may go to other machines."""
    used: set[StorePath]
    """What it could read or answered with, for the last use alone."""
    roots: TempRoots
    """Holds all three until the work is done."""
    outputs_done: bool = False
    said: list[str] = field(default_factory=list)


class Rounds(Protocol):
    """Works off all notes at once (:class:`~pynixd.pool_store_writer.PoolStoreWriter`)."""

    def stop(self) -> None:
        """End the round that runs, after the paths that it is at."""

    def machine_ends(self) -> None: ...

    async def work(self, notes: Sequence[Note], seconds: float, /) -> tuple[bool, list[str]]:
        """Whether *notes* are worked off, and what to tell the controller. It raises nothing, and stops after *seconds*."""
        ...


class Housekeeping:
    """The notes of the builds of this machine, and the one task that works them off: with *rounds* all at once."""

    def __init__(
        self, results: LargeResults, temp_roots: Callable[[], TempRoots], rounds: Rounds | None = None
    ) -> None:
        self._results = results
        self._rounds = rounds
        self._temp_roots = temp_roots
        self.allowed = False
        """Whether the controller waits for the work (:attr:`~pynixd.provisioning.ticket.Lease.housekeeping_seconds`).
        Without it a build uploads before its answer: nothing keeps the machine alive after it."""
        self.limit_seconds = LIMIT_SECONDS
        """How long after its last build the controller ends this machine in any case."""
        self.said = ""
        """What the last round did, for the log of the controller."""
        self._notes: deque[Note] = deque()
        self._builds = 0
        self._last_end = -START_SECONDS
        self._changed = anyio.Event()
        self._ends = False
        """The machine goes soon: nothing waits, and the results of all builds go before the inputs of any."""
        self._inputs_at_work: anyio.CancelScope | None = None
        self._in_round = 0
        """How many of the notes the round has that runs."""

    def machine_ends(self) -> None:
        self._ends = True
        if self._rounds is not None:
            self._rounds.machine_ends()
        self._results_first()
        self._tell()

    def _results_first(self) -> None:
        """On a machine that ends, results that wait stop an upload of inputs. It starts again after them."""
        if self._ends and self._rounds is not None and len(self._notes) > self._in_round:
            self._rounds.stop()
        if self._ends and self._inputs_at_work is not None and any(not note.outputs_done for note in self._notes):
            self._inputs_at_work.cancel()

    @property
    def state(self) -> HousekeepingState | None:
        """What a sample of this machine's health says; ``None``: the controller does not wait for this machine."""
        if self._notes:
            return HousekeepingState.WORKING
        return HousekeepingState.DONE if self.allowed else None

    @property
    def takes_notes(self) -> bool:
        """Whether a build leaves a note, and does not upload before its answer."""
        return self.allowed or self._rounds is not None

    def build_began(self) -> None:
        self._builds += 1
        if self._rounds is not None and not self._ends:
            self._rounds.stop()
        self._tell()

    def build_ended(self) -> None:
        self._builds -= 1
        self._last_end = anyio.current_time()
        self._tell()

    async def note(
        self, outputs: set[StorePath], inputs: set[StorePath], used: Collection[StorePath] = frozenset()
    ) -> None:
        """Take the paths of a build (:class:`Note`). Call it before the build gives up its own roots. No failure fails the build:
        its outputs are registered already."""
        reason = "it took too long"
        try:
            with anyio.move_on_after(NOTE_SECONDS):
                await self._note(outputs, inputs, set(used) if self._rounds is not None else set())
                return
        except Exception as e:
            reason = str(e) or type(e).__name__
        log.warning("housekeeping_note_failed", paths=sorted(path.name for path in outputs), reason=reason)

    async def _note(self, outputs: set[StorePath], inputs: set[StorePath], used: set[StorePath]) -> None:
        # What was used is known only after a question to the bucket, and that one waits for the answer of the build.
        if not used and not (inputs and self._rounds is not None) and not await self._results.wants(outputs, inputs):
            return
        if len(self._notes) >= MOST_NOTES:
            raise RuntimeError(f"{MOST_NOTES} builds wait for the housekeeping")
        roots = self._temp_roots()
        noted = False
        try:
            # A store that takes no root has no collector of its own either: the upload then fails on a path that went.
            await roots.add_many(outputs | inputs | used)
            if not self._notes:
                self.said = ""
            self._notes.append(Note(outputs, inputs, used, roots))
            noted = True
            self._results_first()
            self._tell()
        finally:
            if not noted:
                await _release(roots)

    async def run(self) -> None:
        """Work off the notes. Those that are left at a stop lose their roots."""
        try:
            while True:
                while not self._notes:
                    await self._changed.wait()
                await self.turn()
                if self._rounds is not None:
                    await self._work_all(self._rounds)
                else:
                    await self._work(self._next())
        finally:
            while self._notes:
                await _release(self._notes.popleft().roots)

    async def _work_all(self, rounds: Rounds) -> None:
        notes = list(self._notes)
        self._in_round = len(notes)
        finished, said = await rounds.work(notes, self._seconds_left())
        self._in_round = 0
        self.said = "; ".join(filter(None, [self.said, *said]))[:SAID_CHARACTERS]
        log.info("housekeeping_round_done", said=said, notes=len(notes), finished=finished)
        if finished:
            for note in notes:
                await _release(note.roots)
                self._notes.remove(note)

    def _seconds_left(self) -> float:
        """What a round has before the controller ends this machine, but never less than a part of the limit: a clock can be wrong."""
        least = min(MARGIN_SECONDS, self.limit_seconds / 4)
        if self._ends:
            return self.limit_seconds
        return max(least, self._last_end + self.limit_seconds - least - anyio.current_time())

    def _next(self) -> Note:
        waiting = (note for note in self._notes if not note.outputs_done)
        return next(waiting, self._notes[0]) if self._ends else self._notes[0]

    async def _work(self, note: Note) -> None:
        """Upload the results that *note* names, or its inputs once those are done."""

        async def say(text: str) -> None:
            note.said.append(text.removeprefix("pynixd: ").strip())

        if not note.outputs_done:
            await self._results.publish(note.outputs, say, self.turn)
            note.outputs_done = True
            if note.inputs:
                return
        else:
            with anyio.CancelScope() as self._inputs_at_work:
                await self._results.publish_inputs(note.inputs, say, self.turn)
            stopped, self._inputs_at_work = self._inputs_at_work.cancelled_caught, None
            if stopped:
                return
        await _release(note.roots)
        self.said = "; ".join(filter(None, [self.said, *note.said]))[:SAID_CHARACTERS]
        self._notes.remove(note)
        log.info("housekeeping_note_done", said=note.said, left=len(self._notes))

    async def turn(self) -> None:
        """Return when this machine has built nothing for :data:`START_SECONDS`, or at once when it goes soon."""
        while not self._ends:
            left = self._last_end + START_SECONDS - anyio.current_time()
            if not self._builds and left <= 0:
                return
            with anyio.move_on_after(None if self._builds else left):
                await self._changed.wait()

    def _tell(self) -> None:
        self._changed.set()
        self._changed = anyio.Event()


async def _release(roots: TempRoots) -> None:
    with anyio.CancelScope(shield=True), anyio.move_on_after(ROOTS_CLOSE_SECONDS):
        try:
            await roots.close()
        except (OSError, RootWriteError):
            # The collector drops the roots of a process that is gone, and this task has the notes of the next builds.
            log.warning("housekeeping_roots_left", exc_info=True)
