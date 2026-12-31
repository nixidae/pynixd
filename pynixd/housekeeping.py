"""What a rented machine does after its builds: today the uploads of :class:`~pynixd.large_results.LargeResults`.

A build leaves a note and answers. The work starts when the machine has built nothing for :data:`START_SECONDS`, goes
aside for a new build, and the controller keeps the machine until a sample of its health says ``done``.
``docs/design/shared-pool-store.md``, "Housekeeping".
"""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Final

import anyio
import structlog

from pynixd_store.temp_roots import ROOTS_CLOSE_SECONDS

from .psi import HousekeepingState

if TYPE_CHECKING:
    from collections.abc import Callable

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


@dataclass(slots=True, eq=False)
class _Note:
    """What one build left."""

    outputs: set[StorePath]
    inputs: set[StorePath]
    roots: TempRoots
    """Holds both until the work is done."""
    outputs_done: bool = False
    said: list[str] = field(default_factory=list)


class Housekeeping:
    """The notes of the builds of this machine, and the one task that works them off."""

    def __init__(self, results: LargeResults, temp_roots: Callable[[], TempRoots]) -> None:
        self._results = results
        self._temp_roots = temp_roots
        self.allowed = False
        """Whether the controller waits for the work (:attr:`~pynixd.provisioning.ticket.Lease.housekeeping_seconds`).
        Without it a build uploads before its answer: nothing keeps the machine alive after it."""
        self.said = ""
        """What the last round did, for the log of the controller."""
        self._notes: deque[_Note] = deque()
        self._builds = 0
        self._last_end = -START_SECONDS
        self._changed = anyio.Event()
        self._ends = False
        """The machine goes soon: nothing waits, and the results of all builds go before the inputs of any."""
        self._inputs_at_work: anyio.CancelScope | None = None

    def machine_ends(self) -> None:
        self._ends = True
        self._results_first()
        self._tell()

    def _results_first(self) -> None:
        """On a machine that ends, results that wait stop an upload of inputs. It starts again after them."""
        if self._ends and self._inputs_at_work is not None and any(not note.outputs_done for note in self._notes):
            self._inputs_at_work.cancel()

    @property
    def state(self) -> HousekeepingState | None:
        """What a sample of this machine's health says; ``None``: the controller does not wait for this machine."""
        if self._notes:
            return HousekeepingState.WORKING
        return HousekeepingState.DONE if self.allowed else None

    def build_began(self) -> None:
        self._builds += 1
        self._tell()

    def build_ended(self) -> None:
        self._builds -= 1
        self._last_end = anyio.current_time()
        self._tell()

    async def note(self, outputs: set[StorePath], inputs: set[StorePath]) -> None:
        """Take the paths of a build that passed. Call it before the build gives up its own roots. No failure fails the build:
        its outputs are registered already."""
        reason = "it took too long"
        try:
            with anyio.move_on_after(NOTE_SECONDS):
                await self._note(outputs, inputs)
                return
        except Exception as e:
            reason = str(e) or type(e).__name__
        log.warning("housekeeping_note_failed", paths=sorted(path.name for path in outputs), reason=reason)

    async def _note(self, outputs: set[StorePath], inputs: set[StorePath]) -> None:
        if not await self._results.wants(outputs, inputs):
            return
        roots = self._temp_roots()
        noted = False
        try:
            # A store that takes no root has no collector of its own either: the upload then fails on a path that went.
            await roots.add_many(outputs | inputs)
            if not self._notes:
                self.said = ""
            self._notes.append(_Note(outputs, inputs, roots))
            noted = True
            self._results_first()
            self._tell()
        finally:
            if not noted:
                await _release(roots)

    async def run(self) -> None:
        """Work off the notes, one at a time. The notes that are left at a stop lose their roots."""
        try:
            while True:
                while not self._notes:
                    await self._changed.wait()
                await self.turn()
                await self._work(self._next())
        finally:
            while self._notes:
                await _release(self._notes.popleft().roots)

    def _next(self) -> _Note:
        waiting = (note for note in self._notes if not note.outputs_done)
        return next(waiting, self._notes[0]) if self._ends else self._notes[0]

    async def _work(self, note: _Note) -> None:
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
        await roots.close()
