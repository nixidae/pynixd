"""The paths that clients were told of a short time ago, which a policy pass keeps.

A client that substitutes asks for the info of a path, and copies the path later. It adds no temporary root, so
between the two nothing holds the path. A policy pass plans once and then deletes for minutes: the paths that
clients ask about after the plan are in it.

NIX-DEVIATION (#27): Nix's daemon answers ``QueryPathInfo`` and holds nothing (``daemon.cc:867``), so a
collection can delete the path before the client's ``NarFromPath``, and the client's build fails. Measured on a CI
cache: 91 s from the answer to the refusal, in passes of 3 to 5 minutes (nixidae/nixidae#2219). Only pynixd's own
passes keep these paths. ``nix store gc``, ``nix store delete`` and ``min-free`` delete what Nix deletes. Reverse it
if Nix's client asks for temporary roots before it substitutes.
"""

from __future__ import annotations

import contextlib
import time
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Final

import anyio

if TYPE_CHECKING:
    from collections.abc import Collection, Iterator

HOLD_SECONDS: Final = 900.0
"""How long an answer holds its path.

Bounded, and not a root of the session: a node keeps its session open for days and asks about most of a store, and a
full disk must still get space back."""


@dataclass
class AskedPaths:
    """When a client was last told that each path is here. In memory: a pynixd that restarts ends its passes too.

    The collector and every session run on one event loop, so nothing here takes a lock.
    """

    hold_seconds: float = HOLD_SECONDS
    #: The oldest first: a path asked about again moves to the end.
    _at: dict[str, float] = field(default_factory=dict)
    _deleting: tuple[str, anyio.Event] | None = None

    async def note(self, paths: Collection[str]) -> float:
        """Hold *paths*, and give the time for :meth:`forget`. Call it before the read that answers.

        A delete of one of them that runs now ends first, so the read never finds a path that is about to go.
        """
        now = time.monotonic()
        for path in paths:
            self._at.pop(path, None)
            self._at[path] = now
        self._drop_old(now)
        while self._deleting is not None and self._deleting[0] in paths:
            await self._deleting[1].wait()
        return now

    def forget(self, paths: Collection[str], noted: float) -> None:
        """The answer of the :meth:`note` at *noted* did not name *paths*: hold them only for a client that asked since."""
        for path in paths:
            if self._at.get(path) == noted:
                del self._at[path]

    def holds(self, path: str) -> bool:
        """Whether a client was told of *path* within :attr:`hold_seconds`."""
        at = self._at.get(path)
        return at is not None and time.monotonic() - at < self.hold_seconds

    def held(self) -> set[str]:
        """Every path :meth:`holds` answers yes for."""
        self._drop_old(time.monotonic())
        return set(self._at)

    @contextlib.contextmanager
    def deleting(self, path: str) -> Iterator[None]:
        """*path* goes in this block. The caller asked :meth:`holds` with no await in between."""
        ended = anyio.Event()
        self._deleting = (path, ended)
        try:
            yield
        finally:
            self._deleting = None
            ended.set()

    def _drop_old(self, now: float) -> None:
        while self._at:
            path = next(iter(self._at))
            if now - self._at[path] < self.hold_seconds:
                return
            del self._at[path]
