"""The paths that clients named, which a collection keeps.

A client that copies or substitutes asks for the info of a path, and reads the path later. It adds no temporary root,
so between the two nothing holds the path. A Nix client on this machine then reads the files itself, and pynixd sees
no more of it than an open session.

Two holds, both in memory:

- Of a session: every path that any of its requests names, until it ends. ``nix copy`` asks for its whole closure
  first and then copies for as long as it takes: 26 minutes for 293 paths on dynhetz, where a pass deleted the rest
  (nixidae/nixidae#2257). A build hook opens one connection per build, so each holds the inputs and outputs of one.
- Of an answer: :data:`HOLD_SECONDS` from the last one, for a client that asks on one connection and copies on
  another, and for an HTTP client, which has no session. Measured on a CI cache: 91 s from the answer to the refusal
  (nixidae/nixidae#2219).

A hold names one path. The collector keeps what a kept path refers to, so the closure needs no entry.

NIX-DEVIATION (#27): Nix's daemon answers ``QueryPathInfo`` and holds nothing (``daemon.cc:867``), so a
collection can delete the path before the client's ``NarFromPath``. Here pynixd's own passes keep both holds, and
``nix store gc``, ``nix store delete`` and ``min-free`` keep what another session holds, as Nix keeps another client's
temporary root (:class:`Spare <collect.Spare>`). Reverse it if Nix's client asks for temporary roots before it copies.
"""

from __future__ import annotations

import contextlib
import sys
import time
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Final

import anyio

if TYPE_CHECKING:
    from collections.abc import Collection, Hashable, Iterator

HOLD_SECONDS: Final = 900.0
"""How long an answer holds its path when no session does."""


@dataclass(frozen=True, slots=True)
class Noted:
    """One :meth:`AskedPaths.note`: what :meth:`AskedPaths.forget` takes back when the answer names no such path."""

    at: float
    holder: Hashable | None
    new: frozenset[str]
    """The paths *holder* did not hold before."""


@dataclass
class AskedPaths:
    """Which paths clients were told are here. In memory: a pynixd that restarts ends its sessions and passes too.

    The collector and every session run on one event loop, so nothing here takes a lock.
    """

    hold_seconds: float = HOLD_SECONDS
    #: The last answer of each path, the oldest first: a path asked about again moves to the end.
    _at: dict[str, float] = field(default_factory=dict)
    #: What each session holds, and how many sessions hold each path.
    _of: dict[Hashable, set[str]] = field(default_factory=dict)
    _holders: dict[str, int] = field(default_factory=dict)
    _deleting: tuple[str, anyio.Event] | None = None

    async def note(self, paths: Collection[str], holder: Hashable | None = None) -> Noted:
        """Hold *paths*, for *holder* until its :meth:`release`. Call it before the read that answers.

        A delete of one of them that runs now ends first, so the read never finds a path that is about to go.
        """
        now = time.monotonic()
        for path in paths:
            self._at.pop(path, None)
            self._at[path] = now
        self._drop_old(now)
        new: frozenset[str] = frozenset()
        if holder is not None and paths:
            held = self._of.setdefault(holder, set())
            # Interned: hundreds of sessions name the same paths.
            new = frozenset(sys.intern(path) for path in paths if path not in held)
            held |= new
            for path in new:
                self._holders[path] = self._holders.get(path, 0) + 1
        while self._deleting is not None and self._deleting[0] in paths:
            await self._deleting[1].wait()
        return Noted(now, holder, new)

    def forget(self, paths: Collection[str], noted: Noted) -> None:
        """The answer of *noted* did not name *paths*: hold them only for a client that asked at another time."""
        for path in paths:
            if self._at.get(path) == noted.at:
                del self._at[path]
        if noted.holder is not None:
            self._let_go(noted.holder, noted.new.intersection(paths))

    def release(self, holder: Hashable) -> None:
        """*holder*'s session ended. Its last answers hold for :attr:`hold_seconds`, as any answer does."""
        self._let_go(holder, frozenset(self._of.get(holder, ())))

    def _let_go(self, holder: Hashable, paths: frozenset[str]) -> None:
        held = self._of.get(holder)
        if held is None:
            return
        for path in paths & held:
            left = self._holders[path] - 1
            if left:
                self._holders[path] = left
            else:
                del self._holders[path]
        held -= paths
        if not held:
            del self._of[holder]

    def held_by(self, holder: Hashable) -> frozenset[str]:
        """What the session *holder* holds."""
        return frozenset(self._of.get(holder, ()))

    def in_session(self, path: str, *, but: Hashable | None = None) -> bool:
        """Whether an open session other than *but* holds *path*."""
        own = but is not None and path in self._of.get(but, ())
        return self._holders.get(path, 0) > own

    def holds(self, path: str) -> bool:
        """Whether an open session holds *path*, or a client was told of it within :attr:`hold_seconds`."""
        if path in self._holders:
            return True
        at = self._at.get(path)
        return at is not None and time.monotonic() - at < self.hold_seconds

    def held(self) -> set[str]:
        """Every path :meth:`holds` answers yes for."""
        self._drop_old(time.monotonic())
        return self._at.keys() | self._holders.keys()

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
