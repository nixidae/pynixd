"""The paths that clients named, which a collection keeps.

A client that copies or substitutes asks for the info of a path, and reads the path later. It adds no temporary root,
so between the two nothing holds the path. A Nix client on this machine then reads the files itself, and pynixd sees
no more of it than an open session.

Two holds:

- Of a session: every path that any of its requests names, until it ends. ``nix copy`` asks for its whole closure
  first and then copies for as long as it takes: 26 minutes for 293 paths on dynhetz, where a pass deleted the rest
  (nixidae/nixidae#2257). A build hook opens one connection per build, so each holds the inputs and outputs of one.
- Of an answer: :data:`HOLD_SECONDS` from the last one, for a client that asks on one connection and copies on
  another, and for an HTTP client, which has no session. Measured on a CI cache: 91 s from the answer to the refusal
  (nixidae/nixidae#2219).

A hold names one path. The collector keeps what a kept path refers to, so the closure needs no entry.

This process keeps both holds in memory, and its own collections ask there. Any other collector of the store (a
nix-daemon, root's Nix, a second pynixd) reads ``temproots``, so a session's hold is a temporary root too, in a file
that this module alone writes (nixidae/nixidae#2317). It is not the file of the client's own ``AddTempRoot``: the
collections of this process skip these files (:meth:`AskedPaths.files`), so a client can delete what only it asked for.
The hold of an answer has no end that a file can show, and stays in memory.

NIX-DEVIATION (#27): Nix's daemon answers ``QueryPathInfo`` and holds nothing (``daemon.cc:867``), so a
collection can delete the path before the client's ``NarFromPath``. Here pynixd's own passes keep both holds, and
``nix store gc``, ``nix store delete`` and ``min-free`` keep what another session holds, as Nix keeps another client's
temporary root (:class:`Spare <collect.Spare>`). Reverse it if Nix's client asks for temporary roots before it copies.
"""

from __future__ import annotations

import contextlib
import sys
import time
from collections import OrderedDict
from dataclasses import dataclass, field
from itertools import batched
from typing import TYPE_CHECKING, Final

import anyio

if TYPE_CHECKING:
    from collections.abc import Callable, Collection, Hashable, Iterator

    from .temp_roots import TempRoots

HOLD_SECONDS: Final = 900.0
"""How long an answer holds its path when no session does."""

ROOTS_PER_WRITE: Final = 5_000
"""One write of 50,000 paths kept the event loop busy for 46 ms."""


@dataclass(frozen=True, slots=True)
class Noted:
    """One :meth:`AskedPaths.note`: what :meth:`AskedPaths.forget` takes back when the answer names no such path."""

    at: float
    holder: Hashable | None
    new: frozenset[str]
    """The paths *holder* did not hold before."""


@dataclass(slots=True)
class _RootsFile:
    """The temporary roots of one session's holds."""

    roots: TempRoots
    written: set[str] = field(default_factory=set)
    """What the file names. :meth:`AskedPaths.forget` takes nothing out of it: a file only grows."""


@dataclass
class AskedPaths:
    """Which paths clients were told are here.

    The collector and every session run on one event loop, so nothing here takes a lock.
    """

    hold_seconds: float = HOLD_SECONDS
    #: Makes the roots file of one session, or ``None`` for a store that no other process collects.
    new_file: Callable[[], TempRoots | None] | None = None
    #: The last answer of each path, the oldest first: a path asked about again moves to the end. Not a plain dict: to
    #: take 100,000 old paths from the front of one took 2.5 s, as each look for the first one passes all that went.
    _at: OrderedDict[str, float] = field(default_factory=OrderedDict)
    #: What each session holds, and how many sessions hold each path.
    _of: dict[Hashable, set[str]] = field(default_factory=dict)
    _holders: dict[str, int] = field(default_factory=dict)
    _files: dict[Hashable, _RootsFile] = field(default_factory=dict)
    _deleting: tuple[str, anyio.Event] | None = None

    async def note(self, paths: Collection[str], holder: Hashable | None = None) -> Noted:
        """Hold *paths*, for *holder* until its :meth:`release`. Call it before the read that answers.

        A delete of one of them that runs now ends first, so the read never finds a path that is about to go. Another
        process's collection is asked over its socket, and one that has no socket is waited for, with no limit.
        """
        now = time.monotonic()
        for path in paths:
            self._at[path] = now
            self._at.move_to_end(path)
        self._drop_old(now)
        return Noted(now, holder, await self._hold(paths, holder))

    async def hold(self, paths: Collection[str], holder: Hashable) -> None:
        """Hold *paths* for *holder* until its :meth:`release`, and not longer: nobody asked about them."""
        await self._hold(paths, holder)

    async def _hold(self, paths: Collection[str], holder: Hashable | None) -> frozenset[str]:
        """The paths that *holder* did not hold before."""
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
        if holder is not None:
            await self._write(holder, paths)
        return new

    async def _write(self, holder: Hashable, paths: Collection[str]) -> None:
        """Name *paths* in *holder*'s roots file. A state directory that refuses leaves the hold in memory alone."""
        if self.new_file is None or holder not in self._of:
            return
        file = self._files.get(holder)
        if file is None:
            if (roots := self.new_file()) is None:
                return
            file = self._files[holder] = _RootsFile(roots)
        # Against what is written, not what is held: an earlier note of the same path may still wait for its write.
        new = [sys.intern(path) for path in paths if path not in file.written]
        for some in batched(new, ROOTS_PER_WRITE, strict=False):
            if not await file.roots.add_many(some):
                return
            file.written.update(some)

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
        if (file := self._files.pop(holder, None)) is not None:
            file.roots.close_soon()

    def file_of(self, holder: Hashable) -> str | None:
        """The name of *holder*'s file under ``temproots``."""
        file = self._files.get(holder)
        return None if file is None else file.roots.path.name

    def files(self) -> frozenset[str]:
        """The names of the files under ``temproots`` that hold what this object holds. Any thread may call it."""
        # `list` of a dict's values runs no Python code, so the event loop's thread cannot change the dict under it.
        return frozenset(file.roots.path.name for file in list(self._files.values()))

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
            path, at = self._at.popitem(last=False)
            if now - at < self.hold_seconds:
                self._at[path] = at
                self._at.move_to_end(path, last=False)
                return
