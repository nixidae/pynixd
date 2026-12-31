"""The builds goals will run once their inputs exist: the part of the backlog the queue does not hold yet.

A goal that must build its derivation waits for its inputs first, and only
then puts the build on the queue. A large request is mostly such goals, so
the queue alone shows a provisioner a fraction of the work coming. Each
goal holds its build here from that decision until the build reaches the
queue or the goal ends. nixidae/nixidae#1740.
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping

    from nix_daemon_protocol.ids import StoreId

    from .serde import BuildMode


@dataclass(frozen=True, slots=True)
class AheadKind:
    """What a provisioner reads of a build ahead, as :class:`QueuedBuild` holds it once queued."""

    platform: str
    features: frozenset[str]
    build_mode: BuildMode
    build_local: bool
    builders: frozenset[StoreId] | None
    """The stores the client's ``builders`` names, as :meth:`Scheduler.reach` reads them."""
    pools: tuple[str, ...]
    not_here: bool = False


@dataclass(slots=True)
class Tally:
    builds: int = 0
    known_seconds: float = 0.0
    """The expected seconds of the builds with history."""
    unknown: int = 0
    """Builds with no history."""


@dataclass(slots=True, eq=False)
class Early:
    """A build ahead that only a machine of a pool may take: such a pool may start one now (``docs/design/rent-early.md``)."""

    drv_path: str
    platform: str
    features: frozenset[str]
    pools: tuple[str, ...]
    alone: bool
    """It takes a whole machine: its rule says ``share = false``."""
    since: float = field(default_factory=time.monotonic)


class Ahead:
    """Builds ahead of the queue, each counted once however many goals wait for it, summed by kind."""

    def __init__(self) -> None:
        self.enabled = False
        """Set by a provisioner whose pools launch for a backlog; goals hold nothing while it is unset."""
        self._held: dict[str, tuple[AheadKind, float | None, int]] = {}
        self._tallies: dict[AheadKind, Tally] = {}
        self.early_pools: frozenset[str] = frozenset()
        """The pools that start a machine for a build ahead (:attr:`~pynixd.config.ProvisioningPoolSettings.launch_ahead_seconds`)."""
        self.early: list[Early] = []
        """One for each goal, the oldest first."""
        self.on_early: Callable[[], None] = lambda: None

    def hold_early(self, early: Early) -> None:
        self.early.append(early)
        self.on_early()

    def hold(self, drv_path: str, kind: AheadKind, seconds: float | None) -> None:
        held = self._held.get(drv_path)
        if held is not None:
            self._held[drv_path] = (held[0], held[1], held[2] + 1)
            return
        self._held[drv_path] = (kind, seconds, 1)
        self._add(kind, seconds, 1)

    def release(self, drv_path: str) -> None:
        kind, seconds, holders = self._held[drv_path]
        if holders > 1:
            self._held[drv_path] = (kind, seconds, holders - 1)
            return
        del self._held[drv_path]
        self._add(kind, seconds, -1)

    def _add(self, kind: AheadKind, seconds: float | None, sign: int) -> None:
        tally = self._tallies.setdefault(kind, Tally())
        tally.builds += sign
        if seconds is None:
            tally.unknown += sign
        else:
            tally.known_seconds += sign * seconds
        if tally.builds == 0:
            del self._tallies[kind]

    def tallies(self) -> Mapping[AheadKind, Tally]:
        return self._tallies

    def __len__(self) -> int:
        return len(self._held)
