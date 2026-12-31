"""Where a request lets its builds run, and what holds when several requests want one build: docs/design/build-routes.md."""

from __future__ import annotations

import enum
from collections.abc import Sequence, Set
from dataclasses import dataclass
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from nix_daemon_protocol.ids import StoreId


class RouteSource(enum.StrEnum):
    """Who named the pool of a build; the ``source`` label of ``pynixd_routes_total``."""

    HOST = "host"
    """A rule in ``rules.files``."""
    CLIENT = "client"
    """The rule of a client."""
    SESSION = "session"
    """The options of a client, for each of its builds."""


@dataclass(frozen=True, slots=True)
class Reach:
    """The stores and pools one request lets a build run on."""

    builders: frozenset[StoreId] | None = None
    """The remote stores that the client's ``builders`` or a rule names, the only ones besides *pools*; ``None`` is
    pynixd's own."""
    pools: tuple[str, ...] = ()
    """The provisioning pools that the client or a rule named, the first choice first."""
    not_here: bool = False
    """Whether the build may never run on the local store."""
    share: bool | None = None
    """For a client's rule: whether the machine takes other builds too (:mod:`~pynixd.sharing`). ``None`` without one."""
    timeout: float | None = None
    """Seconds this request waits for such a machine, all waits for the build together; then the build fails for it."""
    source: RouteSource = RouteSource.SESSION
    rule: str | None = None
    """For a rule: its name, which is the file or the option."""

    @property
    def only_rented(self) -> bool:
        """Whether only a machine that a pool starts may take the build."""
        return self.not_here and bool(self.pools)

    @property
    def only_a_pool(self) -> bool:
        """Whether no store that is up without a pool may take the build: :attr:`only_rented`, and no builder is named."""
        return self.only_rented and not self.builders

    def allows_as(self, other: Reach) -> bool:
        """Whether both let the build run on the same stores."""
        return (self.builders, self.pools, self.not_here) == (other.builders, other.pools, other.not_here)

    def words(self) -> str:
        """The place, for a client."""
        return place_words(self.builders, self.pools, not_here=self.not_here)


ANYWHERE = Reach()


def place_words(builders: Set[StoreId] | None, pools: Sequence[str], *, not_here: bool) -> str:
    pool = ", else ".join(f"pool '{name}'" for name in pools) or None
    if builders is None:
        return "any builder" if pool is None else f"{pool} or any other builder"
    named = [f"builder '{store_id}'" for store_id in sorted(builders)]
    return " or ".join([*filter(None, [pool]), *named, *([] if not_here else ["this host"])])


def agreed(wishes: Sequence[Reach]) -> Reach:
    """The reach of a build that each of *wishes* asks for, the oldest first.

    A build is :attr:`~Reach.not_here` only when every request says so: a client never waits for a machine because
    another client wants one. Otherwise the oldest request decides, among those that let the build run here if any does.
    """
    return next((wish for wish in wishes if not wish.not_here), wishes[0] if wishes else ANYWHERE)
