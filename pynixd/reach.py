"""Where a request lets its builds run, and what holds when several requests want one build: docs/design/build-routes.md."""

from __future__ import annotations

import enum
from dataclasses import dataclass
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Sequence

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
    """The stores of the client's ``builders``, the only remote ones besides *pools*; ``None`` is pynixd's own."""
    pools: frozenset[str] = frozenset()
    """The provisioning pools that the client named."""
    not_here: bool = False
    """Whether the build may run on a machine of *pools* only, and never on the local store."""
    share: bool | None = None
    """For a client's rule: whether the machine takes other builds too (:mod:`~pynixd.sharing`). ``None`` without one."""
    timeout: float | None = None
    """Seconds this request waits for such a machine, all waits for the build together; then the build fails for it."""
    source: RouteSource = RouteSource.SESSION
    rule: str | None = None
    """For a rule: its name, which is the file or the option."""


ANYWHERE = Reach()


def agreed(wishes: Sequence[Reach]) -> Reach:
    """The reach of a build that each of *wishes* asks for, the oldest first.

    A build is :attr:`~Reach.not_here` only when every request says so: a client never waits for a machine because
    another client wants one. Otherwise the oldest request decides, among those that let the build run here if any does.
    """
    return next((wish for wish in wishes if not wish.not_here), wishes[0] if wishes else ANYWHERE)
