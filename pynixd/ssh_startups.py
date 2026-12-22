"""Connections an SSH listener holds before they log in, as OpenSSH's ``MaxStartups`` counts them.

asyncssh accepts every connection and gives it :obj:`login_timeout` to authenticate, so without a
count a peer that opens connections and never authenticates holds that many sockets for as long.
"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass
class Startups:
    """The connections of one listening socket that wait to log in."""

    limit: int
    waiting: int = 0


class StartupSlot:
    """One connection's place in a :class:`Startups`, held from :meth:`take` until :meth:`release`."""

    def __init__(self, startups: Startups) -> None:
        self._startups = startups
        self._held = False

    def take(self) -> bool:
        """Hold a place, or answer ``False`` when the listener has none free."""
        if self._startups.waiting >= self._startups.limit:
            return False
        self._startups.waiting += 1
        self._held = True
        return True

    def release(self) -> None:
        """Give the place back. A second call does nothing."""
        if self._held:
            self._held = False
            self._startups.waiting -= 1
