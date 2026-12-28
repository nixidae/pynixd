"""Connections an SSH listener holds before they log in, as OpenSSH's ``MaxStartups`` counts them.

asyncssh accepts every connection and gives it :obj:`login_timeout` to authenticate, so without a
count a peer that opens connections and never authenticates holds that many sockets for as long.

OpenSSH drops new connections at random before its limit, so that one peer cannot keep all others out. Here the peers
share the places: with none free, a peer that holds fewer than another takes one from it. Peers behind one address, such
as those that a load balancer hides, count as one. nixidae/security#98.
"""

from __future__ import annotations

import ipaddress
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Final

if TYPE_CHECKING:
    from collections.abc import Callable

IPV6_NETWORK: Final = 64
"""The prefix that counts as one IPv6 peer: a machine picks any address of its /64."""


def source_of(address: str) -> str:
    """What counts as one peer: an IPv4 address, the /64 of an IPv6 one, or *address* itself when it is neither."""
    try:
        ip = ipaddress.ip_address(address)
    except ValueError:
        return address
    if isinstance(ip, ipaddress.IPv4Address):
        return str(ip)
    if ip.ipv4_mapped is not None:
        return str(ip.ipv4_mapped)
    return str(ipaddress.IPv6Network((int(ip), IPV6_NETWORK), strict=False).network_address)


@dataclass
class Startups:
    """The connections of one listening socket that wait to log in."""

    limit: int
    held: dict[str, list[StartupSlot]] = field(default_factory=dict)
    """The places each source holds, the oldest first."""

    @property
    def waiting(self) -> int:
        return sum(map(len, self.held.values()))


class StartupSlot:
    """One connection's place in a :class:`Startups`, held from :meth:`take` until :meth:`release`."""

    def __init__(self, startups: Startups) -> None:
        self._startups = startups
        self._source: str | None = None
        self._close: Callable[[], object] | None = None

    def take(self, address: str, close: Callable[[], object]) -> bool:
        """Hold a place for the peer at *address*, or answer ``False`` when there is none for it.

        With none free, the source that holds the most loses its oldest place, and *close* of that connection runs. It
        keeps at least as many as the new one's source then has, so two peers never take places from each other in turn.
        """
        held, source = self._startups.held, source_of(address)
        if self._startups.waiting >= self._startups.limit:
            most = max(held.values(), key=len, default=[])
            if len(most) < len(held.get(source, ())) + 2:
                return False
            most[0].evict()
        self._source, self._close = source, close
        held.setdefault(source, []).append(self)
        return True

    def evict(self) -> None:
        """Give the place back and close the connection that held it."""
        close = self._close
        self.release()
        if close is not None:
            close()

    def release(self) -> None:
        """Give the place back. A second call does nothing."""
        source, self._source, self._close = self._source, None, None
        if source is None:
            return
        slots = self._startups.held[source]
        slots.remove(self)
        if not slots:
            del self._startups.held[source]


def peer_address(peername: object) -> str:
    """The address in asyncssh's ``peername``, or an empty string for a socket with none."""
    return str(peername[0]) if isinstance(peername, tuple) and peername else ""
