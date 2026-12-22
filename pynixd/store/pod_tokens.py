"""The join tokens central gives its build pods (pynixd/docs/design/build-pod-isolation.md).

Each token admits one registration at the reverse acceptor, for one attempt of one build: :meth:`BuildPodStore.build`
makes it, waits for the pod's :class:`ReverseStore`, and drops it when the attempt ends. The scheduler never sees the
pod's store: it already placed the build on the :class:`BuildPodStore`.
"""

from __future__ import annotations

import contextlib
import hashlib
import secrets
from dataclasses import dataclass, field
from typing import TYPE_CHECKING

import anyio

from ..reverse_server import Admitted

if TYPE_CHECKING:
    from collections.abc import Iterator

    from nix_daemon_protocol.ids import StoreId

    from ..reverse_server import Joiner
    from .reverse import ReverseStore


def token_sha256(token: str) -> str:
    return hashlib.sha256(token.encode()).hexdigest()


@dataclass(slots=True)
class PodClaim:
    """One attempt's wait for its pod's registration."""

    store_id: StoreId
    """The pod's store id, which central chose: the pod's registration cannot name another."""
    store: ReverseStore | None = None
    arrived: anyio.Event = field(default_factory=anyio.Event)

    def deliver(self, store: ReverseStore) -> None:
        self.store = store
        self.arrived.set()


class PodTokens:
    """The acceptor's :class:`Joiner`: a build pod's token first, then *then*'s (the provisioner's), if any."""

    def __init__(self, then: Joiner | None = None) -> None:
        self.then = then
        self._claims: dict[str, PodClaim] = {}

    @contextlib.contextmanager
    def expect(self, store_id: StoreId) -> Iterator[tuple[str, PodClaim]]:
        """A token for one pod, and the claim its registration fills; the token admits nothing after this."""
        token = secrets.token_urlsafe(32)
        digest = token_sha256(token)
        claim = PodClaim(store_id)
        self._claims[digest] = claim
        try:
            yield token, claim
        finally:
            self._claims.pop(digest, None)

    async def join(self, token: str) -> Admitted | None:
        # Popped: a second registration with the same token is refused.
        claim = self._claims.pop(token_sha256(token), None)
        if claim is not None:
            return Admitted(claim.store_id, claim=claim)
        return None if self.then is None else await self.then.join(token)

    async def left(self, store_id: StoreId) -> None:
        if self.then is not None:
            await self.then.left(store_id)
