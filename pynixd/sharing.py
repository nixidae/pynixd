"""Who else may use a machine that a client's rule rented: docs/design/build-routes.md, "Others on the machine".

The answer of a rule has ``pool.share``. With ``true``, the default, the machine takes **guests**: builds that its pool
would refuse for want of a :attr:`mandatory_features`. With ``false`` it takes one build and nothing beside it. Builds
with a rule always go before the others.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from .allocator import steered_features, waived_features
from .serde import BuildMode
from .system_features import effective_required_features

if TYPE_CHECKING:
    from collections.abc import Callable, Collection, Iterable

    from nix_daemon_protocol.ids import StoreId

    from .build_queue import QueuedBuild
    from .placement import PlacedStore

BUSY_ALONE = "a client's rule keeps this machine for one build"
NOT_EMPTY = "the client's rule wants a machine with no other build, and this one has some"
ROUTE_WAITS = "a build that a client's rule sends to this pool waits for the machine"


class Sharing:
    """What the rules say about each machine of a pool. In memory: a restart ends the machines too."""

    def __init__(self) -> None:
        self.takes_guests: Callable[[StoreId], bool] = lambda _store_id: False
        """Whether the machine still may start a guest, by its pool and its idle time. The provisioner's."""
        self._answers: dict[StoreId, bool] = {}
        """``pool.share`` of the last build with a rule that started on each machine."""
        self._waiting: list[QueuedBuild] = []
        """The builds with a rule that this pass left waiting."""

    def begin_pass(self, stores: Collection[StoreId]) -> None:
        self._waiting = []
        self._answers = {store_id: share for store_id, share in self._answers.items() if store_id in stores}

    def answer(self, store_id: StoreId) -> bool | None:
        """Whether guests may use the machine, by the last rule; ``None`` for one that no rule used."""
        return self._answers.get(store_id)

    def waits(self, build: QueuedBuild) -> None:
        if build.share is not None:
            self._waiting.append(build)

    def started(self, build: QueuedBuild, store: PlacedStore) -> None:
        build.placed_share = build.share if store.pool in build.pools else None
        build.guest = store.store_id in build.guest_on
        if build.guest:
            # Outputs that stay on the machine for a later build would keep it after its idle time.
            build.wants_here = True
        if build.placed_share is not None:
            self._answers[store.store_id] = build.placed_share

    def look[S: PlacedStore](
        self,
        build: QueuedBuild,
        stores: Iterable[S],
        building: Iterable[QueuedBuild],
        has_room: Callable[[S], bool],
    ) -> dict[StoreId, str]:
        """The machines that *build* must leave to others now, and why; sets the ones that take it as a guest."""
        build.guest_on = build.no_guest_room_on = frozenset()
        if build.share is None and not self._answers and not self._waiting:
            return {}
        machines = [store for store in stores if store.pool is not None and store.is_healthy and not store.draining]
        there: dict[StoreId, list[QueuedBuild]] = {store.store_id: [] for store in machines}
        for other in building:
            if other is not build and not other.is_done and other.assigned_store_id is not None:
                there.get(other.assigned_store_id, []).append(other)
        barred: dict[StoreId, str] = {}
        welcome: set[StoreId] = set()
        full: set[StoreId] = set()
        for store in machines:
            if (reason := self._bars(build, store, there[store.store_id])) is not None:
                barred[store.store_id] = reason
            elif (
                self._answers.get(store.store_id)
                and _may_be_a_guest(build, store)
                and self.takes_guests(store.store_id)
            ):
                (welcome if has_room(store) else full).add(store.store_id)
        build.guest_on, build.no_guest_room_on = frozenset(welcome), frozenset(full)
        return barred

    def _bars(self, build: QueuedBuild, store: PlacedStore, there: Collection[QueuedBuild]) -> str | None:
        if any(other.placed_share is False for other in there):
            return BUSY_ALONE
        if build.share is False and there:
            return NOT_EMPTY
        # Of two builds with a rule, the later one passes the earlier, unless that one waits for the machine to be empty.
        if any((build.share is None or first.share is False) and _could_use(first, store) for first in self._waiting):
            return ROUTE_WAITS
        return None


def _may_be_a_guest(build: QueuedBuild, store: PlacedStore) -> bool:
    """Not one that requires what the pool requires: that one would rent the machine itself. A build with builders or
    pools of its own stays with them, unless a rule lets it run elsewhere too, and a check runs here."""
    required = effective_required_features(build.request)
    return (
        build.builders is None
        and store.pool not in build.pools
        and build.request.build_mode == BuildMode.NORMAL
        and not store.mandatory_features <= required
        and store.supports_derivation(build.request.derivation.platform, waived_features(store, required))
    )


def _could_use(build: QueuedBuild, store: PlacedStore) -> bool:
    derivation = build.request.derivation
    return (
        store.pool in build.pools
        and not build.is_blacklisted(store.store_id)
        and store.supports_derivation(
            derivation.platform, steered_features(store, build, effective_required_features(build.request))
        )
    )
