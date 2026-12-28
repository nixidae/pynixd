"""What the machines of a pool proved, against what its settings predict. nixidae/nixidae#2170.

A pool's systems and features are a prediction: each machine proves its own when it joins. One machine speaks for
itself, because a machine on a loaded host can prove nothing while its siblings prove everything. The pool stops
predicting a capability after :data:`MISSES` machines in a row joined without it, while no live machine proves it.

That lasts :data:`NARROWED_SECONDS`. Without an end, no build would launch a machine for the capability, and so no
machine could prove it back. After the end, one more miss is enough.

Pure: the caller hands in the clock.
"""

from __future__ import annotations

import dataclasses
from typing import TYPE_CHECKING, NamedTuple

if TYPE_CHECKING:
    from collections.abc import Mapping, Set

    from nix_daemon_protocol.ids import StoreId

    from .decide import Pool, Want

MISSES = 2
"""Machines in a row that join without a capability before their pool stops predicting it."""
NARROWED_SECONDS = 600.0


class Capabilities(NamedTuple):
    systems: frozenset[str]
    features: frozenset[str]

    def __bool__(self) -> bool:
        return bool(self.systems or self.features)


@dataclasses.dataclass(slots=True)
class _Miss:
    count: int
    at: float
    """When the last machine that counts joined."""
    until: float = 0.0
    """The pool does not predict the capability before this."""


def _less(pool: Pool, lacks: Capabilities) -> Pool:
    return dataclasses.replace(pool, systems=pool.systems - lacks.systems, features=pool.features - lacks.features)


class PoolProof:
    def __init__(self, predicted: Pool) -> None:
        self.predicted = predicted
        self._machines: dict[StoreId, Pool] = {}
        """The pool as each live machine proves it."""
        self._systems: dict[str, _Miss] = {}
        self._features: dict[str, _Miss] = {}

    def joined(self, store_id: StoreId, matrix: Mapping[str, Set[str]], launched_at: float, now: float) -> Capabilities:
        """Record what *store_id* proved, and answer what it lacks of the prediction."""
        predicted = self.predicted
        systems = predicted.systems & matrix.keys()
        features = predicted.features & frozenset().union(*(matrix[system] for system in systems))
        self._machines[store_id] = dataclasses.replace(predicted, systems=systems, features=features)
        lacks = Capabilities(predicted.systems - systems, predicted.features - features)
        machines = self._machines.values()
        for misses, proved, lacked, held in (
            (self._systems, systems, lacks.systems, frozenset().union(*(one.systems for one in machines))),
            (self._features, features, lacks.features, frozenset().union(*(one.features for one in machines))),
        ):
            for name in proved:
                misses.pop(name, None)
            for name in lacked:
                miss = misses.get(name)
                if miss is None:
                    misses[name] = _Miss(1, now)
                    continue
                # Machines launched together share a cause, such as one loaded host: only a later launch counts again.
                if launched_at <= miss.at:
                    continue
                miss.count += 1
                miss.at = now
                if miss.count >= MISSES and name not in held:
                    miss.until = now + NARROWED_SECONDS
        return lacks

    def left(self, store_id: StoreId) -> None:
        self._machines.pop(store_id, None)

    def lacks(self, now: float) -> Capabilities:
        """What the pool does not predict at *now*."""
        return Capabilities(
            frozenset(name for name, miss in self._systems.items() if miss.until > now),
            frozenset(name for name, miss in self._features.items() if miss.until > now),
        )

    def pool(self, now: float) -> Pool:
        return _less(self.predicted, self.lacks(now))

    def next_change(self, now: float) -> float | None:
        """When the pool predicts a capability again, or None when it predicts them all."""
        ends = [miss.until for miss in (*self._systems.values(), *self._features.values()) if miss.until > now]
        return min(ends, default=None)

    def takes(self, store_id: StoreId, want: Want) -> bool:
        """Whether the machine *store_id* can build *want*; one that proved nothing yet is taken at its pool's word."""
        return self._machines.get(store_id, self.predicted).builds(want)

    def refusal(self, want: Want, now: float) -> str | None:
        """Why the pool launches no machine for *want* although its settings say it could, or None."""
        lacks = self.lacks(now)
        if not lacks or not self.predicted.builds(want) or self.pool(now).builds(want):
            return None
        names = sorted(({want.system} & lacks.systems) | (want.features & lacks.features))
        until = max(
            miss.until
            for name in names
            for miss in (self._systems.get(name), self._features.get(name))
            if miss is not None
        )
        return (
            f"Pool '{self.predicted.name}' names {{{', '.join(names)}}}, but the last {MISSES} machines it launched "
            f"did not prove it. It launches one for this again in {max(until - now, 0):.0f} s"
        )
