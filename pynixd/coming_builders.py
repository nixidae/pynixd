"""The platforms that a builder may still register for, and which builders those are: docs/design/builder-platforms.md.

A build that no store here takes waits while a builder that may come supports it. Such a builder is one that the
configuration declares, or a dialling builder that registered before and is not connected now. A connected builder is
not one that may come: placement already weighs it, also while it takes no build. nixidae/nixidae#2343: a build
waited with no end, after the only open builder failed it, for a builder that was there all along.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

from .config import BuilderNode
from .system_features import BUILTIN_SYSTEM

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping, Set

    from nix_daemon_protocol.ids import StoreId

COMING_BUILDER_WAITS = 2
"""How many stores fail a build before it waits no more for a builder that has not registered yet. One that refuses
it counts too, after another failed it.

Each nixkube builder pod is a new store, and so is each machine of a pool. Without a bound a build that a
machine fault fails on every machine moves from one to the next forever, and each machine of a pool costs money."""
PROVISIONED_PREFIX = "provisioned-"
"""How the store id of a pool's machine starts."""

Matrix = dict[str, set[str]]
"""Systems, and the features of each."""


def matrix_supports(matrix: Mapping[str, Set[str]], system: str, features: Set[str]) -> bool:
    """Whether one builder's *matrix* has *system* with each of *features*; ``builtin`` runs on any system."""
    if system == BUILTIN_SYSTEM:
        return any(features <= offered for offered in matrix.values())
    offered = matrix.get(system)
    return offered is not None and features <= offered


def _key(matrix: Mapping[str, Set[str]]) -> frozenset[tuple[str, frozenset[str]]]:
    return frozenset((system, frozenset(features)) for system, features in matrix.items())


@dataclass(slots=True)
class _Remembered:
    matrix: Matrix
    node: str | None


class ComingBuilders:
    """What the configuration declares, and what each dialling builder registered."""

    def __init__(self) -> None:
        self._declared: Matrix = {}
        """One matrix: the configuration says that builders of these platforms exist, by no name."""
        self._remembered: dict[StoreId, _Remembered] = {}
        """Each dialling builder's own matrix and node, the one that registered last at the end: features of two
        builders never add up to one that has both."""
        self.reserved: Callable[[str], bool] = lambda _node: False
        """Whether a node is reserved now (:meth:`NodeCache.reserved
        <pynixd.provisioning.kubernetes.NodeCache.reserved>`); the instance sets it."""

    def declare(self, matrix: Mapping[str, Set[str]]) -> None:
        for system, features in matrix.items():
            self._declared.setdefault(system, set()).update(features)

    def remember(self, store_id: StoreId, matrix: Mapping[str, Set[str]], node: str | None = None) -> None:
        """*store_id* registered *matrix* on *node*; a later registration replaces the systems it names, and the node.

        A row that an older pynixd refreshed keeps the node of an earlier registration, also when the builder came back
        from another node. Its builder then counts with the wrong node until it registers here again: a build may fail
        where it would wait. That needs a rollback, and a builder that names its own ``store_id``.
        """
        mine = self._remembered.pop(store_id, None) or _Remembered({}, node)
        for system, features in matrix.items():
            mine.matrix[system] = set(features)
        mine.node = node
        self._remembered[store_id] = mine

    def known(self) -> Matrix:
        """Every system and feature that a builder may offer, connected or not."""
        union: Matrix = {system: set(features) for system, features in self._declared.items()}
        for builder in self._remembered.values():
            for system, features in builder.matrix.items():
                union.setdefault(system, set()).update(features)
        return union

    def coming(
        self, connected: Set[StoreId], failed: Set[StoreId] = frozenset(), required: Set[str] = frozenset()
    ) -> list[Mapping[str, Set[str]]]:
        """The matrices of builders that may still come for a build that requires *required*: the declared one, and
        each remembered builder that is away, each matrix once.

        A builder with a node is one of the builders of that node with the same systems. A pod of a DaemonSet registers
        under a new ``store_id`` in each process, and the new pod runs beside the old one while the old one finishes
        its builds. So such a group may come only while none of its builders is connected, and then as the one that
        registered last. A builder with no node may come while it is not in *connected*.

        *failed* are the builders that answered the build with a fault of their machine. Such a builder that leaves
        may not come back, and the build already failed on it: a stopped unit took its node builder away 70 ms after
        the fault (nixidae/nixidae#2343). A new pod of its node registers under a new id, so it is a builder to try.

        A builder on a reserved node comes only for a build that asks for the node (docs/design/reserved-nodes.md).
        """
        unique: dict[frozenset[tuple[str, frozenset[str]]], Mapping[str, Set[str]]] = {}
        groups: dict[tuple[str, frozenset[str]], list[StoreId]] = {}
        for store_id, builder in self._remembered.items():
            if builder.node is None:
                if store_id not in connected and store_id not in failed:
                    unique.setdefault(_key(builder.matrix), builder.matrix)
            else:
                groups.setdefault((builder.node, frozenset(builder.matrix)), []).append(store_id)
        for (node, _), members in groups.items():
            if self.reserved(node) and BuilderNode(name=node).feature not in required:
                continue
            if connected.isdisjoint(members) and members[-1] not in failed:
                matrix = self._remembered[members[-1]].matrix
                unique.setdefault(_key(matrix), matrix)
        absent = list(unique.values())
        return [self._declared, *absent] if self._declared else absent
