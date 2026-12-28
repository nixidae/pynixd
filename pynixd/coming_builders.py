"""The platforms that a builder may still register for, and which builders those are: docs/design/builder-platforms.md.

A build that no store here takes waits while a builder that may come supports it. Such a builder is one that the
configuration declares, or a dialling builder that registered before and is not connected now. A connected builder is
not one that may come: placement already weighs it, also while it takes no build. nixidae/nixidae#2343: a build
waited with no end, after the only open builder failed it, for a builder that was there all along.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from .system_features import BUILTIN_SYSTEM

if TYPE_CHECKING:
    from collections.abc import Mapping, Set

    from nix_daemon_protocol.ids import StoreId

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


class ComingBuilders:
    """What the configuration declares, and what each dialling builder registered."""

    def __init__(self) -> None:
        self._declared: Matrix = {}
        """One matrix: the configuration says that builders of these platforms exist, by no name."""
        self._remembered: dict[StoreId, Matrix] = {}
        """Each dialling builder's own matrix: features of two builders never add up to one that has both."""

    def declare(self, matrix: Mapping[str, Set[str]]) -> None:
        for system, features in matrix.items():
            self._declared.setdefault(system, set()).update(features)

    def remember(self, store_id: StoreId, matrix: Mapping[str, Set[str]]) -> None:
        """*store_id* registered *matrix*; a later registration replaces the systems it names."""
        mine = self._remembered.setdefault(store_id, {})
        for system, features in matrix.items():
            mine[system] = set(features)

    def known(self) -> Matrix:
        """Every system and feature that a builder may offer, connected or not."""
        union: Matrix = {system: set(features) for system, features in self._declared.items()}
        for matrix in self._remembered.values():
            for system, features in matrix.items():
                union.setdefault(system, set()).update(features)
        return union

    def coming(self, connected: Set[StoreId]) -> list[Mapping[str, Set[str]]]:
        """The matrices of builders that may still come: the declared one, and each remembered builder not in
        *connected*, each matrix once.

        A dialling builder that names no ``store_id`` registers under a new id in each process, so the remembered ids
        grow with each restart of a pod; the matrices they offer are few, and placement reads this for each build it
        cannot place.
        """
        unique: dict[frozenset[tuple[str, frozenset[str]]], Mapping[str, Set[str]]] = {}
        for store_id, matrix in self._remembered.items():
            if store_id not in connected:
                unique.setdefault(_key(matrix), matrix)
        absent = list(unique.values())
        return [self._declared, *absent] if self._declared else absent
