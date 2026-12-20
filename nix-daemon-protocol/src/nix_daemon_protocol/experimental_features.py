"""The experimental features of the process, which a parse off the wire reads.

Nix keeps one set for the process, ``experimentalFeatureSettings``, and ``ContentAddress::parse`` and ``parseHashAlgo``
read it while ``Serialise<T>::read`` runs. The daemon ignores a client's ``experimental-features``
(``ClientSettings::apply``, ``daemon.cc:287``), so the set is the daemon's configuration, and no session changes it.

pynixd sets it once, from the daemon's configuration, before it accepts a connection. A :class:`ReadContext` takes a copy
when it is made, so a session reads with the set it began with, as a worker of Nix does.
"""

from __future__ import annotations

import contextlib
from typing import TYPE_CHECKING

from .hintfmt import missing_feature

if TYPE_CHECKING:
    from collections.abc import Iterable, Iterator

CHECKED_AT_READ = frozenset(
    {"blake3-hashes", "ca-derivations", "dynamic-derivations", "git-hashing", "impure-derivations"}
)
"""The features that a parse off the wire requires, each through :func:`require`."""

_features: frozenset[str] = frozenset()


def experimental_features() -> frozenset[str]:
    """The experimental features of the process: Nix's default, none, until the daemon's configuration is read."""
    return _features


def set_experimental_features(names: Iterable[str]) -> None:
    """Give the process the experimental features of the daemon's configuration."""
    global _features
    _features = frozenset(names)


def require(features: frozenset[str] | None, feature: str, reason: str = "") -> None:
    """``ExperimentalFeatureSettings::require``, when the caller knows the daemon's *features*.

    *features* is None for a parse of what a daemon already admitted, such as a ``.drv`` file.
    """
    if feature not in CHECKED_AT_READ:
        # A recording reads with `CHECKED_AT_READ`, so a feature missing from it refuses what its daemon accepted.
        raise RuntimeError(f"experimental feature {feature!r} is required at read but not in CHECKED_AT_READ")
    if features is not None and feature not in features:
        raise ValueError(missing_feature(feature, reason))


@contextlib.contextmanager
def reading_experimental_features(names: Iterable[str]) -> Iterator[None]:
    """Read with *names* for the length of this block: for a reader of what another process wrote, a recording."""
    global _features
    previous = _features
    _features = frozenset(names)
    try:
        yield
    finally:
        _features = previous
