"""The experimental features of the process, which a parse off the wire reads.

Nix keeps one set for the process, `experimentalFeatureSettings`, and `ContentAddress::parse` and `parseHashAlgo`
read it while `Serialise<T>::read` runs. The daemon ignores a client's `experimental-features`
(`ClientSettings::apply`, `daemon.cc:287`), so the set is the daemon's configuration, and no session changes it.

pynixd sets it once, from the daemon's configuration, before it accepts a connection. A `ReadContext` takes a copy
when it is made, so a session reads with the set it began with, as a worker of Nix does.
"""

from __future__ import annotations

import contextlib
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Iterable, Iterator

CHECKED_AT_READ = frozenset({"blake3-hashes", "git-hashing"})
"""The features that a parse off the wire requires: the method `git:` and the algorithm `blake3`."""

_features: frozenset[str] = frozenset()


def experimental_features() -> frozenset[str]:
    """The experimental features of the process: Nix's default, none, until the daemon's configuration is read."""
    return _features


def set_experimental_features(names: Iterable[str]) -> None:
    """Give the process the experimental features of the daemon's configuration."""
    global _features
    _features = frozenset(names)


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
