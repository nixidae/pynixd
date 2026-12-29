"""Stable goal identity keys."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

from pynixd_store.signing import key_overrides

from ..terms import NO_TERMS, Terms

if TYPE_CHECKING:
    from pynixd_store.signing import KeyOverrides

    from ..connection import ClientConn
    from ..serde import BuildMode


def keys_for(client: ClientConn | None) -> KeyOverrides:
    """*client*'s overrides of the key settings: the keys its substitutes must meet (``daemon.cc:233``)."""
    if client is None or client.options is None:
        return ()
    return key_overrides(client.options.overrides)


@dataclass(frozen=True)
class EnsureDerivedPathKey:
    """Deduplication key for EnsureDerivedPathGoal instances."""

    derived_path: str
    substituter_fingerprint: str
    build_mode: BuildMode
    """A check of a derivation and the normal build of it as an input are two goals."""
    keys: KeyOverrides = ()
    """The client's key settings: they decide which substitute the goal may take."""
    deferrable: bool = False
    """An input that may stay where a substituter serves it, and a path the local store must hold, are two goals."""


@dataclass(frozen=True)
class BuildDerivationKey:
    """Deduplication key for BuildDerivationGoal instances."""

    drv_path: str
    derivation_fingerprint: str
    build_mode: BuildMode
    terms: Terms = NO_TERMS
    """Two derivations of one request can resolve to one build, and a rule can give each its own terms."""


@dataclass(frozen=True)
class ProbePathKey:
    """Deduplication key for ProbePathGoal instances: the substituters and keys decide the answer, as for a substitute."""

    path: str
    substituter_fingerprint: str
    keys: KeyOverrides = ()


@dataclass(frozen=True)
class SubstitutePathKey:
    """Deduplication key for SubstitutePathGoal instances."""

    path: str
    substituter_fingerprint: str
    repair: bool = False
    keys: KeyOverrides = ()
    """The client's key settings: they decide which substitute the goal may take."""
