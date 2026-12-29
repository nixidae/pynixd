"""Nix system features, system platforms, and requiredSystemFeatures.

System features are arbitrary strings used to match derivations to builders.
A derivation declares ``requiredSystemFeatures`` and a builder advertises
``system-features``; a builder is only eligible if its features are a superset.

This module defines constants for the known/standard feature strings and
platform strings. At runtime, features are kept as plain strings so
arbitrary/custom feature strings (not in this module) are fully supported.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Final, Protocol

from nix_daemon_protocol.basic_derivation import BasicDerivation
from nix_daemon_protocol.build_derivation import BuildDerivationRequest
from nix_daemon_protocol.derivation_output import OutputKind
from pynixd_store.builder.settings import UNSANDBOXED_FEATURE

from .daemon_extensions import BuildWithTermsRequest
from .terms import NO_TERMS, Terms, read_terms

if TYPE_CHECKING:
    from collections.abc import Collection, Set as AbstractSet


class SystemFeature:
    """Known Nix system feature string constants.

    Standard features are auto-added by Nix when the corresponding
    condition is true. Custom features can be set in nix.conf.

    Use these constants for comparison and construction, but feature
    sets are ``set[str]`` — any string is valid.
    """

    NIXOS_TEST = "nixos-test"
    BENCHMARK = "benchmark"
    BIG_PARALLEL = "big-parallel"
    UID_RANGE = "uid-range"
    KVM = "kvm"
    APPLE_VIRT = "apple-virt"
    CA_DERIVATIONS = "ca-derivations"
    DYNAMIC_DERIVATIONS = "dynamic-derivations"
    RECURSIVE_NIX = "recursive-nix"
    UNSANDBOXED = UNSANDBOXED_FEATURE
    """What a pool with :attr:`~pynixd.config.ProvisioningPoolSettings.allow_no_chroot` adds, and pynixd's own. Not in
    :data:`KNOWN_FEATURES`: a probe of a daemon for it proves nothing."""


# All known feature strings for validation/display
KNOWN_FEATURES: frozenset[str] = frozenset(
    {
        SystemFeature.NIXOS_TEST,
        SystemFeature.BENCHMARK,
        SystemFeature.BIG_PARALLEL,
        SystemFeature.UID_RANGE,
        SystemFeature.KVM,
        SystemFeature.APPLE_VIRT,
        SystemFeature.CA_DERIVATIONS,
        SystemFeature.DYNAMIC_DERIVATIONS,
        SystemFeature.RECURSIVE_NIX,
    },
)

# Features that pynixd handles before sending builds to backend stores.
# These can be safely stripped from requiredSystemFeatures because pynixd
# resolves the derivation (e.g., CA derivations → InputAddressed) or
# manages the trampoline (for dynamic derivations) before forwarding or
# after receiving results. The backend daemon never needs to see the
# experimental semantics.
#
# recursive-nix is NOT here — the builder truly needs nix available at
# runtime to execute recursive builds.
#
# ca-derivations is NOT here — a backend daemon that cannot parse floating
# CA outputs in BuildDerivation must not receive such a build, so the
# allocator keeps this feature and excludes that backend. Lix was the daemon
# that named the rule, and the rule does not belong to Lix: it holds for every
# backend that answers the same way.
PYNIXD_HANDLED_FEATURES: frozenset[str] = frozenset(
    {
        SystemFeature.DYNAMIC_DERIVATIONS,
    },
)


def vouched_for(required: Collection[str], terms: Terms = NO_TERMS) -> bool:
    """Whether pynixd answers for the outputs of a derivation that requires *required* and is built with *terms*: signs
    them and their realisations, runs its post-build hook on them, and takes what they refer to.

    Not for :attr:`SystemFeature.UNSANDBOXED`: such a build saw its machine. Not with a plugin that the derivation does
    not require, when the terms say :attr:`~pynixd.terms.Terms.unsigned`: it can change the output, and the path does not
    say so. The rule reads the request, not the
    store it ran on, so it holds after a hand-over too, where the build ran on the successor. nixidae/nixidae#2360.
    """
    return SystemFeature.UNSANDBOXED not in required and not (terms.unsigned and set(terms.plugins) - set(required))


def pool_asks(mandatory: AbstractSet[str], *, named: bool) -> AbstractSet[str]:
    """The *mandatory* features of a pool that a build must require. A client that names the pool asks for it, and
    waives them all but :attr:`SystemFeature.UNSANDBOXED`."""
    return mandatory & {SystemFeature.UNSANDBOXED} if named else mandatory


class Derived(Protocol):
    """A request to build one derivation."""

    @property
    def derivation(self) -> BasicDerivation: ...


def terms_of(request: Derived) -> Terms:
    """What *request* asks of its builder beside the derivation. Raises :exc:`~pynixd.terms.TermsError`."""
    return read_terms(request.terms) if isinstance(request, BuildWithTermsRequest) else NO_TERMS


def answers_for(request: Derived) -> bool:
    """:func:`vouched_for` of what *request* builds."""
    return vouched_for(request.derivation.required_system_features, terms_of(request))


def with_terms(request: BuildDerivationRequest, terms: Terms) -> BuildDerivationRequest:
    """*request*, which asks for *terms* too. Without any it stays the operation that each daemon knows."""
    if terms == NO_TERMS:
        return request
    return BuildWithTermsRequest(
        drv_path=request.drv_path, derivation=request.derivation, build_mode=request.build_mode, terms=terms.to_text()
    )


def effective_required_features(request: Derived) -> set[str]:
    """What a store must offer for *request*: the features of its derivation (:func:`derivation_features`), and those of
    its terms (:attr:`Terms.features <pynixd.terms.Terms.features>`)."""
    return derivation_features(request.derivation) | terms_of(request).features


def derivation_features(derivation: BasicDerivation) -> set[str]:
    """What a backend still has to advertise for this derivation.

    **A function of pynixd and not a property of the wire model.** The set it
    subtracts is pynixd's own rule about what pynixd handles before a backend
    sees the build, and :mod:`nix_daemon_protocol` describes the wire rather than
    this daemon's policy.

    It was a :class:`property` written onto :class:`BasicDerivation` at import time by
    ``pynixd/serde/_derivation_compat.py``. No type checker can see an
    attribute attached that way, so every call site read as an error, and the
    module had to stay imported for reasons nothing in it stated.

    An output with no path asks for ``ca-derivations``, named or not.
    ``getRequiredSystemFeatures`` (``derivation-options.cc:348``) adds it when the
    derivation's output paths are unknown: a floating, deferred or impure
    output (``Type::hasKnownOutputPaths``, ``derivations.cc:51``). A store
    advertises it while the feature is on (``store-api.cc:400``), so a store
    that cannot build such an output is not picked. ``advanced-attrs.cc`` of
    Nix's unit tests is the test.
    """
    known_paths = not any(output.kind in UNKNOWN_PATH_KINDS for output in derivation.outputs.values())
    return required_features(derivation.required_system_features, known_paths=known_paths)


def required_features(required: set[str], *, known_paths: bool) -> set[str]:
    """:func:`derivation_features` from the parts a parsed ``.drv`` has too: its features, and whether every
    output's path is known."""
    features = required - PYNIXD_HANDLED_FEATURES
    if not known_paths:
        features.add(SystemFeature.CA_DERIVATIONS)
    return features


UNKNOWN_PATH_KINDS: Final = frozenset({OutputKind.CA_FLOATING, OutputKind.DEFERRED, OutputKind.IMPURE})
"""The outputs whose path ``Type::hasKnownOutputPaths`` (``derivations.cc:51``) does not know."""


BUILTIN_SYSTEM: Final = "builtin"
"""The system of a derivation whose builder is ``builtin:*``, which the daemon runs itself."""

# Platforms to probe when discovering store capabilities.
# Each is a Nix system triple (machine-kernel).
PROBE_SYSTEMS: frozenset[str] = frozenset(
    {
        "x86_64-linux",
        "aarch64-linux",
        "aarch64-darwin",
    },
)
