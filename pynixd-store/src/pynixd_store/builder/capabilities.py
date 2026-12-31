"""What a sandbox builds: the one answer that both its refusal and its advertisement read (nixidae/nixidae#1726).

A feature has one source, by its kind:

- built: a probe build proves it (``kvm``, ``uid-range``);
- software: a switch in the sandbox's own nix.conf turns it on, and the sandbox's shape must allow it;
- label: nix.conf declares it, and nothing proves it.

:attr:`mandatory_features` is policy, not a capability: it belongs to the store's spec, not to its sandbox.
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from types import MappingProxyType
from typing import TYPE_CHECKING, Final

from ..drv_parser import BUILDER_RPC, REAPI

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping

    from .settings import BuildSettings


class FeatureKind(Enum):
    BUILT = "built"
    SOFTWARE = "software"
    LABEL = "label"


BUILT_FEATURES: Final[frozenset[str]] = frozenset({"kvm", "uid-range"})
"""The features a sandbox must prove with a build: ``kvm`` needs ``/dev/kvm``, ``uid-range`` 65536 ids.

A build for every other feature cost a store with no daemon a median of 21 s at
start: 6 systems by 6 features, 42 builds (nixidae/nixidae#1541).

NIX-DEFECT (#23): ``getDefaultSystemFeatures`` (``globals.cc:225``) advertises ``uid-range`` on every Linux machine,
and nix.conf's ``system-features`` is taken as is. A build user with fewer than 65536 ids then fails the build in
``setupBuildChroot`` (``chroot.cc:52``), after the scheduler chose the machine. pynixd advertises ``uid-range`` only
when the probe built it, so the client reads ``missing system features`` instead. Lillecarl/nix#448.
"""

SWITCHES: Final[Mapping[str, str]] = MappingProxyType(
    {"ca-derivations": "ca-derivations", "recursive-nix": "recursive-nix", BUILDER_RPC: "dynamic-derivations"}
)
"""Each software feature, by the experimental feature that grants it (``getDefaultSystemFeatures``, ``store-api.cc:397``)."""

MEMORY_LIMIT_FEATURE: Final = "pynixd-memory-limit"
"""What a sandbox offers that can hold one build to a number of bytes. pynixd's own name; a rule asks for it, and no derivation."""

RULE_PLUGINS_FEATURE: Final = "pynixd-rule-plugins"
"""What a sandbox offers that gives a build a derivation plugin its derivation does not require. Beside the plugin's own feature:
a derivation can require that one too, so it does not say that the builder reads plugins from a rule."""

TREE_NAMES_FEATURE: Final = "pynixd-tree-names"
"""What a sandbox offers whose ``impure-cache`` keeps its trees in a bucket, so that a rule can name them."""

TERM_FEATURES: Final[frozenset[str]] = frozenset({MEMORY_LIMIT_FEATURE, RULE_PLUGINS_FEATURE, TREE_NAMES_FEATURE})
"""The features that only a term of a build asks for (:mod:`pynixd.terms`). A store offers one only when it says so, and an error
lists one only to who asked for it: in a derivation it means nothing."""

RECURSIVE_FEATURES: Final[frozenset[str]] = frozenset({"recursive-nix", BUILDER_RPC})
"""The features whose builder talks to a store through a socket the sandbox serves."""


def kind_of(feature: str) -> FeatureKind:
    if feature in BUILT_FEATURES:
        return FeatureKind.BUILT
    if feature in SWITCHES:
        return FeatureKind.SOFTWARE
    return FeatureKind.LABEL


def granted(declared: Iterable[str], experimental: Iterable[str]) -> frozenset[str]:
    """What nix.conf grants: its declared features and those its switches turn on.

    Nix also advertises a software feature that is declared while its switch is
    off, and then fails each such build in ``startDaemon``. pynixd does not offer it.
    """
    on = frozenset(experimental)
    switched = {feature for feature, switch in SWITCHES.items() if switch in on}
    kept = {feature for feature in declared if feature not in SWITCHES or SWITCHES[feature] in on}
    return frozenset(kept | switched)


@dataclass(frozen=True, slots=True)
class Sandbox:
    """What a sandbox's shape gives a build beyond its nix.conf."""

    name: str
    builder_server: bool
    """A store serves a ``recursive-nix`` or ``builder-rpc-v0`` builder through a socket."""
    host_sockets: bool = True
    """A build can reach a socket of the machine: the store's own server for a ``reapi`` builder
    (nixidae/nixidae#1599), or one that nix.conf's ``sandbox-paths`` names, as ``nix/buildbarn/module.nix`` does."""
    build_users: bool = True
    """A ``uid-range`` build gets 65536 ids of its own."""


RUNNER: Final = Sandbox("the runner container", builder_server=False, host_sockets=False, build_users=False)
"""A runner pod: the controller runs the builder as its own uid, with no socket for a recursive build."""


def shape_refusal(feature: str, sandbox: Sandbox) -> str | None:
    """Why *sandbox*'s shape refuses a build that needs *feature*, or ``None``."""
    if feature in RECURSIVE_FEATURES and not sandbox.builder_server:
        return f"{sandbox.name} has no socket for a recursive build"
    if feature == REAPI and not sandbox.host_sockets:
        return f"{sandbox.name} has no socket for the Remote Execution API"
    if feature == "uid-range" and not sandbox.build_users:
        return f"{sandbox.name} runs the build as one uid, not as a build user"
    return None


def refusal(feature: str, settings: BuildSettings, sandbox: Sandbox) -> str | None:
    """Why this sandbox refuses a build that needs *feature*, or ``None``. :func:`offered` is what this refuses nothing of."""
    if feature not in settings.system_features:
        return f"nix.conf grants no '{feature}'"
    return shape_refusal(feature, sandbox)


def offered(settings: BuildSettings, sandbox: Sandbox) -> frozenset[str]:
    """The features this sandbox takes a build for. A built feature here is still unproven: the probe proves it."""
    return frozenset(feature for feature in settings.system_features if refusal(feature, settings, sandbox) is None)
