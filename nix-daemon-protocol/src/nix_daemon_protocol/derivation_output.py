"""DerivationOutput — wire representation of a single derivation output."""

from __future__ import annotations

from enum import Enum, auto

from .address import fixed_output_address, output_method
from .content_address import Method
from .hash import parse_hash_algo
from .hintfmt import magenta, missing_feature
from .store_dir import store_dir
from .store_dir_config import content_addressed_path, parse_store_path_canonical
from .wire_message import WireModel


class OutputKind(Enum):
    """Classification of a single derivation output."""

    INPUT_ADDRESSED = auto()
    CA_FIXED = auto()
    CA_FLOATING = auto()
    DEFERRED = auto()
    IMPURE = auto()


class DerivationOutput(WireModel):
    """Wire mirror of DerivationOutput. Three string fields on the wire."""

    path: str
    method: str = ""
    hash_digest: str = ""

    @property
    def kind(self) -> OutputKind:
        """Classify this output based on wire protocol fields."""
        if self.method == "":
            if self.path == "":
                return OutputKind.DEFERRED
            return OutputKind.INPUT_ADDRESSED
        if self.hash_digest == "impure":
            return OutputKind.IMPURE
        if self.hash_digest != "":
            return OutputKind.CA_FIXED
        return OutputKind.CA_FLOATING

    @property
    def is_ca(self) -> bool:
        return self.kind in (
            OutputKind.CA_FIXED,
            OutputKind.CA_FLOATING,
            OutputKind.IMPURE,
        )

    @property
    def is_text_hashed(self) -> bool:
        return self.method.startswith("text:")

    @property
    def is_fixed_ca(self) -> bool:
        return self.kind == OutputKind.CA_FIXED

    @property
    def is_floating_ca(self) -> bool:
        return self.kind == OutputKind.CA_FLOATING

    @property
    def is_deferred(self) -> bool:
        return self.kind == OutputKind.DEFERRED

    @property
    def is_impure(self) -> bool:
        return self.kind == OutputKind.IMPURE

    @property
    def is_dynamic_output(self) -> bool:
        return self.is_text_hashed and self.hash_digest == ""


def _require(features: frozenset[str] | None, feature: str, reason: str = "") -> None:
    """`ExperimentalFeatureSettings::require`, when the caller knows the daemon's *features*."""
    if features is not None and feature not in features:
        raise ValueError(missing_feature(feature, reason))


def check_output(
    drv_name: str | None,
    output_name: str,
    path: str,
    algo_text: str,
    hash_text: str,
    features: frozenset[str] | None = None,
) -> None:
    """`parseOutput` (`aterm.cc:308`): the combinations of path, method and hash that name an output.

    A daemon reading a `BuildDerivation` request passes its *features*, and an output needs each feature where Nix
    requires it: `git:` in `parsePrefix` (`content-address.cc:88`), then `aterm.cc:322`, `:325` and `:361`.

    NIX-DEVIATION (#27): Nix requires them of a file too (and `DrvWithVersion` at `:469`), from the settings of the
    process that parses. pynixd parses files a daemon already admitted, and holds no client's settings at this
    point, so *features* is None there and the daemon that builds checks. Reverse it if a derivation that needs a
    disabled feature builds through pynixd and fails through nix-daemon. nixidae/nixidae#416.

    NIX-DEFECT (#23): `parseDerivationOutput` of 2.34, 2.35 and Determinate (`derivations.cc:312`) checks a path
    for its leading `/` alone (`validatePath`, `derivations.cc:277`), never compares a fixed output's path with its
    address, and reads a hash with no algorithm as an output with none. So one output has several encodings, and a
    client can name a fixed output's path freely. pynixd checks as Nix master does on every version.
    nixidae/nixidae#412.

    A fixed output's path is compared with its content address only when *drv_name* is known.
    """
    if not algo_text:
        if hash_text:
            raise ValueError("hash specified without hash algorithm")
        if path:
            parse_store_path_canonical(path)
        return
    method, algo = output_method(algo_text)
    if method is Method.GIT:
        _require(features, "git-hashing")
    elif method is Method.TEXT:
        _require(features, "dynamic-derivations", "text-hashed derivation output")
    parse_hash_algo(algo, features)
    if hash_text == "impure":
        _require(features, "impure-derivations")
        if path:
            raise ValueError("impure derivation output should not specify output path")
        return
    if not hash_text:
        _require(features, "ca-derivations")
        if path:
            raise ValueError("content-addressing derivation output should not specify output path")
        return
    parse_store_path_canonical(path)
    address = fixed_output_address(algo_text, hash_text)
    if drv_name is None:
        return
    name = drv_name if output_name == "out" else f"{drv_name}-{output_name}"
    if content_addressed_path(address, name, [], store_dir()) != path:
        raise ValueError(
            f"derivation output '{magenta(output_name)}' has path '{magenta(path)}', "
            "which does not match its content address"
        )
