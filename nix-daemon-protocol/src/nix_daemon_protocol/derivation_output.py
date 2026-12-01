"""DerivationOutput — wire representation of a single derivation output."""

from __future__ import annotations

from enum import Enum, auto

from .address import fixed_output_address, output_method
from .hash import HASH_SIZES
from .hintfmt import magenta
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


def check_output(drv_name: str | None, output_name: str, path: str, algo_text: str, hash_text: str) -> None:
    """`parseOutput` (`aterm.cc:308`): the combinations of path, method and hash that name an output.

    NIX-DEVIATION (#27): Nix also requires an experimental feature here (`xpSettings.require` at
    `aterm.cc:322`, `:325`, `:361`, and `DrvWithVersion` at `:469`), from the settings of the process that
    parses. pynixd parses files a daemon already admitted, and holds no client's settings at this point, so it
    leaves the feature to the daemon that builds. Reverse it if a derivation that needs a disabled feature
    builds through pynixd and fails through nix-daemon. nixidae/nixidae#416.

    A fixed output's path is compared with its content address only when *drv_name* is known.
    """
    if not algo_text:
        if hash_text:
            raise ValueError("hash specified without hash algorithm")
        if path:
            parse_store_path_canonical(path)
        return
    _, algo = output_method(algo_text)
    if algo not in HASH_SIZES:
        raise ValueError(
            f"unknown hash algorithm '{magenta(algo)}', expect 'blake3', 'md5', 'sha1', 'sha256', or 'sha512'"
        )
    if hash_text == "impure":
        if path:
            raise ValueError("impure derivation output should not specify output path")
        return
    if not hash_text:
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
