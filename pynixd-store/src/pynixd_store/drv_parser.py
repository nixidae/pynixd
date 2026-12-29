"""
Parser for Nix .drv files (ATerm format).

Parses the ATerm representation into a structured Derivation.
Handles Derive(...) and DrvWithVersion("xp-dyn-drv",...) formats.

ATerm .drv format (Traditional Derive)::

    Derive(
        [("out","/nix/store/...","",""),...],       -- outputs
        [("/nix/store/...drv",["out"]),...],        -- inputDrvs (simple)
        ["/nix/store/..."],                          -- inputSrcs
        "x86_64-linux",                              -- platform
        "/nix/store/.../bin/bash",                   -- builder
        ["-e","/nix/store/.../builder.sh"],          -- args
        [("key","value"),...]                        -- env
    )

ATerm .drv format (Dynamic DrvWithVersion)::

    DrvWithVersion("xp-dyn-drv",
        [("out","/nix/store/...","",""),...],       -- outputs (same as above)
        [("/nix/store/...drv",(["out"],[...nested...])),...], -- inputDrvs (dynamic)
        ...
    )

Output fields: (name, path, hash_algo, hash_value)

Compatibility with serde DerivationOutput::

  DrvOutput: hash_algo, hash_value, output_name, path  (parser - raw ATerm fields)
  DerivationOutput: name, path, method, hash_digest  (wire protocol)
  Mapping: name->name, path->path, hash_algo->method, hash_value->hash_digest
"""

from __future__ import annotations

import functools
import hashlib
import re
import sys
import time
from dataclasses import dataclass, field, replace
from typing import TYPE_CHECKING, Any, Final, TypedDict

import anyio
import structlog

from nix_daemon_protocol.basic_derivation import BasicDerivation, bool_attr, required_features_of
from nix_daemon_protocol.derivation_env import (
    INLINE_CHARS,
    PIECE,
    DerivationEnv,
    Turns,
    check_structured_attrs,
    whole_characters,
)
from nix_daemon_protocol.derivation_output import DerivationOutput, OutputKind, check_output
from nix_daemon_protocol.store_dir import store_dir
from nix_daemon_protocol.store_dir_config import parse_store_path_canonical as parse_store_path_canonical
from nix_daemon_protocol.store_path import HASH_LEN

from .content_address import (
    ContentAddress,
    Method,
    content_addressed_path,
    fixed_output_address,
)
from .errors import NotARegularFile, PynixdError
from .hintfmt import magenta
from .memo import Memo
from .store_path import DrvOutput, StorePath

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Collection, Iterator
    from pathlib import Path

    from nix_daemon_protocol.aliases import OutputMap, StorePathSet

    from .store_layout import StoreLayout

log = structlog.get_logger(__name__)

BUILDER_RPC = "builder-rpc-v0"
"""``drvFeatureBuilderRpcV0``: the builder submits its outputs over its daemon (``derivations.hh:24``)."""

REAPI = "reapi"
"""The builder gets a Remote Execution API server on a socket in its build directory (nixidae/nixidae#1599)."""

DRV_TEXT_ERRORS = "surrogateescape"
"""A derivation is bytes to Nix (``derivations.cc:224-275``, ``:533-561``).

An env value with byte 0xff builds under nix-daemon; a strict decode
failed it in pynixd. Each byte round-trips through :class:`str`. nixidae/nixidae#1010."""


MAX_NESTED_INPUTS: Final = 256
"""``maxDerivedPathMapDepth`` of Nix master (``derivation/aterm.cc:684``).

NIX-DEFECT (#23): Nix up to 2.36 has no limit, so a derivation of 100,000 levels overflows the daemon's stack. pynixd
refuses it as master does.
"""


def drv_text(raw: bytes) -> str:
    """Derivation bytes as text, losslessly."""
    return raw.decode("utf-8", DRV_TEXT_ERRORS)


def drv_bytes(text: str) -> bytes:
    """Derivation text back to the bytes it came from."""
    return text.encode("utf-8", DRV_TEXT_ERRORS)


# An input drv node for unparse: (output_names, {output_name: child node}).
type _DrvInputNode = tuple[list[str], dict[str, "_DrvInputNode"]]


def _child_map_to_drv_node(node: ChildMapNode, prefix_outputs: list[str] | None = None) -> _DrvInputNode:
    """Convert a ChildMapNode to _DrvInputNode for serialization.

    Combines ``prefix_outputs`` (flat outputs from ``input_drvs``) with
    the node's own outputs and recursively converts children.
    """
    # `DerivedPathMap<StringSet>` holds a set: sorted, each name once.
    all_outputs = sorted({*(prefix_outputs or []), *node.outputs})
    children = {name: _child_map_to_drv_node(child) for name, child in node.children.items()}
    return (all_outputs, children)


@dataclass
class ChildMapNode:
    """A node in the recursive DerivedPathMapNode tree.

    Maps to the ATerm format: ``([flat_outs],[(output_name, child_node), ...])``

    Each node has:

    - outputs: flat output names at this level (leaf outputs).
    - children: nested ``{output_name: ChildMapNode}`` map for deeper levels.
    """

    outputs: list[str] = field(default_factory=list)
    children: dict[str, ChildMapNode] = field(default_factory=dict)

    def is_leaf(self) -> bool:
        """True if this node has no further nesting."""
        return not self.children

    def direct_outputs(self) -> list[str]:
        """Return the output names referenced at this level.

        This includes both flat outputs and child keys, since both
        represent output references at this level of nesting.
        """
        result: list[str] = list(self.outputs)
        result.extend(self.children)
        return result

    def to_dict(self) -> dict[str, Any]:
        """Serialize to JSON-compatible dict."""
        result: dict[str, Any] = {"outputs": self.outputs}
        if self.children:
            result["dynamicOutputs"] = {name: child.to_dict() for name, child in self.children.items()}
        return result


class NixDerivationOutputShow(TypedDict, total=False):
    """Output entry in ``nix derivation show`` JSON."""

    path: str
    hashAlgo: str
    hash: str


class NixInputDrvShow(TypedDict):
    """Input derivation entry in ``nix derivation show`` JSON."""

    dynamicOutputs: dict[str, NixInputDrvShow]
    outputs: list[str]


class NixDerivationShow(TypedDict):
    """Complete derivation object in ``nix derivation show`` JSON."""

    args: list[str]
    builder: str
    env: dict[str, str]
    inputDrvs: dict[str, NixInputDrvShow]
    inputSrcs: list[str]
    name: str
    outputs: dict[str, NixDerivationOutputShow]
    system: str


def _aterm_escape(s: str) -> str:
    s = s.replace("\\", "\\\\")
    s = s.replace('"', '\\"')
    s = s.replace("\n", "\\n")
    s = s.replace("\r", "\\r")
    return s.replace("\t", "\\t")


def _escaped(s: str) -> list[str]:
    """:func:`_aterm_escape` of *s*, one :data:`_PIECE` at a time. ATerm escapes each character alone."""
    if len(s) <= _PIECE:
        return [_aterm_escape(s)]
    parts: list[str] = []
    turns = Turns()
    for start in range(0, len(s), _PIECE):
        parts.append(_aterm_escape(s[start : start + _PIECE]))
        turns.pause()
    return parts


@dataclass
class Derivation:
    """A parsed .drv file."""

    outputs: list[DrvOutput] = field(default_factory=list)

    input_drvs: dict[StorePath, list[str]] = field(default_factory=dict)

    input_srcs: StorePathSet = field(default_factory=set)

    platform: str = ""
    builder: str = ""
    args: list[str] = field(default_factory=list)
    env: dict[str, str] = field(default_factory=dict)

    is_dynamic: bool = False
    """True if DrvWithVersion("xp-dyn-drv",...) format (dynamic derivations)."""

    dynamic_input_drvs: dict[StorePath, ChildMapNode] = field(
        default_factory=dict,
    )
    """{drv_path: ChildMapNode} for DrvWithVersion dynamic inputs."""

    proved: bool = field(default=False, init=False, compare=False, repr=False)
    """The store path it was read from is the one that its text gives, so that path never stands for another text.

    Of one read, and so no argument: :func:`dataclasses.replace` drops it."""

    def __post_init__(self) -> None:
        if not isinstance(self.env, DerivationEnv):
            self.env = DerivationEnv(self.env)

    @property
    def required_system_features(self) -> set[str]:
        return required_features_of(self.env)

    @property
    def allow_substitutes(self) -> bool:
        """``allowSubstitutes``, true unless the derivation says otherwise."""
        return bool_attr(self.env, "allowSubstitutes", default=True)

    def output_paths(self) -> dict[str, StorePath]:
        """Return {output_name: output_path} for all outputs."""
        return {o.name: StorePath(o.path) for o in self.outputs}

    def selected_output_paths(self, wanted: Collection[str]) -> dict[str, StorePath]:
        """The path of each output that *wanted* names, by name.

        ``{"*"}`` means every output, which is what a derived path with no
        output list means. An output with no path is in the answer, with an
        empty path: the name is what asks the store for a realisation.
        """
        paths = self.output_paths()
        if wanted == {"*"}:
            return paths
        return {name: path for name, path in paths.items() if name in wanted}

    def output_kinds(self) -> list[OutputKind]:
        """Return the OutputKind for each output.

        Avoids callers needing to construct DerivationOutput objects.
        """
        result: list[OutputKind] = []
        for o in self.outputs:
            dop = DerivationOutput(
                path=o.path,
                method=o.hash_algo,
                hash_digest=o.hash_value,
            )
            result.append(dop.kind)
        return result

    def fixed_out_address(self) -> ContentAddress | None:
        """``getDerivationCA`` (``misc.cc:91``): the address of the output ``out``, when it is fixed."""
        for o in self.outputs:
            output = DerivationOutput(path=o.path, method=o.hash_algo, hash_digest=o.hash_value)
            if o.output_name == "out" and output.kind is OutputKind.CA_FIXED:
                return fixed_output_address(o.hash_algo, o.hash_value)
        return None

    @property
    def is_fixed_output(self) -> bool:
        """True when every output takes its path from a hash the derivation names.

        ``DerivationType::isFixed`` at ``derivation-options.hh``. Such a
        derivation has one hash for each output, and that hash does not
        depend on the derivation at all. ``hashDerivationModulo`` at
        ``derivations.cc:902`` branches on this.
        """
        return all(kind is OutputKind.CA_FIXED for kind in self.output_kinds())

    @property
    def is_impure(self) -> bool:
        """True when no existing output of this derivation counts as built.

        ``DerivationGoal`` at ``derivation-goal.cc:87`` skips ``checkPathValidity``
        for an impure derivation, and the comment there gives the reason: "We
        don't yet have any safe way to cache an impure derivation at this
        step." So Nix builds it every time, and the output of the last build
        is not an answer.

        pynixd read the realisation of the last build and answered with it, so
        a second ``nix build`` of an impure derivation gave the first output.
        ``impure-derivations.sh:36`` of the functional suite states the rule: the
        builder writes a counter, and the second build must write ``1``.
        """
        return OutputKind.IMPURE in self.output_kinds()

    @property
    def needs_realisations(self) -> bool:
        """True when the store holds a realisation for each output of this.

        Nix registers a realisation for every output of every derivation while
        ``ca-derivations`` is on, at ``derivation-builder.cc:1994`` and again at
        ``derivation-goal.cc:236``. It asks the setting, and pynixd cannot: a
        daemon with the feature off answers "experimental Nix feature
        'ca-derivations' is disabled" to ``RegisterDrvOutput``, and pynixd then
        discards a good connection as dirty.

        So this asks the derivation instead. An output with no path is the one
        case that needs the feature, and no such derivation exists while the
        feature is off. A floating content-addressed output names no path, and
        a deferred output names none either. An input-addressed output and a
        fixed-output one both name theirs.

        **An impure derivation is the exception, and it names no path.** Nix
        guards the registration with ``if (!drv->type().isImpure())`` at
        ``derivation-goal.cc:226``, because every build of an impure derivation
        makes a new output and one id cannot hold two. pynixd registered one
        anyway, and the daemon answered "Trying to register a realisation of
        '...', but we already have another one locally". The refusal made the
        connection dirty, so the pool discarded it and the temporary roots it
        held stayed in the file. ``main:impure-derivations`` reaches line 50 of
        its script with this corrected, and it stopped at line 36 before.

        **The question is about the original derivation, and not the resolved
        one.** pynixd fills in a deferred output before it sends the
        derivation, so the resolved one names every path and answers False.
        The client holds the original, and ``queryPartialDerivationOutputMap``
        at ``store-api.cc:406`` reads a realisation for each output that the
        original leaves open. ``ca:build`` builds ``dependentNonCA``, which is
        that derivation.
        """
        if self.is_impure:
            return False
        return any(not output.path for output in self.outputs)

    def should_resolve(self, *, ca_derivations: bool) -> bool:
        """True when Nix writes a resolved derivation for this one, and builds that.

        ``Derivation::shouldResolve`` at ``derivations.cc:1129``. A derivation with
        no input derivation has nothing to resolve. After that the type of the
        derivation decides: an input-addressed one resolves only when its
        output is deferred, a floating content-addressed one and an impure one
        always resolve, and a fixed-output one resolves only while the daemon
        has ``ca-derivations`` on (``derivations.cc:1134``). An input that is the
        output of a dynamic derivation also makes it resolve.

        **An input-addressed output belongs to the hash of the derivation that
        names it.** The resolved derivation is a different derivation, so the
        right path for that output is a different path, and the daemon says so
        at ``derivations.cc:1324``: "derivation has incorrect output ..., should
        be ...". pynixd stored the resolved form of every derivation that had
        an input, and the daemon refused each input-addressed one. ``main:gc`` of
        the functional suite is where that showed: the refused connection went
        out of the pool as dirty, and the temporary root that it held stayed in
        the file.

        pynixd still resolves every derivation for the wire, because
        ``BuildDerivation`` carries a :class:`BasicDerivation` and that model holds no
        input derivation. This decides one thing only: whether the request
        names the path of the resolved derivation or the path of the original
        one.
        """
        if not self.input_drvs and not self.dynamic_input_drvs:
            return False
        if self.dynamic_input_drvs:
            return True
        if all(kind is OutputKind.INPUT_ADDRESSED for kind in self.output_kinds()):
            return False
        if self.is_fixed_output:
            return ca_derivations
        return True

    def to_json(self, drv_path: StorePath | str) -> dict[str, NixDerivationShow]:
        """Serialize to the same JSON format as ``nix derivation show``.

        Args:
            drv_path: The store path of this .drv file (used as top-level key).
        """
        drv_path_str = str(drv_path)
        # Outputs: {name: {path, hash?, hashAlgo?}}
        outputs: dict[str, NixDerivationOutputShow] = {}
        for o in self.outputs:
            entry: NixDerivationOutputShow = {}
            if o.path:
                entry["path"] = o.path
            if o.hash_algo:
                entry["hashAlgo"] = o.hash_algo
            if o.hash_value:
                entry["hash"] = o.hash_value
            outputs[o.name] = entry

        input_drvs: dict[str, NixInputDrvShow] = {}
        # Merge simple and dynamic entries
        all_drv_paths = set(self.input_drvs) | set(self.dynamic_input_drvs)
        for dp in sorted(all_drv_paths):
            entry_outputs = self.input_drvs.get(dp, [])
            dynamic_out = self.dynamic_input_drvs[dp].to_dict() if dp in self.dynamic_input_drvs else {}
            input_drvs[str(dp)] = {
                "dynamicOutputs": dynamic_out,
                "outputs": entry_outputs,
            }

        # name is derived from the store path: /nix/store/<hash>-<name>.drv
        basename = drv_path_str.rsplit("/", 1)[-1]  # <hash>-<name>.drv
        name = basename.split("-", 1)[1] if "-" in basename else basename
        name = name.removesuffix(".drv")

        inner: NixDerivationShow = {
            "args": self.args,
            "builder": self.builder,
            "env": self.env,
            "inputDrvs": input_drvs,
            "inputSrcs": sorted(str(p) for p in self.input_srcs),
            "name": name,
            "outputs": outputs,
            "system": self.platform,
        }
        return {drv_path_str: inner}

    def serialize(self) -> str:
        """Serialize to ATerm format (delegates to :meth:`unparse`).

        Returns a string in either ``Derive(...)`` or
        ``DrvWithVersion("xp-dyn-drv", ...)`` format.
        """
        return self.unparse(maskOutputs=False, actualInputs=None)

    def compute_store_path(self, name: str) -> StorePath:
        """``computeStorePath`` (``derivations.cc:112``): the path of this derivation's ``.drv`` as *name*.

        The references are the base path of every input (``infoForDerivation``, ``derivations.cc:92``), sources and
        derivations, dynamic ones included, in one sorted set. The name is the derivation's own, not an
        environment variable: a derivation needs none called ``name``.
        """
        return StorePath(self.path_of_text(hashlib.sha256(self.unparse_bytes()).digest(), f"{name}.drv", store_dir()))

    def path_of_text(self, digest: bytes, file_name: str, store_dir: str) -> str:
        """The store path of a text with the SHA-256 *digest* that parses to this derivation."""
        references = {str(p) for p in (*self.input_srcs, *self.input_drvs, *self.dynamic_input_drvs)}
        return content_addressed_path(ContentAddress(Method.TEXT, "sha256", digest), file_name, references, store_dir)

    @staticmethod
    def _print_unquoted_string(s: str) -> str:
        """Wrap in quotes without escaping (like C++ printUnquotedString)."""
        return f'"{s}"'

    @staticmethod
    def _print_unquoted_strings(items: list[str]) -> str:
        """ATerm list of unquoted strings (like C++ printUnquotedStrings)."""
        return "[" + ",".join(f'"{item}"' for item in items) + "]"

    def _has_dynamic_drv_dep(self) -> bool:
        """Check if this derivation depends on outputs of dynamic derivations.

        ``hasDynamicDrvDep`` (``derivations.cc:632``) asks for a node with
        children: an input written ``([],[])`` holds none. nixidae/nixidae#1141.
        """
        return any(node.children for node in self.dynamic_input_drvs.values())

    @staticmethod
    def _format_output_hash_algo(o: DrvOutput) -> str:
        """Return the ATerm hash_algo string for a DrvOutput.

        ``DrvOutput.hash_algo`` preserves the method prefix (e.g.
        ``"r:sha256"``) so we pass it through as-is.

        Returns the ATerm field value (e.g. ``"r:sha256"``, ``"sha256"``,
        or ``""``).
        """
        return o.hash_algo

    def _unparse_derived_path_node(self, node: _DrvInputNode) -> str:
        """Serialize a derived path map node (like C++ unparseDerivedPathMapNode).

        Produces the part after the path/name within an input drv entry.
        No children: ``,[\"out\"]``
        Children: ``,([\"out\"],[(\"a\",[...]),(\"b\",[...])])``

        The leading comma separates from the preceding path string.
        ``derivations.cc:602`` picks the form by whether the node has
        children, at every depth: a leaf under a dynamic input is a bare
        list too. nixidae/nixidae#1141.
        """
        output_names, child_map = node
        if not child_map:
            return "," + self._print_unquoted_strings(output_names)
        inner = self._print_unquoted_strings(output_names)
        child_parts = []
        for out_name, child_node in sorted(child_map.items()):
            child_parts.append(
                "(" + self._print_unquoted_string(out_name) + self._unparse_derived_path_node(child_node) + ")"
            )
        inner += ",[" + ",".join(child_parts) + "]"
        return ",(" + inner + ")"

    def unparse(self, maskOutputs: bool = False, actualInputs: dict[str, _DrvInputNode] | None = None) -> str:  # noqa: N803
        """Serialize to ATerm format, matching C++ ``Derivation::unparse``.

        Uses ``Derive(...)`` format when possible (backwards compatible),
        and ``DrvWithVersion(\"xp-dyn-drv\", ...)`` format when the
        derivation has dynamic input drv dependencies.

        Args:
            maskOutputs: If True, output paths are masked (empty string)
                in both the output list and environment variables. This
                is used for ``hashDerivationModulo``.
            actualInputs: If provided, replaces the input drvs entirely.
                Keys are already-string identifiers (e.g., hash modulo
                values). Values are ``(output_names, child_map)`` pairs
                matching the ``_DrvInputNode`` type.

        Returns:
            ATerm string representation of the derivation.
        """
        return "".join(self._unparse_parts(maskOutputs, actualInputs))

    def unparse_bytes(self, mask_outputs: bool = False, actual_inputs: dict[str, _DrvInputNode] | None = None) -> bytes:
        """:meth:`unparse` as the bytes of a ``.drv`` file, for a large derivation on a worker thread.

        Each part is encoded alone, and they are joined once. One character outside the 16-bit range makes a 28 MB
        :class:`str` take 110 MB, and each copy of it holds the GIL: printing that as a whole text kept the event loop
        waiting 0.30 s (nixidae/nixidae#2319).
        """
        encoded: list[bytes] = []
        turns = Turns()
        for part in self._unparse_parts(mask_outputs, actual_inputs):
            encoded.append(drv_bytes(part))
            if len(part) >= _PIECE:
                turns.pause()
        return b"".join(encoded)

    def _unparse_parts(self, maskOutputs: bool, actualInputs: dict[str, _DrvInputNode] | None) -> list[str]:  # noqa: N803
        """What :meth:`unparse` joins. No part of an environment value is much longer than :data:`_PIECE`."""
        parts: list[str] = []

        # **The derivation chooses the format, and the replacement inputs do
        # not.** `Derivation::unparse` at `derivations.cc:641` asks
        # `hasDynamicDrvDep(*this)`, which reads the input derivations of the
        # derivation itself.
        #
        # This read *actualInputs* instead, and `hashDerivationModulo` builds
        # one that carries no child at all: it takes the direct outputs of each
        # input and drops the tree. So a dynamic derivation unparsed as
        # `Derive(` here and as `DrvWithVersion("xp-dyn-drv",` in Nix, and the
        # two hashes could never agree.
        if self._has_dynamic_drv_dep():
            parts.append("DrvWithVersion(")
            parts.append(self._print_unquoted_string("xp-dyn-drv"))
            parts.append(",")
        else:
            parts.append("Derive(")

        # --- Outputs ---
        parts.append("[")
        first = True
        for o in sorted(self.outputs, key=lambda x: x.name):
            if first:
                first = False
            else:
                parts.append(",")
            parts.append("(")
            parts.append(self._print_unquoted_string(o.name))
            parts.append(",")
            parts.append(self._print_unquoted_string("" if maskOutputs else o.path))
            parts.append(",")
            parts.append(self._print_unquoted_string(self._format_output_hash_algo(o)))
            parts.append(",")
            parts.append(self._print_unquoted_string(o.hash_value))
            parts.append(")")
        parts.append("],")

        # --- Input derivations ---
        parts.append("[")
        first = True
        if actualInputs is not None:
            for key, node in sorted(actualInputs.items()):
                if first:
                    first = False
                else:
                    parts.append(",")
                parts.append("(")
                parts.append(self._print_unquoted_string(key))
                parts.append(self._unparse_derived_path_node(node))
                parts.append(")")
        else:
            # Merge simple and dynamic input drvs
            all_paths = set(self.input_drvs) | set(self.dynamic_input_drvs)
            for drv_path in sorted(all_paths, key=str):
                if first:
                    first = False
                else:
                    parts.append(",")
                parts.append("(")
                parts.append(self._print_unquoted_string(str(drv_path)))
                # Build node from both simple and dynamic entries
                outputs = self.input_drvs.get(drv_path, [])
                if drv_path in self.dynamic_input_drvs:
                    node = _child_map_to_drv_node(
                        self.dynamic_input_drvs[drv_path],
                        prefix_outputs=outputs,
                    )
                else:
                    node = (outputs, {})
                parts.append(self._unparse_derived_path_node(node))
                parts.append(")")
        parts.append("],")

        # --- Input sources ---
        srcs = sorted(str(p) for p in self.input_srcs)
        parts.append(self._print_unquoted_strings(srcs))
        parts.append(",")

        # --- Platform (unquoted - simple identifier) ---
        parts.append(self._print_unquoted_string(self.platform))
        parts.append(",")

        # --- Builder (needs full ATerm escaping) ---
        parts.append(f'"{_aterm_escape(self.builder)}"')
        parts.append(",")

        # --- Arguments (needs full ATerm escaping) ---
        parts.append("[")
        first = True
        for a in self.args:
            if first:
                first = False
            else:
                parts.append(",")
            parts.append(f'"{_aterm_escape(a)}"')
        parts.append("],")

        # --- Environment ---
        parts.append("[")
        first = True
        output_names = {o.name for o in self.outputs}
        for k, v in sorted(self.env.items()):
            if first:
                first = False
            else:
                parts.append(",")
            parts.append("(")
            parts.append(f'"{_aterm_escape(k)}"')
            parts.append(",")
            if maskOutputs and k in output_names:
                parts.append('""')
            else:
                parts.append('"')
                parts.extend(_escaped(v))
                parts.append('"')
            parts.append(")")
        parts.append("])")

        return parts

    def hash_derivation_modulo(
        self,
        mask_outputs: bool = True,
        input_drv_hashes: dict[str, list[str]] | None = None,
    ) -> dict[str, str]:
        """Compute ``hashDerivationModulo``, matching C++ behaviour.

        For **fixed-output** derivations (every output has a non-empty
        hash_value and hash_algo), each output gets its own hash computed
        as SHA256 of ``"fixed:out:<method>:<hash>:<path>"``.

        For **all other** derivations (floating, deferred,
        input-addressed), the derivation is serialised via
        :meth:`unparse` with ``maskOutputs`` and the supplied
        ``input_drv_hashes``, and a single SHA256 hash is assigned to
        every output.

        Args:
            mask_outputs: Forwarded to :meth:`unparse`.  When ``True``,
                output paths are masked in the ATerm, which is required
                for ``hashDerivationModulo``.
            input_drv_hashes: ``{hex_hash: [output_name, ...]}`` — the
                hashes of each referenced output from input derivations.
                When the derivation has no input drvs this can be
                ``None`` (or empty).

        Returns:
            ``{output_name: hex_hash}`` — one SHA256 hex hash per
            derivation output.
        """
        # Fixed-output derivations: each output gets its own hash.
        #
        # **An impure output is not a fixed one.** `hashDerivationModulo` asks
        # `type().isFixed()` at `derivations.cc:902`, and `DerivationType::Impure`
        # answers no. The test here read the two raw fields instead, and an
        # impure output carries `r:sha256` in one and the word `impure` in the
        # other, so it read as fixed. pynixd then gave every realisation of an
        # impure derivation an id that no Nix agrees with. `OutputKind` is the
        # one place that classifies an output, so this asks it.
        if self.is_fixed_output:
            result: dict[str, str] = {}
            for o in self.outputs:
                method_algo = self._format_output_hash_algo(o)
                content = f"fixed:out:{method_algo}:{o.hash_value}:{o.path}"
                result[o.name] = hashlib.sha256(content.encode()).hexdigest()
            return result

        # Floating / deferred / input-addressed: unparse + single hash
        actual: dict[str, _DrvInputNode] | None = None
        if input_drv_hashes is not None:
            actual = {h: (outs, {}) for h, outs in input_drv_hashes.items()}

        def compute() -> str:
            return hashlib.sha256(self.unparse_bytes(mask_outputs, actual)).hexdigest()

        source = self._hash_source(mask_outputs, input_drv_hashes)
        h = self.env.once("hash", source, compute) if isinstance(self.env, DerivationEnv) else compute()
        return {o.name: h for o in self.outputs}

    def _hash_source(self, mask_outputs: bool, input_drv_hashes: dict[str, list[str]] | None) -> tuple[object, ...]:
        """All that :meth:`unparse` reads for a hash, by reference: a kept hash answers while this is equal.

        Masked, the paths of the outputs are no part of it, so filling a deferred output in keeps the hash.
        """
        names = {o.name for o in self.outputs} if mask_outputs else set()
        inputs: object = (
            {path: list(outputs) for path, outputs in self.input_drvs.items()}
            if input_drv_hashes is None
            else {digest: list(outputs) for digest, outputs in input_drv_hashes.items()}
        )
        return (
            mask_outputs,
            [(o.name, "" if mask_outputs else o.path, o.hash_algo, o.hash_value) for o in self.outputs],
            inputs,
            {path: node.to_dict() for path, node in self.dynamic_input_drvs.items()},
            set(self.input_srcs),
            self.platform,
            self.builder,
            list(self.args),
            list(self.env),
            ["" if name in names else value for name, value in self.env.items()],
        )


_STRING_BODY = re.compile(rb'(?:[^"\\\n\r\t]++|\\[nrt\\"])*+')
"""What ``parseString`` (``aterm.cc:123``) takes: a character that needs no escape, or one of its five escapes.

It stops in front of an unknown escape and of a raw LF, CR or TAB; :func:`_string_error` says which.
"""
_ESCAPED = re.compile(rb"\\(.)", re.DOTALL)
_ESCAPES = {b"n": b"\n", b"r": b"\r", b"t": b"\t", b"\\": b"\\", b'"': b'"'}
"""``escapes`` (``aterm.cc:80``)."""


_PIECE = PIECE
"""The most text one C call of the parser or the printer handles. The printer's join of a large value is one more."""


def _unescape(body: bytes) -> bytes:
    """The value of a run of whole escapes, by :meth:`bytes.replace` and not per escape.

    A 23 MB ``manifest.json.drv`` holds 3.5 million escapes in one ``__json``.
    Handled one at a time in Python, they held the event loop 1.5 s per read
    (nixidae/nixidae#1139). ``\\\\`` goes to NUL first, so every backslash left
    starts one escape; no Nix string holds a NUL, and one that does takes the
    slow road.
    """
    if b"\\" not in body:
        return body
    if b"\0" in body:
        return _ESCAPED.sub(lambda m: _ESCAPES[m[1]], body)
    text = body.replace(b"\\\\", b"\0").replace(b'\\"', b'"').replace(b"\\n", b"\n").replace(b"\\r", b"\r")
    return text.replace(b"\\t", b"\t").replace(b"\0", b"\\")


def _string_error(data: bytes, pos: int) -> ValueError:
    """Why ``parseString`` (``aterm.cc:123``) refuses the string at *pos*, where :data:`_STRING_BODY` stopped."""
    escape = data[pos : pos + 5]
    if escape in {b"", b"\\"}:
        return ValueError("unterminated string in derivation")
    if escape.startswith(b"\\"):
        return ValueError(f"unknown escape '\\{magenta(drv_text(escape[1:])[0])}'")
    return ValueError("invalid character in string")


def _check_monotonic(last: str | None, key: str, describe: Callable[[], str]) -> None:
    """``checkMonotonic`` of Nix master (``derivation/aterm.cc:253``): a set or map is sorted, with no duplicate.

    NIX-DEFECT (#23): 2.35's ``parseStrings`` (``derivations.cc:303``) and its maps insert into a ``std::set`` or
    ``std::map``, so a duplicate or an unsorted entry vanishes, and the text that hashes is no longer the text on
    disk: one value has several encodings. pynixd refuses them on every version, as master does. Fixed upstream
    by NixOS/nix#16284, after 2.35.
    """
    if last is None:
        return
    if last == key:
        raise ValueError(f"duplicate {magenta(describe())}")
    if not last < key:
        raise ValueError(f"{magenta(describe())} does not appear in a sorted order")


class _Parser:
    """``derivation::parse`` of Nix master (``aterm.cc:442``): one spelling per derivation, so no whitespace anywhere.

    NIX-DEFECT (#23): Nix 2.35's parser (``derivations.cc:224-275``) skips no whitespace either, but takes any
    ``\\x`` as ``x``, a raw LF in a string, an escape in a store path, a non-canonical store path and trailing input,
    so one derivation has several encodings and the text that hashes is not the text on disk. pynixd refuses
    them on every version, as master does since NixOS/nix#16284 and NixOS/nix#16287. nixidae/nixidae#1671.
    Its ``parseDerivationOutput`` (``derivations.cc:312``) also drops a fixed output's stated path for the one its
    content address gives, unchecked; pynixd refuses a mismatch, as master does since NixOS/nix#16318. And it
    takes an input derivation whose path is no ``.drv``, or that names no output (``derivations.cc:484``); pynixd
    refuses both, as master's ``aterm.cc:505`` does. Last, 2.35's ``StructuredAttrs::unparse``
    (``parsed-derivations.cc``) prints a ``__json`` it read in its own encoding, so a derivation it reads and
    writes again can hash differently; pynixd keeps the text, as master's ``StructuredAttrs::verbatim``
    (``parsed-derivations.hh:31``) does.
    """

    def __init__(self, data: bytes, drv_name: str | None = None) -> None:
        # Bytes, and each string decoded by itself: one character outside the BMP makes the text of a 37 MB file
        # 148 MB, and its one decode held the GIL 0.10 s (nixidae/nixidae#2319).
        self._data = data
        self._pos = 0
        self._drv_name = drv_name

    def _peek(self) -> bytes:
        """``StringViewStream::peek``; empty at the end of input."""
        return self._data[self._pos : self._pos + 1]

    def _expect(self, token: bytes) -> None:
        if self._peek() != token:
            raise ValueError(f"expected '{magenta(token.decode())}' character")
        self._pos += 1

    def _expect_string(self, token: bytes) -> None:
        if not self._data.startswith(token, self._pos):
            raise ValueError(f"expected string '{magenta(token.decode())}'")
        self._pos += len(token)

    def _items(self) -> Iterator[None]:
        """``parseList`` (``aterm.cc:205``): one turn for each item, and the caller reads the item in it."""
        self._expect(b"[")
        if self._peek() == b"]":
            self._pos += 1
            return
        while True:
            yield
            char = self._peek()
            self._pos += 1
            if char == b"]":
                return
            if char != b",":
                raise ValueError("invalid list")

    def _list[T](self, item: Callable[[], T]) -> list[T]:
        return [item() for _ in self._items()]

    def _keys[K](self, parse_key: Callable[[], K], describe: Callable[[K], str]) -> Iterator[K]:
        """``parseMap`` (``aterm.cc:273``): each key of the ``(key,value)`` pairs, and the caller reads the value in its
        turn. Keys are sorted and unique."""
        last: str | None = None
        for _ in self._items():
            self._expect(b"(")
            key = parse_key()
            self._expect(b",")
            yield key
            _check_monotonic(last, str(key), functools.partial(describe, key))
            last = str(key)
            self._expect(b")")

    def _map[K, V](
        self, parse_key: Callable[[], K], parse_value: Callable[[K], V], describe: Callable[[K], str]
    ) -> list[tuple[K, V]]:
        return [(key, parse_value(key)) for key in self._keys(parse_key, describe)]

    def parse_string(self) -> str:
        """``parseString`` (``aterm.cc:123``): the builder, its arguments and the environment.

        Only ``\\n``, ``\\r``, ``\\t``, ``\\\\`` and ``\\"`` are escapes, and a character that has one must use it.
        """
        self._expect(b'"')
        data = self._data
        start = self._pos
        text = ""
        turns = None
        while True:
            # A window that ends inside an escape stops in front of its
            # backslash, and the next window starts there.
            body = _STRING_BODY.match(data, start, start + max(_PIECE, 8))
            end = body.end() if body is not None else start
            ended = data.startswith(b'"', end)
            if not ended:
                if end in {start, len(data)}:
                    raise _string_error(data, end)
                end = whole_characters(data, end)
            text += drv_text(_unescape(data[start:end]))  # in place: see `Turns`
            if ended:
                self._pos = end + 1
                return text
            start = end
            turns = turns or Turns()
            turns.pause()

    def parse_unquoted_string(self) -> str:
        """``parseUnquotedString`` (``aterm.cc:166``): output names, store paths and the platform, verbatim.

        NIX-DEFECT (#23): Nix checks nothing else here, so an output name or a platform may hold a NUL, a DEL or
        a raw LF (the FIXME at ``external-formats.cc:52``), and ``printUnquotedString`` writes a ``"`` in one that the
        parser then cannot read back. pynixd copies it: a stricter parser refuses a ``.drv`` that nix-daemon builds.
        nixidae/nixidae#1671.
        """
        self._expect(b'"')
        end = self._data.find(b'"', self._pos)
        if end < 0:
            raise ValueError("unterminated string in derivation")
        content = self._data[self._pos : end]
        self._pos = end + 1
        if b"\\" in content:
            raise ValueError("unexpected escape sequence in unquoted string")
        return drv_text(content)

    def parse_store_path(self) -> StorePath:
        """``parseStorePath`` (``aterm.cc:197``)."""
        return parse_store_path_canonical(self.parse_unquoted_string())

    def parse_string_list(self) -> list[str]:
        """The builder's arguments."""
        return self._list(self.parse_string)

    def parse_string_set(self) -> list[str]:
        """``parseStrings`` (``aterm.cc:286``): output names, verbatim, sorted and with no duplicate."""
        items: list[str] = []

        def item() -> str:
            content = self.parse_unquoted_string()
            _check_monotonic(items[-1] if items else None, content, lambda: f"set item '{content}'")
            items.append(content)
            return content

        self._list(item)
        return items

    def parse_store_path_set(self) -> list[StorePath]:
        """``parseStorePaths`` (``aterm.cc:297``): store paths, sorted and with no duplicate."""
        items: list[StorePath] = []

        def item() -> StorePath:
            path = self.parse_store_path()
            _check_monotonic(str(items[-1]) if items else None, str(path), lambda: f"store path '{path}'")
            items.append(path)
            return path

        self._list(item)
        return items

    def _parse_output(self, output_name: str) -> DrvOutput:
        """The value of one output (``aterm.cc:488``): path, method and hash, checked by ``parseOutput``."""
        path = self.parse_unquoted_string()
        self._expect(b",")
        hash_algo = self.parse_string()
        self._expect(b",")
        hash_value = self.parse_string()
        output = DrvOutput(hash_algo=hash_algo, hash_value=hash_value, output_name=output_name, path=path)
        check_output(self._drv_name, output_name, path, hash_algo, hash_value)
        return output

    def parse_outputs(self) -> list[DrvOutput]:
        """The outputs (``aterm.cc:484``): ``(name,path,hashAlgo,hash)`` per output, by name."""
        pairs = self._map(self.parse_unquoted_string, self._parse_output, lambda name: f"output name '{name}'")
        return [output for _, output in pairs]

    def _parse_input_drv_path(self) -> StorePath:
        """An input derivation's path (``aterm.cc:505``): canonical, and a derivation's."""
        path = self.parse_store_path()
        if not path.name.endswith(".drv"):
            raise ValueError(f"store path '{magenta(path.name)}' is not a valid derivation path")
        return path

    def _parse_node(self, *, dynamic: bool, depth: int = 0) -> ChildMapNode:
        """``parseDerivedPathMapNode`` (``aterm.cc:400``): ``[outs]``, or with dynamic derivations ``([outs],[(name,node)])``.

        A level costs one Python frame, so :data:`MAX_NESTED_INPUTS` levels fit under the interpreter's own limit.

        NIX-DEFECT (#23): a child's output name goes through ``parseString`` (``aterm.cc:426``), so it takes escapes,
        while ``unparseDerivedPathMapNode`` writes it with ``printUnquotedString`` and every other output name is
        verbatim. pynixd copies it. nixidae/nixidae#1671.
        """
        if depth >= MAX_NESTED_INPUTS:
            raise ValueError(
                f"inputDrvs entry in derivation is nested more than {magenta(MAX_NESTED_INPUTS)} levels deep"
            )
        if not dynamic or self._peek() == b"[":
            return ChildMapNode(outputs=self.parse_string_set())
        if self._peek() != b"(":
            raise ValueError("invalid inputDrvs entry in derivation")
        self._expect(b"(")
        outputs = self.parse_string_set()
        self._expect(b",")
        children = {
            name: self._parse_node(dynamic=True, depth=depth + 1)
            for name in self._keys(self.parse_string, lambda name: f"output name '{name}'")
        }
        self._expect(b")")
        return ChildMapNode(outputs=outputs, children=children)

    def parse_input_drvs(self, *, dynamic: bool) -> tuple[dict[StorePath, list[str]], dict[StorePath, ChildMapNode]]:
        """The input derivations (``aterm.cc:501``): those that name outputs only, and those with a child map."""
        simple: dict[StorePath, list[str]] = {}
        nested: dict[StorePath, ChildMapNode] = {}

        def value(path: StorePath) -> tuple[bool, ChildMapNode]:
            is_nested = dynamic and self._peek() == b"("
            node = self._parse_node(dynamic=dynamic)
            # Nix never writes one, and the flat inputs set cannot hold it (`aterm.cc:511`).
            if not node.outputs and not node.children:
                raise ValueError(f"inputDrvs entry for '{magenta(path)}' specifies no outputs")
            return is_nested, node

        for path, (is_nested, node) in self._map(
            self._parse_input_drv_path, value, lambda path: f"input derivation '{magenta(path)}'"
        ):
            if is_nested:
                nested[path] = node
            else:
                simple[path] = node.outputs
        return simple, nested

    def parse_env(self) -> dict[str, str]:
        """The environment (``aterm.cc:534``), with ``__json`` parsed as ``StructuredAttrs::tryExtract`` does."""
        env = DerivationEnv(
            dict(
                self._map(
                    self.parse_string, lambda _key: self.parse_string(), lambda key: f"environment variable '{key}'"
                )
            )
        )
        check_structured_attrs(env)
        return env

    def parse_derivation(self) -> Derivation:
        """``derivation::parse`` (``aterm.cc:442``)."""
        self._expect(b"D")
        match self._peek():
            case b"e":
                self._expect_string(b"erive(")
                dynamic = False
            case b"r":
                self._expect_string(b"rvWithVersion(")
                version = self.parse_string()
                if version != "xp-dyn-drv":
                    raise ValueError(f"unknown derivation ATerm format version '{magenta(version)}'")
                self._expect(b",")
                dynamic = True
            case _:
                raise ValueError("derivation does not start with 'Derive' or 'DrvWithVersion'")
        outputs = self.parse_outputs()
        self._expect(b",")
        input_drvs, dynamic_input_drvs = self.parse_input_drvs(dynamic=dynamic)
        self._expect(b",")
        input_srcs = self.parse_store_path_set()
        self._expect(b",")
        platform = self.parse_unquoted_string()
        self._expect(b",")
        builder = self.parse_string()
        self._expect(b",")
        args = self.parse_string_list()
        self._expect(b",")
        env = self.parse_env()
        self._expect(b")")
        if self._pos < len(self._data):
            raise ValueError(f"expected end of file, found '{magenta(drv_text(self._data[self._pos :]))}'")
        return Derivation(
            outputs=outputs,
            input_drvs=input_drvs,
            input_srcs=set(input_srcs),
            platform=platform,
            builder=builder,
            args=args,
            env=env,
            is_dynamic=dynamic,
            dynamic_input_drvs=dynamic_input_drvs,
        )


def outline(parsed: Derivation) -> BasicDerivation:
    """*parsed* as a :class:`BasicDerivation` with its sources alone: what it is, before its inputs exist."""
    return BasicDerivation(
        outputs={
            o.name: DerivationOutput(path=o.path, method=o.hash_algo, hash_digest=o.hash_value) for o in parsed.outputs
        },
        input_srcs={StorePath(path=str(path)) for path in parsed.input_srcs},
        platform=parsed.platform,
        builder=parsed.builder,
        args=parsed.args,
        env=parsed.env,
        is_dynamic=parsed.is_dynamic,
    )


async def to_basic_derivation(
    parsed: Derivation,
    read: Callable[[str], Awaitable[Derivation | None]],
    output_cache: OutputMap | None = None,
) -> BasicDerivation:
    """Convert a Derivation to a BasicDerivation (wire protocol format).

    Resolves inputDrvs into concrete output paths and merges them into
    input_srcs, matching what nix does when sending BuildDerivation over
    the wire.

    Args:
        parsed: The parsed .drv file
        read: Reads an input .drv of the store, ``None`` when the store has none (:obj:`register.DrvReader`):
            the files of a store with files, the NAR objects of a bucket store
        output_cache: Optional {drv_path: {output_name: output_path}} cache
            from the DB to skip reading input .drv files from disk.
    """
    basic = outline(parsed)
    input_srcs = basic.input_srcs

    # Resolve inputDrvs: for each input drv, look up its output paths
    # and add them to input_srcs (this is what nix does before sending
    # BuildDerivation over the wire)
    for drv_path, output_names in parsed.input_drvs.items():
        if output_cache and drv_path in output_cache:
            cached = output_cache[drv_path]
            for name in output_names:
                p = cached.get(name)
                if p:
                    input_srcs.add(StorePath(path=str(p)))
            continue

        try:
            input_parsed = await read(str(drv_path))
        except FileNotFoundError:
            input_parsed = None

        if input_parsed is None:
            input_srcs.add(StorePath(path=str(drv_path)))
            continue

        all_outputs = input_parsed.output_paths()
        for name in output_names:
            p = all_outputs.get(name)
            if p:
                input_srcs.add(StorePath(path=str(p)))

    return basic


def from_basic_derivation(basic: BasicDerivation) -> Derivation:
    """The :class:`Derivation` a daemon makes of a ``BuildDerivation`` request: no input derivation (``daemon.cc:596``).

    It shares *basic*'s environment, and so the hash kept there: a second call hashes nothing.
    """
    return Derivation(
        outputs=[
            DrvOutput(hash_algo=output.method, hash_value=output.hash_digest, output_name=name, path=output.path)
            for name, output in sorted(basic.outputs.items())
        ],
        input_srcs={StorePath(path=str(path)) for path in basic.input_srcs},
        platform=basic.platform,
        builder=basic.builder,
        args=list(basic.args),
        env=basic.env,
    )


def parse_drv(content: str | bytes, name: str | None = None) -> Derivation:
    """``derivation::parse``: a ``.drv`` file as a :class:`Derivation`, or :exc:`ValueError` with Nix's message.

    *content* is the file's bytes, or :func:`drv_text` of them.

    *name* is the derivation's name, which a fixed output's path is checked against. A file read from a store
    goes through :func:`parse_store_drv`, which always has it.
    """
    return _Parser(drv_bytes(content) if isinstance(content, str) else content, name).parse_derivation()


def drv_name(drv_path: StorePath | str) -> str:
    """``Derivation::nameFromPath`` (``derivations.cc``): the name of a ``.drv`` path, without hash and extension."""
    return StorePath(str(drv_path)).name[HASH_LEN + 1 :].removesuffix(".drv")


class DerivationFormatError(PynixdError):
    """A ``.drv`` on disk that does not parse, with Nix's message (``readDerivationCommon``)."""


async def read_drv_file(drv_store_path: StorePath | str, layout: StoreLayout) -> Derivation | None:
    """Read and parse a ``.drv`` file from the file system of the store.

    Args:
        drv_store_path: A whole store path, such as ``/nix/store/xxx.drv``.
        layout: The store that holds it: which directory its paths name,
            and which directory holds the files.

    Returns:
        The parsed derivation, or ``None`` when the file is not there.

    Raises:
        NotARegularFile: The path is a directory. Nix reads the file before it looks at the name.
    """
    # The layout's two directories, and not `root / str(drv_store_path).lstrip("/")`.
    #
    # That line assumed every store path starts with `/nix/store/`, so removing
    # the first separator and joining the root gave `<root>/nix/store/xxx.drv`.
    # A store that answers `<root>/nix/store/xxx.drv` broke it: the join then
    # made `<root><root>/nix/store/xxx.drv`, the file was not there, and the
    # caller took the `None` branch. `to_basic_derivation` then sent the daemon
    # a derivation whose `inputSrcs` named the input `.drv` rather than the
    # output of that `.drv`. The daemon scans the build output for the paths in
    # `inputSrcs` alone, so it found no reference and registered the output
    # with none. `tests/functional/dependencies.sh` of Nix caught it.
    #
    # `real_store_dir` is where the files are. `store_dir` is what a store path
    # says. A chroot store makes the two differ, and only the first one names a
    # file. Issue nixidae/nixidae#212.
    name = str(drv_store_path)
    path = anyio.Path(_file_of(name, layout))
    if not await path.exists():
        return None
    try:
        raw = await path.read_bytes()
    except IsADirectoryError as error:
        raise NotARegularFile(path) from error
    return await parse_store_drv(name, raw, str(layout.store_dir))


def load_drv_file(name: str, layout: StoreLayout) -> Derivation | None:
    """:func:`read_drv_file` for a worker thread, which reads many files with no await between them."""
    try:
        raw = _file_of(name, layout).read_bytes()
    except FileNotFoundError:
        return None
    return _read_store_drv(name, raw, str(layout.store_dir))


def load_drv_files(names: Iterator[str], layout: StoreLayout, seconds: float) -> dict[str, Derivation | None]:
    """:func:`load_drv_file` of the next *names*, for about *seconds* on a worker thread; empty when none is left.

    ``None`` for a file that is not there, and for one that cannot be read: :func:`read_drv_file` raises its fault.
    """
    until, turns = time.monotonic() + seconds, Turns()
    found: dict[str, Derivation | None] = {}
    for name in names:
        try:
            found[name] = load_drv_file(name, layout)
        except (OSError, ValueError, PynixdError):
            found[name] = None
        if time.monotonic() >= until:
            break
        turns.pause()
    return found


def _file_of(name: str, layout: StoreLayout) -> Path:
    prefix = f"{layout.store_dir}/"
    if not name.startswith(prefix):
        raise ValueError(f"{name!r} is not a path of the store at {layout.store_dir}")
    return layout.real_store_dir / name[len(prefix) :]


async def parse_store_drv(name: str, raw: bytes, store_dir: str) -> Derivation:
    """The derivation in *raw*, the bytes of the store path *name*: ``readDerivationCommon`` (``store-api.cc:1191``).

    An empty file has its own message, the name must be a derivation's (``nameFromPath``), and each error names the
    derivation.

    A large one is parsed off the event loop. A 23 MB ``.drv`` parses in 0.29 s, and the loop waited at most 0.15 s for
    the GIL meanwhile, the length of the longest C call: :data:`_PIECE` bounds that call (nixidae/nixidae#1139).

    NIX-DEFECT (#23): Nix master catches ``FormatError`` alone (``store-api.cc:1227``), and its ATerm parser refuses a
    store path with ``BadStorePath`` (``aterm.cc:314``), so ``path '' is not in the Nix store`` names no derivation.
    pynixd names it there too, as Nix 2.35 did. Lillecarl/nix#454.
    """
    if len(raw) < INLINE_CHARS:
        return _read_store_drv(name, raw, store_dir)
    key = await anyio.to_thread.run_sync(_parsed_key, name.rpartition("/")[2][HASH_LEN + 1 :], raw)
    parsed = await PARSED.get_or_compute(key, lambda: anyio.to_thread.run_sync(_parse_store_drv, name, raw, store_dir))
    if parsed is None:
        raise RuntimeError(f"no answer for {name}")
    # The kept one may come from another path with this text, so the proof is of the copy.
    digest = bytes.fromhex(key.partition("-")[0])
    return await anyio.to_thread.run_sync(_with_proof, _own_copy(parsed), name, digest, store_dir)


PARSED: Final[Memo[Derivation]] = Memo(
    max_bytes=256 * 1024**2,
    idle_seconds=60.0,
    sizeof=lambda drv: sum(map(sys.getsizeof, drv.env.values())),
)
"""The large derivations parsed in the last minute, by name and hash of their bytes, so an entry is never stale.

A client adds a derivation and builds it right after, and pynixd adds the resolved one: three parses of the same text,
each 0.6 s for 37 MB (nixidae/nixidae#2319). A small one parses faster than a thread hashes it."""


def _parsed_key(name: str, raw: bytes) -> str:
    # The file name without its hash too: it must end in `.drv`, and a fixed output's path is checked against it.
    return f"{hashlib.sha256(raw).hexdigest()}-{name}"


async def keep_parsed(name: str, raw: bytes, parsed: Derivation) -> None:
    """Answer the next parse of *raw* in the file *name* (``foo.drv``) with *parsed*, which the caller printed as *raw*."""
    if len(raw) >= INLINE_CHARS:
        PARSED.put(await anyio.to_thread.run_sync(_parsed_key, name, raw), _own_copy(parsed))


def _own_copy(drv: Derivation) -> Derivation:
    """*drv* in containers of its own, for a caller that may change it. The strings are shared."""
    return replace(
        drv,
        outputs=list(drv.outputs),
        input_drvs={path: list(names) for path, names in drv.input_drvs.items()},
        input_srcs=set(drv.input_srcs),
        args=list(drv.args),
        env=DerivationEnv(drv.env),
        dynamic_input_drvs=dict(drv.dynamic_input_drvs),
    )


def _read_store_drv(name: str, raw: bytes, store_dir: str) -> Derivation:
    return _with_proof(_parse_store_drv(name, raw, store_dir), name, hashlib.sha256(raw).digest(), store_dir)


def _with_proof(drv: Derivation, name: str, digest: bytes, store_dir: str) -> Derivation:
    """*drv*, marked when *digest* is of the text that the store path *name* stands for."""
    try:
        drv.proved = drv.path_of_text(digest, name.rpartition("/")[2][HASH_LEN + 1 :], store_dir) == name
    except ValueError:  # no path can have this name
        drv.proved = False
    if not drv.proved and name not in _TOLD and len(_TOLD) < _MOST_TOLD:
        _TOLD.add(name)
        log.info("drv_not_its_path", drv_path=name, effect="each add above it reads it, and what is between, again")
    return drv


_TOLD: Final[set[str]] = set()
_MOST_TOLD: Final = 1_000


def _parse_store_drv(name: str, raw: bytes, store_dir: str) -> Derivation:
    prefix = f"{store_dir}/"
    if not name.startswith(prefix):
        raise ValueError(f"{name!r} is not a path of the store at {store_dir}")
    base = name[len(prefix) :]
    try:
        if not raw:
            raise ValueError("file is empty (possible filesystem corruption)")
        if not base.endswith(".drv"):
            raise ValueError(f"store path '{magenta(base)}' is not a valid derivation path")
        return parse_drv(raw, drv_name(base))
    except ValueError as error:
        raise DerivationFormatError(f"error parsing derivation '{magenta(name)}': {error}") from error
