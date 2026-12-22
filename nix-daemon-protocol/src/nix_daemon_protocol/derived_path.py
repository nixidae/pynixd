"""A derived path, as ``derived-path.hh`` of Nix models it: one class, parsed where it is read.

``DerivedPath::Opaque`` is a store path. ``DerivedPath::Built`` is the derivation, a :class:`SingleDerivedPath` (which may
itself be an output of another derivation), and the :data:`OutputsSpec` of the outputs wanted. pynixd keeps one class
and tells the two cases apart by :attr:`~DerivedPath.outputs`: ``None`` is opaque.

The daemon wire carries the legacy text, ``!`` between the parts: ``WorkerProto::Serialise<DerivedPath>::read``
calls ``parseLegacy`` from protocol 1.30 on (``worker-protocol.cc``), and the floor is 1.35. The command line and
the messages of Nix use ``^`` (:meth:`~DerivedPath.to_string`). Parsing follows ``parseWith`` (``derived-path.cc``): the outputs after the
last separator, the chain from right to left, so ``a.drv!out!lib`` builds ``a.drv``, takes ``out`` (a ``.drv``), builds
that and takes ``lib``.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from .experimental_features import require
from .single_derived_path import SingleDerivedPath
from .store_dir import store_dir
from .store_path import StorePath, check_name
from .wire_scalar import wire_scalar_schema

if TYPE_CHECKING:
    from pydantic_core import CoreSchema

    from .context import ReadContext


@dataclass(frozen=True, slots=True)
class OutputsAll:
    """``OutputsSpec::All``: ``*``."""

    def to_string(self) -> str:
        return "*"


@dataclass(frozen=True, slots=True)
class OutputsNames:
    """``OutputsSpec::Names``: a non-empty set of output names."""

    names: frozenset[str]

    def to_string(self) -> str:
        """``OutputsSpec::to_string``: the names of a ``std::set``, so sorted."""
        return ",".join(sorted(self.names, key=_set_order))


OutputsSpec = OutputsAll | OutputsNames


def _set_order(name: str) -> bytes:
    """The order of a ``std::set<std::string>``: by byte. A name from the wire keeps a byte that is no UTF-8 as a
    surrogate, which :class:`str` order puts elsewhere."""
    return name.encode("utf-8", "surrogateescape")


def parse_outputs_spec(text: str) -> OutputsSpec:
    """``OutputsSpec::parse`` (``outputs-spec.cc:31``): ``drv^`` splits into one empty name, which ``checkName`` refuses.

    ``checkName`` runs over the ``StringSet``, in its order, so of two bad names Nix names the first by byte.
    """
    if text == "*":
        return OutputsAll()
    names = frozenset(text.split(","))
    for name in sorted(names, key=_set_order):
        check_name(name)
    return OutputsNames(names)


class DerivedPath:
    """A store path (``outputs is None``), or the outputs of a derivation.

    ``DerivedPath(text)`` reads the wire's ``!`` form, as ``StorePath(text)`` reads a wire path; :meth:`parse` reads ``^``.
    :func:`str` is the ``!`` form, :meth:`to_string` the ``^`` form.
    """

    __slots__ = ("drv", "outputs")

    drv: SingleDerivedPath
    outputs: OutputsSpec | None

    def __init__(self, text: str | StorePath) -> None:
        if isinstance(text, StorePath):
            text = str(text)
        self.drv, self.outputs = _parse(text, "!")

    @classmethod
    def _of(cls, drv: SingleDerivedPath, outputs: OutputsSpec | None) -> DerivedPath:
        instance = object.__new__(cls)
        instance.drv = drv
        instance.outputs = outputs
        return instance

    @classmethod
    def parse(cls, text: str) -> DerivedPath:
        """``DerivedPath::parse``: the ``^`` form of the command line."""
        return cls._of(*_parse(text, "^"))

    @classmethod
    def opaque(cls, path: StorePath) -> DerivedPath:
        return cls._of(SingleDerivedPath(path=path), None)

    @classmethod
    def built(cls, drv: StorePath | SingleDerivedPath, outputs: OutputsSpec) -> DerivedPath:
        if isinstance(drv, StorePath):
            drv = SingleDerivedPath(path=drv)
        return cls._of(drv, outputs)

    # ── the wire ───────────────────────────────────────────────────

    @classmethod
    def from_wire(cls, value: str, ctx: ReadContext) -> DerivedPath:
        """``WorkerProto::Serialise<DerivedPath>::read``: ``parseLegacy``, with the daemon's experimental features."""
        return cls._of(*_parse(value, "!", ctx.experimental_features))

    @classmethod
    def unchecked(cls, value: str) -> DerivedPath:
        return cls(value)

    @classmethod
    def max_wire_length(cls) -> int | None:
        """No limit: ``WorkerProto::Serialise<DerivedPath>::read`` reads the string whole."""
        return None

    def to_wire(self) -> str:
        return str(self)

    @classmethod
    def __get_pydantic_core_schema__(cls, _source: Any, _handler: Any) -> CoreSchema:
        return wire_scalar_schema(cls)

    # ── accessors ──────────────────────────────────────────────────

    def base_store_path(self) -> StorePath:
        """The root store path: the path of an opaque one, the first derivation of a built one."""
        return self.drv.path

    @property
    def drv_path(self) -> str:
        """:meth:`base_store_path` as a whole path."""
        return str(self.drv.path)

    @property
    def chain(self) -> tuple[str, ...]:
        """The intermediate output names, from the root derivation outwards. Empty unless nested."""
        return self.drv.outputs

    @property
    def is_opaque(self) -> bool:
        return self.outputs is None

    @property
    def is_nested(self) -> bool:
        """Whether a build produces the ``.drv`` to build next (dynamic derivations)."""
        return bool(self.drv.outputs)

    @property
    def output_names(self) -> set[str]:
        """The names wanted: none for an opaque path, ``{"*"}`` for every output."""
        if self.outputs is None:
            return set()
        if isinstance(self.outputs, OutputsAll):
            return {"*"}
        return set(self.outputs.names)

    # ── chain walking (build-goal decomposition) ───────────────────

    @property
    def outer(self) -> DerivedPath:
        """One level less nested: the path whose build gives the next ``.drv``. ``self`` if not nested."""
        if not self.drv.outputs:
            return self
        chain = list(self.drv.outputs)
        last = chain.pop()
        return DerivedPath._of(
            SingleDerivedPath(path=self.drv.path, outputs=tuple(chain)), OutputsNames(frozenset({last}))
        )

    def wrap(self, result: StorePath) -> DerivedPath:
        """The next level, after :attr:`outer` built *result*: *result* with the outputs of this path."""
        return DerivedPath._of(SingleDerivedPath(path=result), self.outputs)

    # ── text ───────────────────────────────────────────────────────

    def _render(self, separator: str) -> str:
        if self.outputs is None:
            return str(self.drv.path)
        return separator.join((str(self.drv.path), *self.drv.outputs, self.outputs.to_string()))

    def to_string(self) -> str:
        """``DerivedPath::to_string``: the ``^`` form."""
        return self._render("^")

    def __str__(self) -> str:
        """``DerivedPath::to_string_legacy``: the ``!`` form of the wire.

        NIX-DEFECT (#23): ``SingleDerivedPath::Built::to_string_legacy`` (``derived-path.cc:31``) prints the inner
        derivation with ``^``, so Nix writes ``<drv>^out!lib!*`` for a path nested two deep, and its own ``parseLegacy``
        refuses that. pynixd writes ``!`` throughout, which ``parseLegacy`` reads. Lillecarl/nix#442.
        """
        return self._render("!")

    def __format__(self, format_spec: str) -> str:
        return format(str(self), format_spec)

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, DerivedPath):
            return NotImplemented
        return (self.drv.path, self.drv.outputs, self.outputs) == (other.drv.path, other.drv.outputs, other.outputs)

    def __hash__(self) -> int:
        return hash((self.drv.path, self.drv.outputs, self.outputs))

    def __repr__(self) -> str:
        return f"DerivedPath({str(self)!r})"


def _store_path(text: str) -> StorePath:
    """``DerivedPath::Opaque::parse``: ``parseStorePath``, which refuses what is no path of this store."""
    return StorePath.in_store(text, store_dir())


def _parse(
    text: str, separator: str, features: frozenset[str] | None = None
) -> tuple[SingleDerivedPath, OutputsSpec | None]:
    """``DerivedPath::parseWith`` (``derived-path.cc``).

    A text with no separator is opaque, and a ``.drv`` name changes nothing. Nix answers
    ``DerivedPath::Opaque`` for one, in both forms. The rule that reads a bare ``.drv`` as every output belongs to
    the command line and to ``StorePathWithOutputs::toDerivedPath``, which the wire stopped using at protocol
    1.30; reading it here built the derivation of ``builtins.unsafeDiscardOutputDependency drvPath``, where
    ``nix-daemon`` answers the path itself (``build.sh:91``).

    The derivation is parsed before the outputs: ``parseWithSingle`` is an argument of ``Built::parse``
    (``derived-path.cc:158``), so a text bad in both is refused for its store path.

    A nested path needs ``dynamic-derivations`` when *features* is given: ``drvRequireExperiment``
    (``derived-path.cc:79``) runs at the first nested level, after the store path and before the outputs.
    """
    head, found, last = text.rpartition(separator)
    if not found:
        return SingleDerivedPath(path=_store_path(text)), None
    root, *chain = head.split(separator)
    path = _store_path(root)
    if chain:
        require(features, "dynamic-derivations", f"building output '{chain[0]}' of '{path.name}'")
    drv = SingleDerivedPath(path=path, outputs=tuple(chain))
    return drv, parse_outputs_spec(last)
