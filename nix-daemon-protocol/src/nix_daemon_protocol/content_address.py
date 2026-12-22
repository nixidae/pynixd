"""ContentAddress — a content-addressed store path identifier.

Wire format: ``text:sha256:<hash>``, ``fixed:r:sha256:<hash>`` and the like, ``ContentAddress::render`` of Nix.
"""

from __future__ import annotations

from enum import StrEnum
from typing import TYPE_CHECKING, Self

from .experimental_features import require
from .hash import nix32_encode, parse_digest, parse_hash_algo
from .hintfmt import magenta
from .wire_scalar import WireScalar

if TYPE_CHECKING:
    from .context import ReadContext


class Method(StrEnum):
    """``ContentAddressMethod::Raw``, by the prefix ``makeFileIngestionPrefix`` gives it."""

    TEXT = "text:"
    FLAT = ""
    NAR = "r:"
    GIT = "git:"

    def render(self) -> str:
        """``ContentAddressMethod::render`` (``content-address.cc:25``)."""
        return {Method.TEXT: "text", Method.FLAT: "flat", Method.NAR: "nar", Method.GIT: "git"}[self]


def parse_method_prefix(whole: str, features: frozenset[str]) -> tuple[Method, str, str]:
    """``parseContentAddressMethodPrefix`` (``content-address.cc:154``): the method, the algorithm and what follows.

    :exc:`ValueError` in Nix's words, in Nix's order: the method ``git:`` needs ``git-hashing`` before the algorithm is read,
    and the algorithm ``blake3`` needs ``blake3-hashes`` before the hash is.
    """
    prefix, sep, rest = whole.partition(":")
    if not sep:
        raise ValueError(f"not a content address because it is not in the form '<prefix>:<rest>': {magenta(whole)}")
    if prefix == "text":
        method = Method.TEXT
    elif prefix == "fixed":
        method = next((m for m in (Method.NAR, Method.GIT) if rest.startswith(m)), Method.FLAT)
        if method is Method.GIT:
            require(features, "git-hashing")
        rest = rest.removeprefix(method)
    else:
        raise ValueError(
            f"content address prefix '{magenta(prefix)}' is unrecognized. Recogonized prefixes are 'text' or 'fixed'"
        )
    algo, sep, rest = rest.partition(":")
    if not sep:
        raise ValueError(f"content address hash must be in form '<algo>:<hash>', but found: {magenta(whole)}")
    return method, parse_hash_algo(algo, features), rest


def render(method: Method, algo: str, digest: bytes) -> str:
    """``ContentAddress::render`` (``content-address.cc:149``): the hash in Nix32."""
    head = "text:" if method is Method.TEXT else f"fixed:{method}"
    return f"{head}{algo}:{nix32_encode(digest)}"


class ContentAddress(WireScalar):
    """A content address, as ``ContentAddress::render`` writes it."""

    def __new__(cls, value: str = "", *, content_address: str | None = None) -> ContentAddress:
        if content_address is not None:
            if value and value != content_address:
                raise ValueError("ContentAddress value and content_address disagree")
            value = content_address
        return super().__new__(cls, value)

    @classmethod
    def from_wire(cls, value: str, ctx: ReadContext) -> Self:
        """``ContentAddress::parse`` (``content-address.cc:191``), as ``ContentAddress::parseOpt`` calls it off the wire.

        The value is Nix's rendering of what it read. An absent address is the empty string (``parseOpt``), which a
        path info's ``ca`` holds as itself.
        """
        if not value:
            return cls(value)
        method, algo, digest = parse_method_prefix(value, ctx.experimental_features)
        return cls(render(method, algo, parse_digest(digest, algo)))

    @property
    def value(self) -> str:
        """Compatibility spelling for the canonical string value."""
        return self
