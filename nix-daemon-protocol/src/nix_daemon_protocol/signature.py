"""Signature — a Nix cryptographic signature as a canonical wire scalar."""

from __future__ import annotations

from base64 import b64encode
from typing import TYPE_CHECKING, Self

from .hash import decode_base64
from .hintfmt import magenta
from .wire_scalar import WireScalar

if TYPE_CHECKING:
    from .context import ReadContext


class Signature(WireScalar):
    """A Nix signature — "name:signature" on the wire."""

    def __new__(
        cls,
        value: str = "",
        *,
        name: str | None = None,
        signature: str | None = None,
    ) -> Signature:
        if name is not None or signature is not None:
            composed = f"{name or ''}:{signature or ''}"
            if value and value != composed:
                raise ValueError("Signature value and name/signature disagree")
            value = composed
        return super().__new__(cls, value)

    @classmethod
    def from_wire(cls, value: str, ctx: ReadContext) -> Self:  # noqa: ARG003 -- `Signature::parse` reads no config
        """``CommonProto::Serialise<Signature>::read`` (``common-protocol.cc:103``): ``Signature::parse``.

        The value is Nix's own rendering of what it read, and :exc:`ValueError` in Nix's words refuses anything else.
        """
        return cls(parse_signature(value))

    @classmethod
    def from_str(cls, data: str) -> dict[str, str]:
        parts = data.split(":", 1)
        return {"name": parts[0], "signature": parts[1] if len(parts) > 1 else ""}

    @property
    def name(self) -> str:
        """The signing key name before the first colon."""
        return self.partition(":")[0]

    @property
    def signature(self) -> str:
        """The encoded signature after the first colon."""
        return self.partition(":")[2]

    def to_str(self) -> str:
        """Compatibility spelling for the canonical string value."""
        return self


def check_key_name(name: str) -> None:
    """``key_name::validate`` of Nix master (``named-key.cc:32``): :exc:`ValueError` for a name that Nix refuses.

    NIX-DEFECT (#23): Nix up to 2.36 takes any name (``local-keys.cc:21``), and then writes the signatures of a path
    with a space between them, and those of a ``.narinfo`` with a line each. A name with a space or a line feed is
    then read back as something else. pynixd refuses it as master does.
    """
    if not name or any(char == ":" or char <= " " or char == "\x7f" for char in name):
        raise ValueError(
            f"invalid key name '{magenta(name)}': it must be non-empty, without ':', spaces, or other control characters"
        )


def parse_colon_base64(text: str, kind: str) -> tuple[str, bytes]:
    """``parseColonBase64`` of Nix master (``named-key.cc:47``), in its words. Nix up to 2.36 says only that *kind* is corrupt."""
    name, sep, data = text.partition(":")
    if not sep:
        raise ValueError(f"{kind} is missing a key name (expected `<key-name>:<Base64>`)")
    if not name:
        raise ValueError(f"{kind} has an empty key name")
    check_key_name(name)
    if not data:
        raise ValueError(f"{kind} with key name '{magenta(name)}' has no base64-encoded data after the ':'")
    raw = decode_base64(data)
    if not raw:
        raise ValueError(
            f"{kind} with key name '{magenta(name)}' has data after the ':' that, once base64 decoded, is empty"
        )
    return name, raw


def parse_signature(text: str) -> str:
    """``Signature::parse`` (``local-keys.cc:50``), printed again as ``Signature::to_string`` does: ``<key name>:<base64>``."""
    name, raw = parse_colon_base64(text, "signature")
    return f"{name}:{b64encode(raw).decode()}"
