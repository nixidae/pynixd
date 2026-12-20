"""The shapes of derivation a client sends a remote builder, each with text its output holds."""

from __future__ import annotations

import base64
import hashlib
from enum import StrEnum

_FOD_TEXT = "fixed\n"
_FOD_HASH = "sha256-" + base64.b64encode(hashlib.sha256(_FOD_TEXT.encode()).digest()).decode()


class Shape(StrEnum):
    FIXED = "fixed-output"
    STRUCTURED = "structured-attrs"
    FLOATING = "floating-ca"


_ATTRS: dict[Shape, tuple[str, str]] = {
    Shape.FIXED: (
        f'outputHashMode = "flat"; outputHashAlgo = "sha256"; outputHash = "{_FOD_HASH}";'
        ' args = [ "-c" "echo fixed > $out" ];',
        _FOD_TEXT,
    ),
    # Busybox `sh` reads no `declare`: the builder copies the attributes' JSON file out.
    Shape.STRUCTURED: (
        '__structuredAttrs = true; greeting = "hello"; args = [ "-c" \'\'while IFS= read -r l || [ -n "$l" ];'
        ' do printf \'%s\\n\' "$l"; done < "$NIX_ATTRS_JSON_FILE" > ${builtins.placeholder "out"}\'\' ];',
        '"greeting":"hello"',
    ),
    Shape.FLOATING: (
        '__contentAddressed = true; outputHashMode = "recursive"; outputHashAlgo = "sha256";'
        ' args = [ "-c" "echo floating > $out" ];',
        "floating\n",
    ),
}


def expression(shape: Shape, name: str, *, builder: str = '"/bin/sh"', extra: str = "") -> str:
    """A derivation of *shape* named *name*. *builder* is a Nix expression for a POSIX shell, *extra* more attributes."""
    attrs, _said = _ATTRS[shape]
    return f'derivation {{ name = "{name}"; system = builtins.currentSystem; builder = {builder}; {attrs} {extra} }}'


def said(shape: Shape) -> str:
    """Text the output of *shape* holds."""
    return _ATTRS[shape][1].strip()
