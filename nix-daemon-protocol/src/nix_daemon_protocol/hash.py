"""Hashes as Nix reads and writes them: ``hash.cc``, ``base-n.cc`` and ``base-nix-32.cc``.

:mod:`nix_daemon_protocol` reads a NAR hash and a signature off the wire as Nix does, so the parsers live here and not
in :mod:`pynixd_store`, which re-exports them.
"""

from __future__ import annotations

import base64
import re

from .experimental_features import require
from .hintfmt import magenta

NIX32_CHARS = "0123456789abcdfghijklmnpqrsvwxyz"
HASH_SIZES = {"blake3": 32, "md5": 16, "sha1": 20, "sha256": 32, "sha512": 64}
_NIX32_DIGITS = {char: digit for digit, char in enumerate(NIX32_CHARS)}


def nix32_encode(data: bytes) -> str:
    """Encode bytes to Nix's base-32 format.

    Nix uses a custom base-32 encoding (5 bits per character, LSB first)
    with the alphabet ``0123456789abcdfghijklmnpqrsvwxyz``.
    """
    if not data:
        return ""
    # Digit n is bits 5n..5n+4 of the little-endian number, most significant first: one integer, not a byte walk.
    value = int.from_bytes(data, "little")
    return "".join(NIX32_CHARS[(value >> (5 * n)) & 0x1F] for n in range((len(data) * 8 - 1) // 5, -1, -1))


_NOT_BASE64 = re.compile(r"[^A-Za-z0-9+/]")


def decode_base64(text: str) -> bytes:
    """``base64::decode`` at ``base-n.cc:73``: stops at the first ``=``, skips newlines, refuses anything else.

    :func:`b64decode` alone does not do it: without ``validate`` it drops every character outside the alphabet, so it
    accepts what Nix refuses; with it, it refuses a missing ``=`` and text after the padding, which Nix accepts.

    NIX-DEFECT (#23): ``base-n.cc:101`` names the bad character with ``%c`` in a ``HintFmt``, which colours the argument,
    so boost keeps the first byte of the colour code and Nix names ``\\x1b``. pynixd names the character.
    Lillecarl/nix#441.
    """
    digits = text.partition("=")[0].replace("\n", "")
    if bad := _NOT_BASE64.search(digits):
        raise ValueError(f"invalid character in Base64 string: '{magenta(bad[0])}'")
    # Nix drops a last digit that completes no byte; `b64decode` refuses it.
    if len(digits) % 4 == 1:
        digits = digits[:-1]
    return base64.b64decode(digits + "=" * (-len(digits) % 4), validate=True)


_HEX = frozenset("0123456789abcdefABCDEF")


def parse_hash_algo(name: str, features: frozenset[str] | None = None) -> str:
    """``parseHashAlgo`` (``hash.cc:472``). BLAKE3 needs ``blake3-hashes``, checked when *features* is given.

    The wire's readers give it, as Nix checks it there. pynixd's own readers, of a narinfo or its database, read
    BLAKE3 without the feature.
    """
    if name == "blake3":
        require(features, "blake3-hashes")
    if name not in HASH_SIZES:
        raise ValueError(
            f"unknown hash algorithm '{magenta(name)}', expect 'blake3', 'md5', 'sha1', 'sha256', or 'sha512'"
        )
    return name


def _decode_nix32(text: str) -> bytes:
    """``BaseNix32::decode`` (``base-nix-32.cc:42``): a carry past the last byte adds a byte, which the length check of
    ``parseLowLevel`` then refuses."""
    value = 0
    for n, char in enumerate(reversed(text)):
        digit = _NIX32_DIGITS.get(char)
        if digit is None:
            raise ValueError(f"invalid character in Nix32 (Nix's Base32 variation) string: '{char}'")
        value |= digit << (5 * n)
    if not text:
        return b""
    # A byte for each character's lowest bit, and one more when the last character's bits carry past them.
    size = (len(text) - 1) * 5 // 8 + 1
    return value.to_bytes(size + (value >> (8 * size) > 0), "little")


def _decode_base16(text: str) -> bytes:
    """``base16::decode`` (``base-n.cc:24``). Not :meth:`bytes.fromhex`: it skips whitespace, and Nix refuses it."""
    if bad := next((char for char in text if char not in _HEX), None):
        raise ValueError(f"invalid character in Base16 string: '{bad}'")
    return bytes.fromhex(text)


_DECODERS = {"base16": _decode_base16, "nix32": _decode_nix32, "Base64": decode_base64, "SRI": decode_base64}


def _parse_low_level(rest: str, algo: str, encoding: str) -> bytes:
    """``parseLowLevel`` (``hash.cc:149``).

    NIX-DEFECT (#23): ``parseLowLevel`` catches the decoder's error, adds a trace and does not rethrow, so a bad
    character reports an empty digest: ``length 0 != expected length 32``. pynixd copies the message, so a client
    reads what Nix writes. Lillecarl/nix#439.
    """
    try:
        digest = _DECODERS[encoding](rest)
    except ValueError:
        digest = b""
    if len(digest) != HASH_SIZES[algo]:
        raise ValueError(
            f"invalid {encoding} hash '{magenta(rest)}', length {magenta(len(digest))} != "
            f"expected length {magenta(HASH_SIZES[algo])}"
        )
    return digest


def _base_from_size(rest: str, algo: str) -> str:
    """``baseFromSize`` (``hash.cc:127``), by the length in bytes, as C++ counts it."""
    size, length = HASH_SIZES[algo], len(rest.encode(errors="surrogateescape"))
    for encoding, encoded in (
        ("base16", 2 * size),
        ("nix32", (size * 8 - 1) // 5 + 1),
        ("Base64", 4 * ((size + 2) // 3)),
    ):
        if length == encoded:
            return encoding
    raise ValueError(f"hash '{magenta(rest)}' has wrong length for hash algorithm '{magenta(algo)}'")


def parse_digest(text: str, algo: str) -> bytes:
    """``Hash::parseNonSRIUnprefixed`` (``hash.cc:264``): Base16, Nix32 or Base64, told apart by length."""
    return _parse_low_level(text, parse_hash_algo(algo), _base_from_size(text, parse_hash_algo(algo)))


def parse_any(text: str, algo: str | None = None, *, features: frozenset[str] | None = None) -> tuple[str, bytes]:
    """``Hash::parseAny`` (``hash.cc:244``): the algorithm and the digest.

    An ``<algo>:`` prefix, or an ``<algo>-`` one for SRI, names the algorithm; *algo* names it otherwise, and must agree
    with a prefix.
    """
    prefix, colon, rest = text.partition(":")
    sri = False
    if not colon:
        prefix, dash, rest = text.partition("-")
        sri = bool(dash)
    parsed = parse_hash_algo(prefix, features) if colon or sri else None
    if not (colon or sri):
        rest = text
    if parsed is None and algo is None:
        raise ValueError(
            f"hash '{magenta(text)}' does not include a type, nor is the type otherwise known from context"
        )
    if parsed is not None and algo is not None and parsed != algo:
        raise ValueError(f"hash '{magenta(text)}' should have type '{magenta(algo)}'")
    resolved = parsed or parse_hash_algo(algo or "", features)
    encoding = "SRI" if sri else _base_from_size(rest, resolved)
    return resolved, _parse_low_level(rest, resolved, encoding)


def parse_any_prefixed(text: str) -> tuple[str, bytes]:
    """``Hash::parseAnyPrefixed`` (``hash.cc:225``): ``Hash::parseAny`` with the algorithm named by the text alone."""
    if ":" not in text and "-" not in text:
        raise ValueError(f"hash '{magenta(text)}' does not include a type")
    return parse_any(text)


def parse_any_sha256(text: str) -> bytes:
    """``Hash::parseAny(text, SHA256)``: the forms a NAR hash takes on the wire.

    Base16 from a daemon, Nix32 from a narinfo, Base64, each with or without
    ``sha256:``, or SRI. :exc:`ValueError` for anything else.
    """
    return parse_any(text, "sha256")[1]
