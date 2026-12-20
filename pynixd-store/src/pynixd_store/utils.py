"""Shared utility functions."""

from __future__ import annotations

import hashlib
import os

from nix_daemon_protocol.hash import (
    NIX32_CHARS as NIX32_CHARS,
    decode_base64 as decode_base64,
    nix32_encode as nix32_encode,
)
from nix_daemon_protocol.store_dir_config import compress_hash as compress_hash

MTIME_STORE = 1
"""``mtimeStore``, ``posix-fs-canonicalise.cc:13``."""


_NIX32_DIGITS = {char: digit for digit, char in enumerate(NIX32_CHARS)}


def nix32_decode(text: str) -> bytes:
    """The bytes :func:`nix32_encode` wrote: ``Hash::parse`` of the Nix32 form.

    One integer, as :func:`nix32_encode` builds it: 3.4 us for a SHA-256, where a byte walk took 14 us. The collector
    decodes one per ``.links`` entry it frees.
    """
    value = 0
    try:
        for char in text:
            value = value << 5 | _NIX32_DIGITS[char]
        return value.to_bytes(len(text) * 5 // 8, "little")
    except (KeyError, OverflowError) as error:
        raise ValueError(f"invalid nix32 hash {text!r}") from error


def random_nix32_hash() -> str:
    """Generate a random 32-char nix base32 hash for probe derivations."""
    return nix32_encode(hashlib.sha256(os.urandom(32)).digest())[:32]
