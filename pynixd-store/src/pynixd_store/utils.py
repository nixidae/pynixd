"""Shared utility functions."""

from __future__ import annotations

import hashlib
import os

from nix_daemon_protocol.hash import (
    NIX32_CHARS as NIX32_CHARS,
    decode_base64 as decode_base64,
    nix32_encode as nix32_encode,
)

MTIME_STORE = 1
"""`mtimeStore`, `posix-fs-canonicalise.cc:13`."""


def nix32_decode(text: str) -> bytes:
    """The bytes `nix32_encode` wrote: `Hash::parse` of the Nix32 form."""
    size = len(text) * 5 // 8
    out = bytearray(size)
    for n, char in enumerate(reversed(text)):
        digit = NIX32_CHARS.index(char)
        i, j = divmod(n * 5, 8)
        out[i] |= (digit << j) & 0xFF
        carry = digit >> (8 - j)
        if i + 1 < size:
            out[i + 1] |= carry
        elif carry:
            raise ValueError(f"invalid nix32 hash {text!r}")
    return bytes(out)


def compress_hash(data: bytes, new_size: int) -> bytes:
    """XOR-fold a hash digest into *new_size* bytes.

    Matches Nix's ``hash::compressHash`` (used by ``Store::makeStorePath``).
    """
    if len(data) == new_size:
        return data
    assert len(data) > new_size
    result = bytearray(data[:new_size])
    for i in range(new_size, len(data)):
        result[i % new_size] ^= data[i]
    return bytes(result)


def random_nix32_hash() -> str:
    """Generate a random 32-char nix base32 hash for probe derivations."""
    return nix32_encode(hashlib.sha256(os.urandom(32)).digest())[:32]
