"""Hashes that pynixd read otherwise than Nix 2.35, each found by `tests/client/test_parse_hash.py`.

The comparison there runs Nix's `Hash::parseAny` through huggorm. These cases hold each fix without huggorm.
"""

from __future__ import annotations

import re

import pytest

from pynixd_store.content_address import parse_any, parse_any_sha256

_ANSI = re.compile(r"\x1b\[[0-9;]*m")
NIX32 = "1b8m03r63zqhnjf7l5wnldhh7c134ap5vpj0850ymkq1iyzicy5s"


def refusal(text: str, algo: str | None = "sha256") -> str:
    with pytest.raises(ValueError, match=r".") as caught:
        parse_any(text, algo)
    return _ANSI.sub("", str(caught.value))


def test_a_prefix_that_names_another_algorithm() -> None:
    """`hash.cc:257`: the prefix and the context must agree."""
    assert refusal(f"sha1:{NIX32}") == f"hash 'sha1:{NIX32}' should have type 'sha256'"


def test_an_unknown_algorithm_before_a_dash() -> None:
    """`hash.cc:202`: a `-` makes the text SRI, so the part before it is an algorithm."""
    assert refusal("foo-bar") == "unknown hash algorithm 'foo', expect 'blake3', 'md5', 'sha1', 'sha256', or 'sha512'"


@pytest.mark.parametrize(
    ("text", "encoding", "size"),
    [("e" * 52, "nix32", 0), ("0" * 62 + " 0", "base16", 0), ("z" * 63 + "a", "base16", 0)],
)
def test_a_bad_character_reports_an_empty_digest(text: str, encoding: str, size: int) -> None:
    """A defect of Nix: `parseLowLevel` (`hash.cc:157`) swallows the decoder's error (Lillecarl/nix#439), and
    pynixd copies the message. `bytes.fromhex` would skip the space."""
    assert refusal(text) == f"invalid {encoding} hash '{text}', length {size} != expected length 32"


def test_a_nix32_carry_past_the_last_byte_adds_one() -> None:
    """`base-nix-32.cc:66`: the top digit's high bits go to a 33rd byte, and the length check refuses it."""
    text = "z" + NIX32[1:]
    assert refusal(text) == f"invalid nix32 hash '{text}', length 33 != expected length 32"


def test_the_length_is_counted_in_bytes() -> None:
    """`baseFromSize` (`hash.cc:127`) reads the UTF-8 length, so one `é` in 51 characters makes a Nix32 length."""
    text = "é" + NIX32[2:]
    assert refusal(text) == f"invalid nix32 hash '{text}', length 0 != expected length 32"


def test_a_good_hash_in_every_form() -> None:
    digest = parse_any_sha256(NIX32)
    assert parse_any(f"sha256:{digest.hex()}") == ("sha256", digest)
    assert parse_any(NIX32, "sha256") == ("sha256", digest)
