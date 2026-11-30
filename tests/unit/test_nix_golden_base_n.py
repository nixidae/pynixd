"""Base64 against `src/libutil-tests/base-n.cc` (nixidae/nixidae#1693).

`base64::decode` is `decode_base64`: it stops at the first `=` and refuses a character outside the alphabet. Every
Base64 that pynixd reads in Nix's place goes through it: keys, signatures, and hashes in Base64 and SRI. pynixd
encodes with `base64.b64encode`, which pads as `base64::encode` does.
"""

from __future__ import annotations

import base64

import pytest

from pynixd_store.content_address import parse_any_sha256
from pynixd_store.utils import decode_base64
from tests._conftest.nix_golden import unaccounted

SOURCE = "libutil-tests/base-n.cc"

PORTED = {
    "base64Encode.emptyString",
    "base64Encode.encodesAString",
    "base64Encode.encodeAndDecode",
    "base64Encode.encodeAndDecodeNonPrintable",
    "base64Decode.emptyString",
    "base64Decode.decodeAString",
    "base64Decode.decodeThrowsOnInvalidChar",
    "Base64TrailParseTest.AcceptsVariousSha512Paddings",
}

NOT_PORTED: dict[str, str] = {}

DATA: dict[str, str | None] = {}

QED = "quod erat demonstrandum"
QED64 = "cXVvZCBlcmF0IGRlbW9uc3RyYW5kdW0="


def test_every_case_is_ported_or_has_a_reason() -> None:
    missing, stale = unaccounted(SOURCE, PORTED, NOT_PORTED)
    assert missing == []
    assert stale == [], "an entry names no case of the pinned Nix"


def test_encode() -> None:
    assert base64.b64encode(b"").decode() == ""
    assert base64.b64encode(QED.encode()).decode() == QED64


def test_decode() -> None:
    assert decode_base64("") == b""
    assert decode_base64(QED64) == QED.encode()
    assert decode_base64("aGkAB") == b"hi\0", "a last digit that completes no byte is dropped, as Nix drops it"


def test_encode_and_decode_round_trip() -> None:
    every = bytes(range(255, 0, -1))
    assert decode_base64(base64.b64encode(every).decode()) == every
    assert decode_base64(base64.b64encode(QED.encode()).decode()) == QED.encode()


def test_an_invalid_character_is_refused() -> None:
    with pytest.raises(ValueError, match="invalid character in Base64 string"):
        decode_base64("cXVvZCBlcm_0IGRlbW9uc3RyYW5kdW0=")


SHA512 = bytes.fromhex(
    "ee0f754c1bd8a18428ad14eaa3ead80ff8b96275af5012e7a8384f1f10490da056eec9ae3cc791a7a13a24e16e54df5bccdd109c7d53a1"
    "4534bbd7360a300b11"
)
SHA512_64 = "7g91TBvYoYQorRTqo+rYD/i5YnWvUBLnqDhPHxBJDaBW7smuPMeRp6E6JOFuVN9bzN0QnH1ToUU0u9c2CjALEQ"
PADDINGS = ["", "=", "==", "===", "== cheesecake"]


@pytest.mark.parametrize("padding", PADDINGS)
def test_any_padding_and_trailing_text_decode(padding: str) -> None:
    """Nix keeps this for compatibility: "Nix's Base64 implementation has historically accepted trailing garbage"."""
    assert decode_base64(SHA512_64 + padding) == SHA512


SHA256_64 = "8OTC92xYkW7CWPJGhRvqCR0U1CR6L8PhhpRGGxgW4Ts"


@pytest.mark.parametrize("padding", PADDINGS)
def test_an_sri_nar_hash_takes_any_padding(padding: str) -> None:
    """`Hash::parseSRI` decodes with `base64::decode` (`hash.cc:180`), so a NAR hash takes the same forms."""
    assert parse_any_sha256(f"sha256-{SHA256_64}{padding}") == base64.b64decode(SHA256_64 + "=")


def test_an_sri_nar_hash_of_the_wrong_size_is_refused() -> None:
    """`parseLowLevel` checks the size (`hash.cc:162`)."""
    with pytest.raises(ValueError, match="invalid SRI hash"):
        parse_any_sha256("sha256-AAAA")
