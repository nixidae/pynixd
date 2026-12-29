"""Hashing and hash parsing against `src/libutil-tests/hash.cc` (nixidae/nixidae#1693).

`hashString` is `new_hash`, `Hash::parseNonSRIUnprefixed` is `parse_digest`, `Hash::parseAny` of a NAR hash is
`parse_any_sha256`, and the SRI form a hash renders to JSON is `_sri`.
"""

from __future__ import annotations

import json
from typing import TYPE_CHECKING

import pytest

from pynixd_store.builder.outputs import _sri
from pynixd_store.content_address import new_hash, parse_any_sha256, parse_digest
from tests._conftest.nix_golden import unaccounted, unit_test_data

if TYPE_CHECKING:
    from collections.abc import Callable

SOURCE = "libutil-tests/hash.cc"

NOT_PORTED: dict[str, str] = {
    "hashParseExplicitFormatUnprefixed.testKnownSHA256Hashes1_wrongBase": (
        "pynixd has no parse with an explicit format: `parse_digest` picks the base by length, as "
        "`parseNonSRIUnprefixed` does, so a Base16 digest is never read as Nix32"
    ),
    "hashFormat.testRoundTripPrintParse": "the names of hash formats serve `nix hash`, which runs in the client",
    "hashFormat.testParseHashFormatOptException": "the names of hash formats serve `nix hash`, which runs in the client",
    "BLAKE3HashTest.comparisonWorks": (
        "a comparison of two `Hash` objects; pynixd has none: it compares digests of one algorithm, as bytes or text"
    ),
    "BLAKE3HashJsonTest.from_json": "pynixd reads an SRI hash only as a SHA-256 NAR hash (`parse_any_sha256`)",
}

DATA: dict[str, str | None] = {"hash/blake3.json": None, "hash/sha256.json": None, "hash/sha512.json": None}

HAND_PORTED: set[str] = set()


def ports[F](*keys: str) -> Callable[[F], F]:
    def mark(test: F) -> F:
        HAND_PORTED.update(keys)
        return test

    return mark


def test_every_case_is_ported_or_has_a_reason() -> None:
    missing, stale = unaccounted(SOURCE, HAND_PORTED, NOT_PORTED)
    assert missing == []
    assert stale == [], "an entry names no case of the pinned Nix"


ABC448 = "abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq"
ABC896 = (
    "abcdefghbcdefghicdefghijdefghijkefghijklfghijklmghijklmnhijklmnoijklmnopjklmnopqklmnopqrlmnopqrsmnopqrstnopqrstu"
)


@ports(
    "BLAKE3HashTest.testKnownBLAKE3Hashes1",
    "BLAKE3HashTest.testKnownBLAKE3Hashes2",
    "BLAKE3HashTest.testKnownBLAKE3Hashes3",
    "hashString.testKnownMD5Hashes1",
    "hashString.testKnownMD5Hashes2",
    "hashString.testKnownSHA1Hashes1",
    "hashString.testKnownSHA1Hashes2",
    "hashString.testKnownSHA256Hashes1",
    "hashString.testKnownSHA256Hashes2",
    "hashString.testKnownSHA512Hashes1",
    "hashString.testKnownSHA512Hashes2",
)
@pytest.mark.parametrize(
    ("algo", "text", "digest"),
    [
        ("blake3", "abc", "6437b3ac38465133ffb63b75273a8db548c558465d79db03fd359c6cd5bd9d85"),
        ("blake3", ABC448, "c19012cc2aaf0dc3d8e5c45a1b79114d2df42abb2a410bf54be09e891af06ff8"),
        ("blake3", "IETF", "83a2de1ee6f4e6ab686889248f4ec0cf4cc5709446a682ffd1cbb4d6165181e2"),
        ("md5", "", "d41d8cd98f00b204e9800998ecf8427e"),
        ("md5", "abc", "900150983cd24fb0d6963f7d28e17f72"),
        ("sha1", "abc", "a9993e364706816aba3e25717850c26c9cd0d89d"),
        ("sha1", ABC448, "84983e441c3bd26ebaae4aa1f95129e5e54670f1"),
        ("sha256", "abc", "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"),
        ("sha256", ABC448, "248d6a61d20638b8e5c026930c3e6039a33ce45964ff2167f6ecedd419db06c1"),
        (
            "sha512",
            "abc",
            "ddaf35a193617abacc417349ae20413112e6fa4e89a97ea20a9eeee64b55d39a2192992a274fc1a836ba3c23a3feebbd"
            "454d4423643ce80e2a9ac94fa54ca49f",
        ),
        (
            "sha512",
            ABC896,
            "8e959b75dae313da8cf4f72814fc143f8f7779c6eb9f7fa17299aeadb6889018501d289e4900f7e4331b99dec4b5433a"
            "c7d329eeb6dd26545e96e55b874be909",
        ),
    ],
    ids=lambda value: value if value in {"blake3", "md5", "sha1", "sha256", "sha512"} else "",
)
def test_a_known_hash(algo: str, text: str, digest: str) -> None:
    hasher = new_hash(algo)
    hasher.update(text.encode())
    assert hasher.digest().hex() == digest


SHA256_ABC = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"


@ports("hashParseExplicitFormatUnprefixed.testKnownSHA256Hashes1_correct")
def test_a_base16_digest_parses() -> None:
    hasher = new_hash("sha256")
    hasher.update(b"abc")
    assert parse_digest(SHA256_ABC, "sha256") == hasher.digest()


@ports("hashParseExplicitFormatUnprefixed.testKnownSHA256Hashes1_wrongAlgo")
def test_a_digest_of_another_algorithm_is_refused() -> None:
    with pytest.raises(ValueError, match="has wrong length for hash algorithm"):
        parse_digest(SHA256_ABC, "sha1")


def asdf(algo: str) -> bytes:
    hasher = new_hash(algo)
    hasher.update(b"asdf")
    return hasher.digest()


def golden(stem: str) -> str:
    text: str = json.loads((unit_test_data(SOURCE) / "hash" / f"{stem}.json").read_text())
    return text


@ports("HashJsonTest.to_json", "BLAKE3HashJsonTest.to_json")
@pytest.mark.parametrize(
    ("stem", "algo"),
    # The `sha512` case of Nix holds a SHA-256 hash: `hash.cc` hashes it with `HashAlgorithm::SHA256`.
    [("sha256", "sha256"), ("sha512", "sha256"), ("blake3", "blake3")],
)
def test_a_hash_renders_as_its_golden_sri(stem: str, algo: str) -> None:
    assert _sri(algo, asdf(algo)) == golden(stem)


@ports("HashJsonTest.from_json")
@pytest.mark.parametrize("stem", ["sha256", "sha512"])
def test_a_golden_sri_parses(stem: str) -> None:
    assert parse_any_sha256(golden(stem)) == asdf("sha256")
