"""Signing keys against `src/libutil-tests/crypto/secret-key.cc` (nixidae/nixidae#1693)."""

from __future__ import annotations

import base64

from pynixd_store.signing import PublicKey, SecretKey
from tests._conftest.nix_golden import unaccounted

SOURCE = "libutil-tests/crypto/secret-key.cc"

PORTED = {"secret_key.signAndVerify", "secret_key.rfc8032TestVector"}

NOT_PORTED: dict[str, str] = {}

DATA: dict[str, str | None] = {}


def test_every_case_is_ported_or_has_a_reason() -> None:
    missing, stale = unaccounted(SOURCE, PORTED, NOT_PORTED)
    assert missing == []
    assert stale == [], "an entry names no case of the pinned Nix"


def public(key: SecretKey) -> PublicKey:
    return PublicKey.parse(f"{key.name}:{base64.b64encode(key.public_key_bytes).decode()}")


def test_sign_and_verify() -> None:
    key = SecretKey.generate("test-key-1")
    assert key.sign(b"hello world") == key.sign(b"hello world")
    assert key.sign_fingerprint("hello world").startswith("test-key-1:")
    assert public(key).verify(b"hello world", key.sign(b"hello world"))
    assert not public(key).verify(b"goodbye world", key.sign(b"hello world"))

    again = SecretKey.from_string(key.to_string())
    assert (again.name, again.key) == (key.name, key.key)
    pk = public(key)
    assert PublicKey.parse(f"{pk.name}:{base64.b64encode(pk.key).decode()}") == pk


def test_rfc8032_vector() -> None:
    """RFC 8032, section 7.1, TEST SHA(abc)."""
    seed = bytes.fromhex("833fe62409237b9d62ec77587520911e9a759cec1d19755b7da901b96dca3d42")
    pub = bytes.fromhex("ec172b93ad5e563bf4932c70e1245034c35467ef2efd4d64ebf819683467e2bf")
    message = bytes.fromhex(
        "ddaf35a193617abacc417349ae20413112e6fa4e89a97ea20a9eeee64b55d39a2192992a274fc1a836ba3c23a3feebbd"
        "454d4423643ce80e2a9ac94fa54ca49f"
    )
    expected = bytes.fromhex(
        "dc2a4459e7369633a52b1bf277839a00201009a3efbf3ecb69bea2186c26b58909351fc9ac90b3ecfdfbc7c66431e030"
        "3dca179c138ac17ad9bef1177331a704"
    )

    key = SecretKey.from_string("test:" + base64.b64encode(seed + pub).decode())

    assert key.name == "test"
    assert key.sign(message) == expected
    assert key.public_key_bytes == pub
    assert public(key).verify(message, expected)
