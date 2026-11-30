"""Realisation signing against `src/libstore-tests/realisation.cc` (nixidae/nixidae#1693).

`UnkeyedRealisation::fingerprint` is `realisation_fingerprint`, the form pynixd signs for a store that keys its
realisations by derivation path. The JSON of the pinned Nix (`key`/`value`) is newer than the protocol pynixd
speaks: its realisations travel as 2.x's `id`/`outPath` JSON (`nix_daemon_protocol.realisation`).
"""

from __future__ import annotations

import base64
import json
from typing import TYPE_CHECKING

import nacl.signing
import pytest

from pynixd_store.signing import PublicKey, SecretKey, realisation_fingerprint
from tests._conftest.nix_golden import unaccounted, unit_test_data

if TYPE_CHECKING:
    from collections.abc import Callable

SOURCE = "libstore-tests/realisation.cc"

SKEW = (
    "the pinned Nix's realisation JSON (`key`/`value`) is newer than the protocol pynixd speaks (2.x's `id`/`outPath`)"
)

NOT_PORTED: dict[str, str] = {
    "RealisationJsonTest.from_json": SKEW,
    "RealisationJsonTest.to_json": SKEW,
    "RealisationTest.with_signature_from_json": SKEW,
    "UnkeyedRealisationJsonTest.from_json": SKEW,
    "UnkeyedRealisationJsonTest.to_json": SKEW,
}

DATA: dict[str, str | None] = {
    **{f"realisation/{stem}.json": SKEW for stem in ("simple", "with-signature", "with-signature-unstructured")},
    **{f"realisation/{stem}.json": SKEW for stem in ("unkeyed-simple", "unkeyed-with-signature")},
    **{f"realisation/{stem}-fingerprint.txt": None for stem in ("simple", "with-signature")},
    **{f"realisation/{stem}-sig.json": None for stem in ("simple", "with-signature")},
}

HAND_PORTED: set[str] = set()

DRV = "g1w7hy3qg1w7hy3qg1w7hy3qg1w7hy3q-bar.drv"
TEST_KEY = SecretKey.from_string(
    "test-key:tU7tTvLcScf8pmz/eTV0BEtLmRsPpZfKaRcd0nCN+pysBZPHSeg61/u2oc7mIOewfuAY1V1BiX32homTaDJ2Jw=="
)
CASES = {"simple": "g1w7hy3qg1w7hy3qg1w7hy3qg1w7hy3q-foo", "with-signature": "g1w7hy3qg1w7hy3qg1w7hy3qg1w7hy3q-foo.drv"}
"""`RealisationSigning` (`realisation.cc:234`): each realisation's output path. Signatures are not in the fingerprint."""


def ports[F](*keys: str) -> Callable[[F], F]:
    def mark(test: F) -> F:
        HAND_PORTED.update(f"RealisationSigningTest.{key}" for key in keys)
        return test

    return mark


def golden(name: str) -> str:
    return (unit_test_data(SOURCE) / "realisation" / name).read_text("utf-8")


def public(key: SecretKey) -> PublicKey:
    return PublicKey.parse(key.public_key_string())


def test_every_case_is_ported_or_has_a_reason() -> None:
    missing, stale = unaccounted(SOURCE, HAND_PORTED, NOT_PORTED)
    assert missing == []
    assert stale == [], "an entry names no case of the pinned Nix"


@ports("fingerprint")
@pytest.mark.parametrize(("name", "out"), CASES.items())
def test_the_fingerprint_is_nixs(name: str, out: str) -> None:
    assert realisation_fingerprint(DRV, "foo", out) == golden(f"{name}-fingerprint.txt")


@ports("sign")
@pytest.mark.parametrize(("name", "out"), CASES.items())
def test_the_signature_is_nixs(name: str, out: str) -> None:
    expected = json.loads(golden(f"{name}-sig.json"))
    assert (
        TEST_KEY.sign_fingerprint(realisation_fingerprint(DRV, "foo", out))
        == f"{expected['keyName']}:{expected['sig']}"
    )


@ports("verify")
@pytest.mark.parametrize(("name", "out"), CASES.items())
def test_nixs_signature_verifies(name: str, out: str) -> None:
    sig = base64.b64decode(json.loads(golden(f"{name}-sig.json"))["sig"])
    assert public(TEST_KEY).verify(realisation_fingerprint(DRV, "foo", out).encode(), sig)


@ports("verify_rejects_wrong_key")
@pytest.mark.parametrize("out", CASES.values())
def test_another_key_does_not_verify(out: str) -> None:
    fp = realisation_fingerprint(DRV, "foo", out).encode()
    wrong = SecretKey(nacl.signing.SigningKey.generate(), "wrong-key")
    assert not public(wrong).verify(fp, TEST_KEY.sign(fp))


@ports("verify_rejects_tampered_outpath")
@pytest.mark.parametrize("out", CASES.values())
def test_another_output_path_does_not_verify(out: str) -> None:
    sig = TEST_KEY.sign(realisation_fingerprint(DRV, "foo", out).encode())
    tampered = realisation_fingerprint(DRV, "foo", "g1w7hy3qg1w7hy3qg1w7hy3qg1w7hy3q-bar").encode()
    assert not public(TEST_KEY).verify(tampered, sig)


@ports("signatures_stripped_from_fingerprint")
@pytest.mark.parametrize("out", CASES.values())
def test_the_fingerprint_holds_no_signature(out: str) -> None:
    assert "signatures" not in json.loads(realisation_fingerprint(DRV, "foo", out))["value"]
