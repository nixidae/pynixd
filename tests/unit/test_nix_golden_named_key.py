"""Key names and signatures against `src/libstore-tests/named-key.cc` (nixidae/nixidae#1693)."""

from __future__ import annotations

import base64
import json
import re

import pytest
from hypothesis import given, strategies as st

from nix_daemon_protocol.signature import Signature, check_key_name, parse_signature
from pynixd_store.build_trace import parse_build_trace_value
from pynixd_store.hintfmt import magenta
from pynixd_store.signing import PublicKey, SecretKey, verified
from tests._conftest.nix_golden import unaccounted, unit_test_data

SOURCE = "libstore-tests/named-key.cc"

PORTED = {
    "key_name.valid",
    "key_name.invalid",
    "key_name.unicode",
    "key_name.unicodeRoundTrip",
    "key_name.parsedKeysAndSignaturesAreChecked",
    "key_name.separatorsAreNeverValid",
    "named_keys.verify",
    "named_keys.roundTrip",
    "named_signatures.spaceSeparatedRoundTrip",
    "named_signatures.newlineSeparatedRoundTrip",
    "VALID_KEY_NAMES.KEY_NAME_TEST",
    "BAD_KEY_NAME_TEST.space",
    "BAD_KEY_NAME_TEST.colon",
    "BAD_KEY_NAME_TEST.control",
    "BAD_KEY_NAME_TEST.empty",
    "SignatureTest.ascii_from_text",
    "SignatureTest.ascii_to_text",
    "BAD_SIGNATURE_TEST.base64",
    "BAD_SIGNATURE_TEST.no_data",
}

SET = "`NamedSignatures` is a C++ container; pynixd holds signatures in a `set` of their text"

NOT_PORTED: dict[str, str] = {
    "signatures.insertDeduplicates": SET,
    "signatures.equalityIgnoresInsertionOrder": SET,
    "signatures.stringRoundTrip": SET,
}

GOOD_FILES = ("ascii", "bytes-1", "bytes-2", "unicode-1", "unicode-2", "unicode-3")
BAD_FILES = ("bad-colon", "bad-control", "bad-empty", "bad-space")

DATA: dict[str, str | None] = {
    **{f"key-name/{stem}.txt": None for stem in (*GOOD_FILES, *BAD_FILES)},
    **{f"signature/{stem}.txt": None for stem in ("ascii", "bad-base64", "bad-no-data")},
}

ENCODED = base64.b64encode(b"a" * 64).decode()


def text(name: str) -> str:
    """A golden file without its line feed. A key name is bytes, and pynixd carries bytes that are no UTF-8 as surrogates."""
    raw = (unit_test_data(SOURCE) / name).read_bytes()
    return raw.removesuffix(b"\n").decode(errors="surrogateescape")


def test_every_case_is_ported_or_has_a_reason() -> None:
    missing, stale = unaccounted(SOURCE, PORTED, NOT_PORTED)
    assert missing == []
    assert stale == [], "an entry names no case of the pinned Nix"


@pytest.mark.parametrize("name", ["cache.nixos.org-1", "a", "\u00e9t\u00e9-1", "a\u00a0b", "a\u2028b", "a\u0085b"])
def test_a_good_key_name(name: str) -> None:
    check_key_name(name)
    assert parse_signature(f"{name}:{ENCODED}") == f"{name}:{ENCODED}"


@pytest.mark.parametrize("stem", GOOD_FILES)
def test_a_good_key_name_of_nix(stem: str) -> None:
    check_key_name(text(f"key-name/{stem}.txt"))


@pytest.mark.parametrize("name", ["", "a:b", "a b", "a\tb", "a\nb", "a\rb", "a\0b", "a\x7f"])
def test_a_bad_key_name(name: str) -> None:
    with pytest.raises(ValueError, match="invalid key name"):
        check_key_name(name)


@pytest.mark.parametrize("stem", BAD_FILES)
def test_a_bad_key_name_of_nix(stem: str) -> None:
    with pytest.raises(ValueError, match="invalid key name"):
        check_key_name(text(f"key-name/{stem}.txt"))


def test_keys_and_signatures_are_checked() -> None:
    """The NIX-DEFECT at `check_key_name`: Nix up to 2.36 takes both."""
    with pytest.raises(ValueError, match="invalid key name"):
        Signature(parse_signature(f"a b:{ENCODED}"))
    with pytest.raises(ValueError, match="invalid key name"):
        PublicKey.parse(f"a\tb:{base64.b64encode(bytes(32)).decode()}")
    for name in ("a b", "a:b", ""):
        with pytest.raises(ValueError, match="invalid key name"):
            parse_build_trace_value(
                json.dumps({"outPath": f"{'0' * 32}-x", "signatures": [{"keyName": name, "sig": ENCODED}]})
            )


@pytest.mark.parametrize(
    ("given", "why"),
    [
        ("k", "is missing a key name (expected `<key-name>:<Base64>`)"),
        ("", "is missing a key name (expected `<key-name>:<Base64>`)"),
        (":AAAA", "has an empty key name"),
        ("k:", f"with key name '{magenta('k')}' has no base64-encoded data after the ':'"),
        ("k:=", f"with key name '{magenta('k')}' has data after the ':' that, once base64 decoded, is empty"),
    ],
)
def test_each_fault_has_the_words_of_nix(given: str, why: str) -> None:
    """``parseColonBase64`` (`named-key.cc:47`): the kind has no colour, and the name has."""
    with pytest.raises(ValueError, match=f"^signature {re.escape(why)}$"):
        parse_signature(given)
    with pytest.raises(ValueError, match=f"^key {re.escape(why)}$"):
        PublicKey.parse(given)


def test_a_key_verifies_only_under_its_name() -> None:
    key = SecretKey.generate("test-key-1")
    keys = {"test-key-1": PublicKey.parse(key.public_key_string())}
    signature = key.sign_fingerprint("hello world")
    assert verified(b"hello world", [Signature(signature)], keys)
    assert not verified(b"hello world", [Signature(signature.replace("test-key-1", "test-key-2"))], keys)
    again = SecretKey.from_string(key.to_string())
    assert (again.name, again.key) == (key.name, key.key)


def key_name_ok(name: str) -> bool:
    try:
        check_key_name(name)
    except ValueError:
        return False
    return True


key_names = st.text(min_size=1, max_size=20).filter(key_name_ok)


@pytest.mark.parametrize("separator", [" ", "\n"])
@given(names=st.lists(key_names, min_size=2, max_size=5, unique=True))
def test_signatures_joined_by_a_separator_split_again(separator: str, names: list[str]) -> None:
    """The `sigs` column of the database joins them with a space, and a `.narinfo` with a line feed."""
    signatures = [parse_signature(f"{name}:{ENCODED}") for name in names]
    assert separator.join(signatures).split(separator) == signatures
    assert not key_name_ok(separator.join(names))


def test_the_signature_of_nix() -> None:
    assert parse_signature(text("signature/ascii.txt")) == text("signature/ascii.txt")
    for stem in ("bad-base64", "bad-no-data"):
        with pytest.raises(ValueError):
            parse_signature(text(f"signature/{stem}.txt"))
