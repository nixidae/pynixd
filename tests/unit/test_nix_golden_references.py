"""Reference scanning and rewriting against `src/libstore-tests/references.cc` (nixidae/nixidae#1693).

`RewritingSink` is `_rewritten` and `RefScanSink` is `RefScanner`. pynixd rewrites in one pass, where
`rewriteStrings` (`util.cc:125`) applies one key after another in key order: a value that holds a later key is
rewritten again by Nix and not by pynixd. No case here depends on that; `test_build_output_rewrite.py` holds
pynixd's one-pass rule.
"""

from __future__ import annotations

import random
from typing import TYPE_CHECKING

import pytest

from pynixd_store.builder.outputs import _rewritten
from pynixd_store.builder.refscan import RefScanner
from tests._conftest.nix_golden import unaccounted

if TYPE_CHECKING:
    from collections.abc import Callable

SOURCE = "libstore-tests/references.cc"

NOT_PORTED: dict[str, str] = {
    "references.scanForReferencesDeep": (
        "pynixd scans the NAR of a whole path (`scan_for_references`); the references of each file serve "
        "`nix why-depends`, which runs in the client"
    ),
}

DATA: dict[str, str | None] = {}

HAND_PORTED: set[str] = set()

HASH1 = "dc04vv14dak1c1r48qa0m23vr9jy8sm0"
HASH2 = "zc842j0rz61mjsp3h3wp5ly71ak6qgdn"


def ports[F](*keys: str) -> Callable[[F], F]:
    def mark(test: F) -> F:
        HAND_PORTED.update(keys)
        return test

    return mark


def test_every_case_is_ported_or_has_a_reason() -> None:
    missing, stale = unaccounted(SOURCE, HAND_PORTED, NOT_PORTED)
    assert missing == []
    assert stale == [], "an entry names no case of the pinned Nix"


@ports("RewriteTest.IdentityRewriteIsIdentity")
@pytest.mark.parametrize(
    ("original", "final", "rewrites"),
    [
        ("foooo", "baroo", {"foo": "bar", "bar": "baz"}),
        ("foooo", "bazoo", {"fou": "bar", "foo": "baz"}),
        ("foooo", "foooo", {}),
    ],
)
def test_pynixd_rewrites_as_nix_does(original: str, final: str, rewrites: dict[str, str]) -> None:
    encoded = {old.encode(): new.encode() for old, new in rewrites.items()}
    assert b"".join(_rewritten([original.encode()], encoded)) == final.encode()


@ports("references.rewritingSinkChunking")
def test_a_rewrite_does_not_depend_on_the_pieces() -> None:
    """The output half. `RewritingSink::matches` has no counterpart here: pynixd records the offsets of one key,
    the hash modulo's, in `HashModulo`, which has its own tests."""
    rng = random.Random(42)
    rewrites: dict[bytes, bytes] = {}
    while len(rewrites) < 8:
        key = bytes(rng.randint(ord("a"), ord("z")) for _ in range(rng.randint(8, 32)))
        if any(key in other or other in key for other in rewrites):
            continue
        rewrites[key] = bytes(rng.randint(ord("A"), ord("Z")) for _ in key)
    keys = list(rewrites)
    data, expected = bytearray(), bytearray()
    just_key = False
    while len(data) < 1_000_000:
        if rng.random() < 0.2 and not just_key:
            key = rng.choice(keys)
            data += key
            expected += rewrites[key]
            just_key = True
        else:
            digit = bytes([rng.randint(ord("0"), ord("9"))])
            data += digit
            expected += digit
            just_key = False
    pieces, rest = [], bytes(data)
    while rest:
        n = rng.randint(1, 128)
        pieces.append(rest[:n])
        rest = rest[n:]
    assert b"".join(_rewritten([bytes(data)], rewrites)) == expected
    assert b"".join(_rewritten(pieces, rewrites)) == expected


@ports("references.scan")
@pytest.mark.parametrize(
    ("hashes", "pieces", "found"),
    [
        pytest.param({HASH1}, ["foobar"], set(), id="none"),
        pytest.param({HASH1}, [f"foobar{HASH1}xyzzy"], {HASH1}, id="one"),
        pytest.param(
            {HASH1, HASH2},
            [(s := f"foobar{HASH1}xyzzy{HASH2}")[:10], s[10:15], s[15:20], s[20:]],
            {HASH1, HASH2},
            id="pieces",
        ),
        pytest.param({HASH1, HASH2}, list(f"foobar{HASH1}xyzzy{HASH2}"), {HASH1, HASH2}, id="bytes"),
    ],
)
def test_pynixd_scans_as_nix_does(hashes: set[str], pieces: list[str], found: set[str]) -> None:
    scanner = RefScanner(hashes)
    for piece in pieces:
        scanner.feed(piece.encode())
    assert scanner.seen == found
