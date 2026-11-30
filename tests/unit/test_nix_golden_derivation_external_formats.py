"""pynixd's ATerm codec against Nix's golden derivations, `src/libstore-tests/derivation/external-formats.cc`.

The expected derivation comes from the JSON beside each `.drv`, so a parse and an unparse that share a mistake
still fail. nixidae/nixidae#1693.
"""

from __future__ import annotations

import re
from typing import TYPE_CHECKING

import pytest

from pynixd_store.drv_parser import parse_drv
from tests._conftest.nix_golden import gtest_cases, unit_test_data
from tests._conftest.nix_golden_derivation import comparable, load

if TYPE_CHECKING:
    from collections.abc import Callable

SOURCE = "libstore-tests/derivation/external-formats.cc"

ANSI = re.compile(r"\x1b\[[0-9;]*m")

NO_JSON = (
    "pynixd has no codec for Nix's derivation JSON: it reads and writes the ATerm alone, and the JSON is the "
    "expected value of the ATerm cases here"
)
UNIX_ONLY = (
    "pynixd serves a Unix store directory, which holds no character the ATerm escapes: it has no "
    "`supportWindowsStoreDir`"
)

NOT_PORTED: dict[str, str] = {
    "MAKE_OUTPUT_JSON_TEST_P.DerivationOutputJsonTest": NO_JSON,
    "MAKE_OUTPUT_JSON_TEST_P.DynDerivationOutputJsonTest": NO_JSON,
    "MAKE_OUTPUT_JSON_TEST_P.CaDerivationOutputJsonTest": NO_JSON,
    "MAKE_OUTPUT_JSON_TEST_P.ImpureDerivationOutputJsonTest": NO_JSON,
    "WindowsStoreDirTest.unsupportedIsUnreadable": UNIX_ONLY,
    "WindowsStoreDirTest.escapeRejectedWhenUnsupported": UNIX_ONLY,
    "WindowsStoreDirTest.unixUnaffected": UNIX_ONLY,
}
"""Each case of the file with no port here, and why. `MAKE_TEST_P` ports `from_aterm` and `to_aterm`;
its `from_json` and `to_json` are `NO_JSON`."""

ROUND_TRIP = ["simple-derivation", "dyn-dep-derivation"]
"""The parameters of `MAKE_TEST_P` that pynixd parses and writes."""

DATA: dict[str, str | None] = {
    **{f"{stem}{suffix}": None for stem in ROUND_TRIP for suffix in (".drv", ".json")},
    "bad-version.drv": None,
    "bad-ca-fixed-path.drv": None,
    "bad-old-version-dyn-deps.drv": None,
    "windows-store-dir.drv": UNIX_ONLY,
    "windows-store-dir.json": UNIX_ONLY,
    **{
        f"output-{name}.json": NO_JSON
        for name in ("inputAddressed", "caFixedFlat", "caFixedNAR", "deferred", "caFixedText", "caFloating", "impure")
    },
}
"""The files of `data/derivation` this file reads: `None` for a port, else the reason there is none."""

HAND_PORTED: set[str] = set()


def ports[F](*keys: str) -> Callable[[F], F]:
    def mark(test: F) -> F:
        HAND_PORTED.update(keys)
        return test

    return mark


def data(name: str) -> str:
    return (unit_test_data(SOURCE) / "derivation" / name).read_text(encoding="utf-8")


def refusal(text: str, name: str) -> str:
    with pytest.raises(ValueError) as refused:  # noqa: PT011 -- the message is the assertion
        parse_drv(text, name=name)
    return ANSI.sub("", str(refused.value))


def test_every_case_is_ported_or_has_a_reason() -> None:
    keys = {c.key for c in gtest_cases(SOURCE)}
    assert keys, "the scan found no case"
    assert sorted(keys - HAND_PORTED - NOT_PORTED.keys()) == []
    assert sorted((HAND_PORTED | NOT_PORTED.keys()) - keys) == [], "an entry names no case of the pinned Nix"
    assert sorted(HAND_PORTED & NOT_PORTED.keys()) == [], "a case is both ported and not"


@ports("MAKE_TEST_P.DerivationJsonAtermTest", "MAKE_TEST_P.DynDerivationJsonAtermTest")
@pytest.mark.parametrize("stem", ROUND_TRIP)
def test_pynixd_reads_the_aterm_of_nix(stem: str) -> None:
    """`from_aterm` (`external-formats.cc:218`)."""
    expected = load(unit_test_data(SOURCE) / "derivation" / f"{stem}.json")
    assert comparable(parse_drv(data(f"{stem}.drv"), name=stem)) == comparable(expected)


@pytest.mark.parametrize("stem", ROUND_TRIP)
def test_pynixd_writes_the_aterm_of_nix(stem: str) -> None:
    """`to_aterm` (`external-formats.cc:231`)."""
    expected = load(unit_test_data(SOURCE) / "derivation" / f"{stem}.json")
    assert expected.serialize() == data(f"{stem}.drv")


@ports("DerivationTest.BadATerm_version")
def test_an_unknown_aterm_version_is_refused() -> None:
    """Nix says `Unknown` (`aterm.cc:472`), pynixd `unknown`: a case of the first letter only."""
    message = refusal(data("bad-version.drv"), "whatever")
    assert message.lower() == "unknown derivation aterm format version 'invalid-version'"


@ports("DerivationTest.UnterminatedString")
def test_an_unterminated_string_is_refused() -> None:
    text = 'Derive([("out","/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-foo'
    assert refusal(text, "bar") == "unterminated string in derivation"


@ports("DerivationTest.CAFixedPathMismatch")
def test_a_fixed_output_whose_path_disagrees_is_refused() -> None:
    assert refusal(data("bad-ca-fixed-path.drv"), "fixed") == (
        "derivation output 'out' has path '/nix/store/c015dhfh5l0lp6wxyvdn7bmwhbbr6hr9-fixed', "
        "which does not match its content address"
    )


@ports("DynDerivationTest.BadATerm_oldVersionDynDeps")
def test_a_dynamic_input_in_the_old_format_is_refused() -> None:
    assert refusal(data("bad-old-version-dyn-deps.drv"), "dyn-dep-derivation") == "expected '[' character"
