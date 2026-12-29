"""Store path names and spellings against `src/libstore-tests/path.cc` (nixidae/nixidae#1693).

Each case's string comes from the macro call in the pinned Nix source, so a case Nix adds runs here with no edit.
`checkName` is `check_name`, `parseStorePathCanonical` is `parse_store_path_canonical`, `parseStorePath` is
`StorePath.in_store`, and `StorePath::StorePath` is `check_base`. pynixd has no name regex: the tests hold
`check_name` to Nix's `nameRegexStr`, read from the pinned source.
"""

from __future__ import annotations

import json
import re
from typing import TYPE_CHECKING

import pytest
from hypothesis import assume, given, strategies as st
from pydantic import TypeAdapter

from nix_daemon_protocol.store_path import HASH_LEN, MAX_NAME_LEN, canon_path, check_base
from pynixd_store.content_address import check_name
from pynixd_store.drv_parser import parse_store_path_canonical
from pynixd_store.store_path import StorePath
from tests._conftest.nix_golden import GtestCase, c_string, gtest_cases, nix_src, unaccounted, unit_test_data

if TYPE_CHECKING:
    from collections.abc import Callable

SOURCE = "libstore-tests/path.cc"

HASH_PART = "g1w7hy3qg1w7hy3qg1w7hy3qg1w7hy3q"
DEFINES = {"STORE_DIR": "/nix/store/", "HASH_PART": HASH_PART}

NOT_PORTED: dict[str, str] = {}

DATA: dict[str, str | None] = {"store-path/simple.json": None}


def name_regex() -> re.Pattern[str]:
    """`nameRegexStr` (`path-regex.hh`), the raw string literal of the pinned source."""
    header = (nix_src() / "libstore/include/nix/store/path-regex.hh").read_text("utf-8")
    found = re.search(r'R"\((.*)\)"', header)
    assert found is not None
    return re.compile(found[1])


HAND_PORTED: set[str] = set()


def ports[F](*keys: str) -> Callable[[F], F]:
    def mark(test: F) -> F:
        HAND_PORTED.update(keys)
        return test

    return mark


def macro_cases(macro: str) -> list[GtestCase]:
    found = [c for c in gtest_cases(SOURCE) if c.fixture == macro]
    HAND_PORTED.update(c.key for c in found)
    return found


def text(case: GtestCase) -> str:
    return c_string(case.args[1], DEFINES)


def test_every_case_is_ported_or_has_a_reason() -> None:
    missing, stale = unaccounted(SOURCE, HAND_PORTED, NOT_PORTED)
    assert missing == []
    assert stale == [], "an entry names no case of the pinned Nix"


@pytest.mark.parametrize("case", macro_cases("TEST_DONT_PARSE"), ids=lambda c: c.args[0])
def test_a_bad_name_is_refused_by_every_parser(case: GtestCase) -> None:
    path = f"/nix/store/{HASH_PART}-{text(case)}"
    with pytest.raises(ValueError):
        check_name(text(case))
    with pytest.raises(ValueError):
        parse_store_path_canonical(path)
    with pytest.raises(ValueError):
        StorePath.in_store(path, "/nix/store")
    assert name_regex().fullmatch(text(case)) is None


@pytest.mark.parametrize("case", macro_cases("TEST_DO_PARSE"), ids=lambda c: c.args[0])
def test_a_good_name_is_taken_by_every_parser(case: GtestCase) -> None:
    path = f"/nix/store/{HASH_PART}-{text(case)}"
    check_name(text(case))
    parsed = StorePath.in_store(path, "/nix/store")
    assert parsed.base_name() == text(case)
    assert parse_store_path_canonical(path) == parsed
    assert name_regex().fullmatch(text(case)) is not None


@pytest.mark.parametrize("case", macro_cases("TEST_ONLY_PARSE_NON_CANONICAL"), ids=lambda c: c.args[0])
def test_a_non_canonical_spelling_is_taken_only_by_the_lenient_parser(case: GtestCase) -> None:
    assert StorePath.in_store(text(case), "/nix/store") == StorePath(f"{HASH_PART}-foo")
    with pytest.raises(ValueError):
        parse_store_path_canonical(text(case))


@pytest.mark.parametrize("case", macro_cases("TEST_PARSE_NEITHER"), ids=lambda c: c.args[0])
def test_a_path_outside_the_store_is_refused_by_both_parsers(case: GtestCase) -> None:
    with pytest.raises(ValueError):
        StorePath.in_store(text(case), "/nix/store")
    with pytest.raises(ValueError):
        parse_store_path_canonical(text(case))


NAME_CHARS = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz+-._?="
NIX32 = "0123456789abcdfghijklmnpqrsvwxyz"


def acceptable(name: str) -> bool:
    """`Arbitrary<StorePathName>` (`libstore-test-support/path.cc:50`) refuses these."""
    return name not in {"", ".", ".."} and not name.startswith((".-", "..-"))


store_paths = st.builds(
    lambda hash_part, name: StorePath(f"{hash_part}-{name}"),
    st.text(NIX32, min_size=32, max_size=32),
    st.text(NAME_CHARS, max_size=211).filter(acceptable),
)


@ports("StorePathTest.prop_canonical_round_trip")
@given(store_paths)
def test_a_printed_path_parses_back_canonically(path: StorePath) -> None:
    assert parse_store_path_canonical(str(path)) == path


@ports("StorePathTest.prop_regex_accept")
@given(store_paths)
def test_the_name_of_a_store_path_matches_the_regex(path: StorePath) -> None:
    assert name_regex().fullmatch(path.base_name()) is not None


@ports("StorePathTest.prop_round_rip")
@given(store_paths)
def test_a_printed_path_parses_back(path: StorePath) -> None:
    assert StorePath.in_store(str(path), "/nix/store") == path


fuzzed_names = st.text(
    st.one_of(
        st.sampled_from(NAME_CHARS),
        st.sampled_from(".-"),
        st.characters(min_codepoint=0x20, max_codepoint=0x7E),
        st.sampled_from(" \t\n\r"),
        st.characters(min_codepoint=0, max_codepoint=0xFF),
    ),
    max_size=100,
)


@ports("StorePathTest.prop_check_regex_eq_parse")
@given(fuzzed_names)
def test_the_parser_takes_what_the_regex_takes(name: str) -> None:
    """`parseStorePath` runs `canonPath` first, so `-0/` parses as `-0` while the regex refuses `0/`. Nix's property
    (`path.cc:143`) has the same gap; a name `canonPath` rewrites is left out (Lillecarl/nix#440)."""
    path = f"/nix/store/575s52sh487i0ylmbs9pvi606ljdszr0-{name}"
    assume(canon_path(path) == path)
    try:
        StorePath.in_store(path, "/nix/store")
    except ValueError:
        parsed = False
    else:
        parsed = True
    assert parsed == (name_regex().fullmatch(name) is not None)


def test_a_name_canon_path_rewrites_parses_where_the_regex_refuses() -> None:
    """Why the property above leaves such a name out: `0/` parses as `0` (Lillecarl/nix#440)."""
    path = "/nix/store/575s52sh487i0ylmbs9pvi606ljdszr0-0/"
    assert StorePath.in_store(path, "/nix/store") == StorePath(path.rstrip("/"))
    assert name_regex().fullmatch("0/") is None


@ports("StorePathTest.mustBeDashAfterHashPart")
def test_the_hash_part_is_followed_by_a_dash() -> None:
    for char in "_\0":
        with pytest.raises(ValueError, match="not followed by a '-'"):
            check_base(f"575s52sh487i0ylmbs9pvi606ljdszr0{char}name")
    check_base("575s52sh487i0ylmbs9pvi606ljdszr0-name")


@ports("StorePathTest.maximumLength")
def test_a_name_of_211_bytes_is_the_longest() -> None:
    longest = f"{'f' * HASH_LEN}-{'x' * MAX_NAME_LEN}"
    check_base(longest)
    assert len(StorePath(longest).name) == HASH_LEN + 1 + MAX_NAME_LEN == 244
    with pytest.raises(ValueError, match="must be no longer than 211 characters"):
        check_base(f"{'f' * HASH_LEN}-{'x' * (MAX_NAME_LEN + 1)}")


GOLDEN = "store-path/simple.json"


@ports("StorePathJsonTest.from_json")
def test_pynixd_reads_the_json_nix_writes() -> None:
    text = (unit_test_data(SOURCE) / GOLDEN).read_text("utf-8")
    assert TypeAdapter(StorePath).validate_json(text) == StorePath(f"{HASH_PART}-foo.drv")


@ports("StorePathJsonTest.to_json")
def test_pynixd_writes_the_json_nix_writes() -> None:
    written = TypeAdapter(StorePath).dump_json(StorePath(f"{HASH_PART}-foo.drv"))
    assert json.loads(written) == json.loads((unit_test_data(SOURCE) / GOLDEN).read_text("utf-8"))


@ports("StorePathTest.errorMessagesAndBoundaries")
def test_a_bad_path_is_refused_in_nix_words() -> None:
    def refused(base: str, message: str) -> None:
        with pytest.raises(ValueError) as caught:
            check_base(base)
        assert message in re.sub(r"\x1b\[[0-9;]*m", "", str(caught.value))

    refused(HASH_PART, "too short to be a valid store path basename")
    for bad in "eoutG_":
        refused(f"{'g' * 31}{bad}-foo", "contains illegal base-32 character")
    refused(f"{HASH_PART}_foo", "hash part is not followed by a '-'")
    refused(f"{HASH_PART}-a!b", "is not a valid store path: name 'a!b' contains illegal character '!'")
    refused(
        f"{HASH_PART}-..-1",
        "is not a valid store path: name '..-1' is not valid: first dash-separated component must not be '..'",
    )
    for path in ("", f"/nix/store/{HASH_PART}-foo\0bar"):
        with pytest.raises(ValueError):
            StorePath.in_store(path, "/nix/store")
    for name, message in {
        "": "name must not be empty",
        ".": "name '.' is not valid",
        ".-1": "must not be '.'",
        "..-1": "must not be '..'",
        "a!b$": "illegal character '!'",
    }.items():
        with pytest.raises(ValueError) as caught:
            check_name(name)
        assert message in re.sub(r"\x1b\[[0-9;]*m", "", str(caught.value))
