"""Derivations: pynixd's `parse_drv` against Nix's ATerm parser (nixidae/nixidae#1709).

The texts are Nix's golden `.drv` files, mutated. Each side parses the text and prints the derivation again, so the
comparison covers every part the ATerm holds. On a refusal the message must match as well, on a lane with master's
words (`MASTER_WORDS`, NixOS/nix#16580): the git lane. A refusal of `__json` compares up to the colon, after which
the words are the JSON parser's.

pynixd parses as Nix master does on every lane. Before 2.36 Nix accepts more: other spellings of one derivation,
and outputs and inputs master refuses. It also prints `__json` in its own encoding. Both are the NIX-DEFECT of
`drv_parser._Parser`. On such a lane, Nix may accept what pynixd refuses, and may print another `__json` with the
same value. Every other verdict must agree, and the git lane compares all of them.
"""

from __future__ import annotations

import json
import re
from typing import TYPE_CHECKING

import huggorm  # type: ignore[import-not-found]  # the type gate has no huggorm; see default.nix
import pytest
from huggorm.errors import NixError  # type: ignore[import-not-found]  # the type gate has no huggorm; see default.nix
from hypothesis import given, strategies as st

from pynixd_store.drv_parser import drv_text, parse_drv
from tests._conftest.nix_golden import unit_test_data
from tests.client.ops import CANONICAL_ATERM
from tests.client.parsers import (
    ANSI,
    EXTENDED,
    JSON_NUL,
    MASTER_WORDS,
    NOT_TEXT,
    STANDARD,
    Accepted,
    Refused,
    mutated,
    text_of,
)

if TYPE_CHECKING:
    from collections.abc import Iterator

FEATURES = "ca-derivations dynamic-derivations impure-derivations"
"""What Nix needs to read every output kind and `DrvWithVersion`. pynixd's parser takes no settings."""

GOLDEN = sorted(
    # Bytes, as both parsers take them: `aterm-encoding.drv` holds every byte (`external-formats.cc:100`).
    drv_text(path.read_bytes())
    for path in (unit_test_data("libstore-tests/derivation.cc") / "derivation").rglob("*.drv")
)
_NAME = re.compile(r'\("name","([^"\\]*)"\)')


@st.composite
def _cases(draw: st.DrawFn) -> tuple[str, str]:
    """A golden text, mutated, and the name to read it as: its own, or another one."""
    golden = draw(st.sampled_from(GOLDEN))
    own = _NAME.search(golden)
    name = draw(st.sampled_from([own[1], "x"] if own else ["x"]))
    return draw(mutated(st.just(golden))), name


cases = _cases()


@pytest.fixture(scope="module")
def store() -> Iterator[huggorm.Store]:
    features = huggorm.get_setting("experimental-features")
    huggorm.set_setting("extra-experimental-features", FEATURES)
    try:
        yield huggorm.Store("dummy://")
    finally:
        huggorm.set_setting("experimental-features", features)


def nix(store: huggorm.Store, text: str, name: str) -> Accepted[huggorm.Derivation] | Refused:
    try:
        return Accepted(store.parse_derivation(text, name))
    except NixError as error:
        return Refused(text_of(error))


def pynixd(text: str, name: str) -> Accepted[str] | Refused:
    try:
        return Accepted(parse_drv(text, name).unparse())
    except ValueError as error:
        return Refused(ANSI.sub("", str(error)))


def _differ_in_json_encoding(ours: str, theirs: str, name: str) -> bool:
    """Whether two printed derivations differ only in how `__json` encodes the same value."""
    mine, other = parse_drv(ours, name), parse_drv(theirs, name)
    mine_json, other_json = mine.env.pop("__json", None), other.env.pop("__json", None)
    if mine_json is None or other_json is None:
        return False
    return json.loads(mine_json) == json.loads(other_json) and mine.unparse() == other.unparse()


_JSON = "cannot process __json attribute: "


def compare(store: huggorm.Store, text: str, name: str) -> None:
    ours, parsed = pynixd(text, name), nix(store, text, name)
    if not CANONICAL_ATERM and isinstance(ours, Refused) and isinstance(parsed, Accepted):
        # 2.34 can accept a derivation it cannot print: a fixed output named `x-!out`.
        return
    if isinstance(ours, Refused) and ours.why.startswith(JSON_NUL):
        return
    # Outside the parse: a print that fails is no refusal.
    theirs = Accepted(store.print_derivation(parsed.parts)) if isinstance(parsed, Accepted) else parsed
    if not CANONICAL_ATERM and isinstance(ours, Accepted) and isinstance(theirs, Accepted) and ours != theirs:
        assert _differ_in_json_encoding(ours.parts, theirs.parts, name), (ours, theirs)
        return
    assert ours == theirs
    if (
        isinstance(ours, Refused)
        and isinstance(theirs, Refused)
        and CANONICAL_ATERM
        and MASTER_WORDS
        and theirs.why != NOT_TEXT
    ):
        if theirs.why.startswith(_JSON):
            # The words after the colon are the JSON parser's: msgspec's against nlohmann's.
            assert ours.why.startswith(_JSON), (ours.why, theirs.why)
        else:
            assert ours.why == theirs.why


@pytest.mark.parametrize("text", GOLDEN, ids=range(len(GOLDEN)))
def test_a_golden_derivation_reads_the_same(store: huggorm.Store, text: str) -> None:
    own = _NAME.search(text)
    compare(store, text, own[1] if own else "x")


@STANDARD
@given(case=cases)
def test_a_derivation_reads_the_same_sample(store: huggorm.Store, case: tuple[str, str]) -> None:
    compare(store, *case)


@pytest.mark.extended
@EXTENDED
@given(case=cases)
def test_a_derivation_reads_the_same(store: huggorm.Store, case: tuple[str, str]) -> None:
    compare(store, *case)
