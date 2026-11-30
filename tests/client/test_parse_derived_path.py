"""Derived paths: pynixd's `DerivedPath.parse` against Nix's `DerivedPath::parse` (nixidae/nixidae#1709).

pynixd reads a wire derived path with `DerivedPath(text)`, the `!` form of the parser that `DerivedPath.parse` runs
with `^`; huggorm binds Nix's `^` form. Both sides must accept or refuse, render the same path again, and refuse in
the same words, except where the lane lacks master's words for a base name (`base_words_compare`).

`dynamic-derivations` is on for the module: pynixd's parser takes no settings, so the comparison is of the grammar.
The empty string is left out: huggorm answers it in its own words (nixidae/nixidae#1715).
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import huggorm  # type: ignore[import-not-found]  # the type gate has no huggorm; see default.nix
import pytest
from huggorm.errors import NixError  # type: ignore[import-not-found]  # the type gate has no huggorm; see default.nix
from hypothesis import assume, given, strategies as st

from nix_daemon_protocol.derived_path import DerivedPath
from tests.client.parsers import (
    ANSI,
    EMPTY_PATH_ABORTS,
    EXTENDED,
    NOT_TEXT,
    STANDARD,
    STORE,
    Accepted,
    Refused,
    base_words_compare,
    mutated,
    skips_the_dash,
    text_of,
)

if TYPE_CHECKING:
    from collections.abc import Iterator

DRV = f"{STORE}/{'0' * 32}-x.drv"

_outputs = st.one_of(
    st.just("*"),
    st.lists(st.sampled_from(["out", "dev", "bin", "a+b", ".x", "-", ""]), min_size=1, max_size=3).map(",".join),
)
texts = mutated(
    st.builds(
        lambda chain, outputs: "^".join([DRV, *chain, *([outputs] if outputs is not None else [])]),
        st.lists(st.sampled_from(["out", "lib"]), max_size=2),
        st.one_of(st.none(), _outputs),
    )
)


@pytest.fixture(scope="module")
def store() -> Iterator[huggorm.Store]:
    features = huggorm.get_setting("experimental-features")
    huggorm.enable_experimental_feature("dynamic-derivations")
    try:
        yield huggorm.Store("dummy://")
    finally:
        huggorm.set_setting("experimental-features", features)


def nix(store: huggorm.Store, text: str) -> Accepted[str] | Refused:
    try:
        return Accepted(store.print_derived_path(store.parse_derived_path(text)))
    except NixError as error:
        return Refused(text_of(error))


def pynixd(text: str) -> Accepted[str] | Refused:
    try:
        return Accepted(DerivedPath.parse(text).to_string())
    except ValueError as error:
        return Refused(ANSI.sub("", str(error)))


def compare(store: huggorm.Store, text: str) -> None:
    assume(text != "")
    assume(not (EMPTY_PATH_ABORTS and text.split("^", 1)[0] == ""))
    ours, theirs = pynixd(text), nix(store, text)
    if isinstance(ours, Refused) and isinstance(theirs, Accepted) and skips_the_dash(text.split("^", 1)[0]):
        return
    assert ours == theirs
    if (
        isinstance(ours, Refused)
        and isinstance(theirs, Refused)
        and theirs.why != NOT_TEXT
        and base_words_compare(text.split("^", 1)[0])
    ):
        assert ours.why == theirs.why


@STANDARD
@given(text=texts)
def test_a_derived_path_reads_the_same_sample(store: huggorm.Store, text: str) -> None:
    compare(store, text)


@pytest.mark.extended
@EXTENDED
@given(text=texts)
def test_a_derived_path_reads_the_same(store: huggorm.Store, text: str) -> None:
    compare(store, text)
