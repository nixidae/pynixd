"""Derived paths: pynixd's parser against Nix's `DerivedPath::parse` and `parseLegacy` (nixidae/nixidae#1709).

A derived path has two spellings. The command line takes `^` between the parts (`DerivedPath.parse`, `to_string`).
The daemon protocol carries `!` (`DerivedPath(text)`, `str()`): what a client sends to pynixd. Each spelling is
compared with its own Nix parser. Both sides must accept or refuse, render the same path again, and refuse in the
same words, except where the lane lacks master's words for a base name (`base_words_compare`).

`dynamic-derivations` is on for the module: pynixd's parser takes no settings, so the comparison is of the grammar.
The empty string is left out: huggorm answers it in its own words (nixidae/nixidae#1715).
"""

from __future__ import annotations

import string
from typing import TYPE_CHECKING, NamedTuple

import huggorm  # type: ignore[import-not-found]  # the type gate has no huggorm; see default.nix
import pytest
from huggorm.errors import NixError  # type: ignore[import-not-found]  # the type gate has no huggorm; see default.nix
from hypothesis import assume, given, reject, strategies as st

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
    as_nix_words,
    base_words_compare,
    mutated,
    skips_the_dash,
    text_of,
)

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator

DRV = f"{STORE}/{'0' * 32}-x.drv"


class Spelling(NamedTuple):
    separator: str
    ours: Callable[[str], str]
    """pynixd's parse, then its print in the same spelling."""
    theirs: Callable[[huggorm.Store, str], str]
    """Nix's parse, then its print in the same spelling."""


COMMAND_LINE = Spelling(
    "^",
    lambda text: DerivedPath.parse(text).to_string(),
    lambda store, text: store.print_derived_path(store.parse_derived_path(text)),
)
DAEMON = Spelling(
    "!",
    lambda text: DerivedPath(text).to_string(),
    # Printed with `^`: Nix's `!` printer writes a nested chain that `parseLegacy` refuses (the NIX-DEFECT of
    # `DerivedPath.__str__`). `test_nix_reads_what_pynixd_writes` holds pynixd's `!` printer to Nix's parser.
    lambda store, text: store.print_derived_path(store.parse_derived_path_legacy(text)),
)

_outputs = st.one_of(
    st.just("*"),
    st.lists(st.sampled_from(["out", "dev", "bin", "a+b", ".x", "-", ""]), min_size=1, max_size=3).map(",".join),
)


def _texts(separator: str) -> st.SearchStrategy[str]:
    return mutated(
        st.builds(
            lambda chain, outputs: separator.join([DRV, *chain, *([outputs] if outputs is not None else [])]),
            st.lists(st.sampled_from(["out", "lib"]), max_size=2),
            st.one_of(st.none(), _outputs),
        )
    )


_names = st.one_of(
    st.sampled_from(["out", "dev", "lib", ".x", "-"]),
    st.text(string.ascii_letters + string.digits + "+-._?=", min_size=1, max_size=12),
)


def _valid_texts() -> st.SearchStrategy[str]:
    """Texts of the `!` form that pynixd reads, all but a few: mutated texts are refused nine times in ten."""
    outputs = st.one_of(st.none(), st.just("*"), st.lists(_names, min_size=1, max_size=3).map(",".join))
    return st.builds(
        lambda name, chain, outputs: "!".join(
            [f"{STORE}/{'0' * 32}-{name}.drv", *(chain if outputs is not None else []), *([outputs] if outputs else [])]
        ),
        _names,
        st.lists(_names, max_size=3),
        outputs,
    )


cases = st.sampled_from([COMMAND_LINE, DAEMON]).flatmap(
    lambda spelling: st.tuples(st.just(spelling), _texts(spelling.separator))
)


@pytest.fixture(scope="module")
def store() -> Iterator[huggorm.Store]:
    features = huggorm.get_setting("experimental-features")
    huggorm.enable_experimental_feature("dynamic-derivations")
    try:
        yield huggorm.Store("dummy://")
    finally:
        huggorm.set_setting("experimental-features", features)


def nix(store: huggorm.Store, spelling: Spelling, text: str) -> Accepted[str] | Refused:
    try:
        return Accepted(spelling.theirs(store, text))
    except NixError as error:
        return Refused(text_of(error))


def pynixd(spelling: Spelling, text: str) -> Accepted[str] | Refused:
    try:
        return Accepted(spelling.ours(text))
    except ValueError as error:
        return Refused(ANSI.sub("", str(error)))


def compare(store: huggorm.Store, spelling: Spelling, text: str) -> None:
    assume(text != "")
    base = text.split(spelling.separator, 1)[0]
    assume(not (EMPTY_PATH_ABORTS and base == ""))
    ours, theirs = pynixd(spelling, text), nix(store, spelling, text)
    if isinstance(ours, Refused) and isinstance(theirs, Accepted) and skips_the_dash(base):
        return
    assert ours == theirs
    if (
        isinstance(ours, Refused)
        and isinstance(theirs, Refused)
        and theirs.why != NOT_TEXT
        and base_words_compare(base)
    ):
        assert as_nix_words(ours.why, theirs.why) == theirs.why


@STANDARD
@given(case=cases)
def test_a_derived_path_reads_the_same_sample(store: huggorm.Store, case: tuple[Spelling, str]) -> None:
    compare(store, *case)


@pytest.mark.extended
@EXTENDED
@given(case=cases)
def test_a_derived_path_reads_the_same(store: huggorm.Store, case: tuple[Spelling, str]) -> None:
    compare(store, *case)


@STANDARD
@given(text=_valid_texts())
def test_nix_reads_what_pynixd_writes(store: huggorm.Store, text: str) -> None:
    """pynixd's `!` text of a path is one Nix's daemon reads back as the same path, nested ones included."""
    try:
        path = DerivedPath(text)
    except ValueError:
        reject()
    assert store.parse_derived_path_legacy(str(path)) == store.parse_derived_path_legacy(text)


def test_nix_cannot_read_its_own_text_of_a_path_nested_two_deep(store: huggorm.Store) -> None:
    """The NIX-DEFECT of `DerivedPath.__str__` (Lillecarl/nix#442): this fails once Nix writes `!` throughout."""
    path = store.parse_derived_path_legacy(f"{DRV}!out!lib!*")
    assert store.print_derived_path_legacy(path) == f"{DRV}^out!lib!*"
    with pytest.raises(NixError, match="illegal character"):
        store.parse_derived_path_legacy(store.print_derived_path_legacy(path))
    assert str(DerivedPath(f"{DRV}!out!lib!*")) == f"{DRV}!out!lib!*"
