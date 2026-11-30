"""Derived paths against `src/libstore-tests/derived-path.cc` (nixidae/nixidae#1693).

`DerivedPath::parse` is `DerivedPath.parse` and `to_string` is `DerivedPath.to_string`. pynixd keeps a nested
path as a `SingleDerivedPath` (a root and a chain of output names) and the outputs of the last level, where Nix
nests `SingleDerivedPath`s.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest
from hypothesis import given, strategies as st

from nix_daemon_protocol.derived_path import DerivedPath, OutputsAll, OutputsNames
from nix_daemon_protocol.single_derived_path import SingleDerivedPath
from pynixd_store.store_path import StorePath
from tests._conftest.nix_golden import gtest_cases, unaccounted

if TYPE_CHECKING:
    from collections.abc import Callable

SOURCE = "libstore-tests/derived-path.cc"

NO_JSON = "pynixd has no JSON codec of a derived path: the daemon protocol carries the `!` form"

JSON_CASES = {c.key for c in gtest_cases(SOURCE) if c.fixture in {"TEST_JSON", "TEST_JSON_XP_DYN"}}

NOT_PORTED: dict[str, str] = {
    "DerivedPathTest.built_built_xp": (
        "pynixd checks no experimental feature on a derived path; the daemon that builds a nested one requires "
        "`dynamic-derivations` itself"
    ),
    "DerivedPathTest.DISABLED_prop_legacy_round_rip": "disabled in Nix: its generator makes names with `^`",
    **dict.fromkeys(JSON_CASES, NO_JSON),
}

DATA: dict[str, str | None] = {
    f"derived-path/{stem}.json": NO_JSON
    for stem in (
        "single_opaque",
        "single_built",
        "single_built_built",
        "multi_opaque",
        "mutli_built",
        "multi_built_built",
        "multi_built_built_wildcard",
    )
}

HAND_PORTED: set[str] = set()

ROOT = "/nix/store/g1w7hy3qg1w7hy3qg1w7hy3qg1w7hy3q-x"


def ports[F](*keys: str) -> Callable[[F], F]:
    def mark(test: F) -> F:
        HAND_PORTED.update(keys)
        return test

    return mark


def test_every_case_is_ported_or_has_a_reason() -> None:
    missing, stale = unaccounted(SOURCE, HAND_PORTED, NOT_PORTED)
    assert missing == []
    assert stale == [], "an entry names no case of the pinned Nix"


@ports("DerivedPathTest.opaque")
def test_an_opaque_path_round_trips() -> None:
    path = DerivedPath.parse(ROOT)
    assert path.is_opaque
    assert path.base_store_path() == StorePath(ROOT)
    assert path.to_string() == ROOT


@ports("DerivedPathTest.built_opaque")
def test_a_built_path_round_trips() -> None:
    text = f"{ROOT}.drv^bar,foo"
    path = DerivedPath.parse(text)
    assert path.outputs == OutputsNames(frozenset({"foo", "bar"}))
    assert (path.base_store_path(), path.chain) == (StorePath(f"{ROOT}.drv"), ())
    assert path.to_string() == text


@ports("DerivedPathTest.built_built")
def test_a_nested_built_path_round_trips() -> None:
    text = f"{ROOT}.drv^foo^bar,baz"
    path = DerivedPath.parse(text)
    assert path.outputs == OutputsNames(frozenset({"bar", "baz"}))
    assert (path.base_store_path(), path.chain) == (StorePath(f"{ROOT}.drv"), ("foo",))
    assert path.to_string() == text


NAME_CHARS = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz+-._?="
NAMES = st.text(NAME_CHARS, min_size=1, max_size=40).filter(
    lambda n: n not in {".", ".."} and not n.startswith((".-", "..-"))
)
"""`Arbitrary<StorePathName>` (`libstore-test-support/path.cc:50`)."""

ROOTS = st.builds(
    lambda h, n: StorePath(f"{h}-{n}"), st.text("0123456789abcdfghijklmnpqrsvwxyz", min_size=32, max_size=32), NAMES
)
OUTPUTS = st.one_of(st.just(OutputsAll()), st.frozensets(NAMES, min_size=1, max_size=4).map(OutputsNames))

DERIVED_PATHS = st.one_of(
    ROOTS.map(DerivedPath.opaque),
    st.builds(
        lambda root, chain, outputs: DerivedPath.built(SingleDerivedPath(path=root, outputs=tuple(chain)), outputs),
        ROOTS,
        st.lists(NAMES, max_size=3),
        OUTPUTS,
    ),
)
"""`Arbitrary<DerivedPath>` (`libstore-test-support/derived-path.cc`): opaque, or built on a chain of outputs."""


@ports("DerivedPathTest.prop_round_rip")
@given(DERIVED_PATHS)
def test_a_rendered_derived_path_parses_back(path: DerivedPath) -> None:
    assert DerivedPath.parse(path.to_string()) == path


@pytest.mark.parametrize(
    "text", [f"{ROOT}!out", "/nix/store/short!out", "/elsewhere/g1w7hy3qg1w7hy3qg1w7hy3qg1w7hy3q-x"]
)
def test_the_root_of_a_derived_path_is_checked_as_a_store_path(text: str) -> None:
    """`DerivedPath::Opaque::parse` is `parseStorePath`, which refuses a short hash part and another store."""
    if text.startswith(ROOT):
        assert DerivedPath(text).base_store_path() == StorePath(ROOT)
        return
    with pytest.raises(ValueError):
        DerivedPath(text)
