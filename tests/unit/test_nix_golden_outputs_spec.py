"""Output specs against `src/libstore-tests/outputs-spec.cc` (nixidae/nixidae#1693).

`OutputsSpec::parse` is `parse_outputs_spec`, which reads the outputs of a derived path on the wire. Nix's
`ExtendedOutputsSpec` is the form of an installable on the command line, and the subset, union and JSON forms
serve the client too; pynixd has none of them.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest
from hypothesis import given, strategies as st

from nix_daemon_protocol.derived_path import OutputsAll, OutputsNames, OutputsSpec, parse_outputs_spec
from tests._conftest.nix_golden import GtestCase, c_string, gtest_cases, nix_src, unaccounted

if TYPE_CHECKING:
    from collections.abc import Callable

SOURCE = "libstore-tests/outputs-spec.cc"

CLI = "`ExtendedOutputsSpec` is the form of an installable on the command line, which pynixd does not read"
NO_SET_OPS = "pynixd has no subset or union of output specs: a goal keeps the set of output names it wants"
NO_JSON = "pynixd has no JSON codec of an output spec: no operation it serves carries one"

NOT_PORTED: dict[str, str] = {
    **{f"OutputsSpecTest.{n}": NO_SET_OPS for n in ("subsets_all_all", "subsets_names_all", "subsets_names_names_eq")},
    **{f"OutputsSpecTest.{n}": NO_SET_OPS for n in ("subsets_names_names_noneq", "not_subsets_all_names")},
    **{f"OutputsSpecTest.{n}": NO_SET_OPS for n in ("not_subsets_names_names", "union_all_all", "union_all_names")},
    **{f"OutputsSpecTest.{n}": NO_SET_OPS for n in ("union_names_all", "union_names_names")},
    **{f"ExtendedOutputsSpecTest.{n}": CLI for n in ("default", "all", "out", "out_bin", "many_carrot")},
    "MAKE_TEST_P.OutputsSpecJsonTest,OutputsSpec": NO_JSON,
    "MAKE_TEST_P.ExtendedOutputsSpecJsonTest,ExtendedOutputsSpec": NO_JSON,
}

DATA: dict[str, str | None] = {
    **{f"outputs-spec/{stem}.json": NO_JSON for stem in ("all", "name", "names")},
    **{f"outputs-spec/extended/{stem}.json": NO_JSON for stem in ("def", "all", "name", "names")},
}

HAND_PORTED: set[str] = set()


def ports[F](*keys: str) -> Callable[[F], F]:
    def mark(test: F) -> F:
        HAND_PORTED.update(keys)
        return test

    return mark


def bad(fixture: str) -> list[GtestCase]:
    """The `TEST_DONT_PARSE` cases of *fixture*: the file defines the macro once for each spec type."""
    text = (nix_src() / SOURCE).read_text("utf-8")
    boundary = text.index("TEST_F(ExtendedOutputsSpecTest")
    found = [c for c in gtest_cases(SOURCE) if c.fixture == "TEST_DONT_PARSE"]
    first_extended = text.count("\n", 0, boundary) + 1
    return [c for c in found if (c.line < first_extended) == (fixture == "OutputsSpecTest")]


for case in bad("ExtendedOutputsSpecTest"):
    NOT_PORTED[case.key] = CLI


def test_every_case_is_ported_or_has_a_reason() -> None:
    missing, stale = unaccounted(SOURCE, HAND_PORTED, NOT_PORTED)
    assert missing == []
    assert stale == [], "an entry names no case of the pinned Nix"


@ports("OutputsSpecTest.no_empty_names")
def test_an_empty_list_of_names_is_refused() -> None:
    """Nix asserts a `Names` is never empty; the parse is where pynixd would make one (`drv^`)."""
    with pytest.raises(ValueError, match="name must not be empty"):
        parse_outputs_spec("")


BAD = bad("OutputsSpecTest")
HAND_PORTED.update(c.key for c in BAD)


@pytest.mark.parametrize("case", BAD, ids=lambda c: c.args[0])
def test_a_bad_spec_is_refused(case: GtestCase) -> None:
    with pytest.raises(ValueError):
        parse_outputs_spec(c_string(case.args[1], {}))


@ports(
    "OutputsSpecTest.all",
    "OutputsSpecTest.names_out",
    "OutputsSpecTest.names_underscore",
    "OutputsSpecTest.names_numeric",
    "OutputsSpecTest.names_out_bin",
)
@pytest.mark.parametrize(
    ("text", "expected", "rendered"),
    [
        ("*", OutputsAll(), "*"),
        ("out", OutputsNames(frozenset({"out"})), "out"),
        ("a_b", OutputsNames(frozenset({"a_b"})), "a_b"),
        ("01", OutputsNames(frozenset({"01"})), "01"),
        ("out,bin", OutputsNames(frozenset({"out", "bin"})), "bin,out"),
    ],
)
def test_a_spec_parses_and_renders_as_nix_does(text: str, expected: OutputsSpec, rendered: str) -> None:
    assert parse_outputs_spec(text) == expected
    assert expected.to_string() == rendered


NAMES = st.text("0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz+-._?=", min_size=1, max_size=40).filter(
    lambda n: n not in {".", ".."} and not n.startswith((".-", "..-"))
)
"""`Arbitrary<OutputsSpec>` (`libstore-test-support/outputs-spec.cc`) draws names `checkName` takes."""

SPECS = st.one_of(st.just(OutputsAll()), st.frozensets(NAMES, min_size=1, max_size=5).map(OutputsNames))


@ports("OutputsSpec.prop_round_rip")
@given(SPECS)
def test_a_rendered_spec_parses_back(spec: OutputsSpec) -> None:
    assert parse_outputs_spec(spec.to_string()) == spec
