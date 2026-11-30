"""Derived-path edge cases as Nix 2.35.3 answers them. nixidae/nixidae#1005."""

from __future__ import annotations

import pytest

from nix_daemon_protocol.derived_path import DerivedPath, OutputsAll, OutputsNames
from pynixd_store.content_address import check_name
from pynixd_store.hintfmt import magenta

DRV = "/nix/store/00000000000000000000000000000001-a.drv"


@pytest.mark.parametrize(
    ("name", "reason"),
    [
        ("", "name must not be empty"),
        ("*nope", f"name '{magenta('*nope')}' contains illegal character '{magenta('*')}'"),
        (".", f"name '{magenta('.')}' is not valid"),
        (
            "..-x",
            f"name '{magenta('..-x')}' is not valid: first dash-separated component must not be '{magenta('..')}'",
        ),
    ],
)
def test_an_output_name_nix_refuses_is_refused(name: str, reason: str) -> None:
    """`checkName` at `path.cc:12-38`, its arguments magenta as `HintFmt` renders them."""
    with pytest.raises(ValueError) as refused:
        check_name(name)
    assert str(refused.value) == reason


def test_a_bad_name_in_a_derived_path_is_refused() -> None:
    """`build.sh:104`: `^*nope` must fail."""
    with pytest.raises(ValueError, match="illegal character"):
        DerivedPath(f"{DRV}!*nope")


def test_an_empty_output_list_is_refused_at_read() -> None:
    """`OutputsSpec::parse` (`outputs-spec.cc:34`) splits `drv!` into one empty name, and `checkName` refuses it
    (nixidae/nixidae#1005, item 6). The clients of Nix 2.34.8 and 2.35.2 refuse `drv^` before they connect."""
    with pytest.raises(ValueError, match="name must not be empty"):
        DerivedPath(f"{DRV}!")


def test_the_store_path_is_refused_before_the_outputs() -> None:
    """`parseWithSingle` is an argument of `Built::parse` (`derived-path.cc:158`): Nix reads the derivation first.
    Found by `tests/client/test_parse_derived_path.py` (nixidae/nixidae#1709)."""
    with pytest.raises(ValueError, match="not an absolute path"):
        DerivedPath.parse(f"0{DRV}^")


def test_of_several_bad_names_the_first_by_byte_is_named() -> None:
    """`OutputsSpec::parse` (`outputs-spec.cc:38`) checks a `std::set` in order: `!out` before `"out`, whatever the
    order in the text. Found by `tests/client/test_parse_derived_path.py` (nixidae/nixidae#1709).

    Six names in each of four sets: a check in hash order names the first by byte in all four by chance once in
    1296 runs."""
    for suffix in "wxyz":
        names = [f"{c}{suffix}" for c in '&%$#"!']
        with pytest.raises(ValueError, match=f"name '.*!{suffix}.*' contains"):
            DerivedPath.parse(f"{DRV}^{','.join(names)}")


def test_a_star_inside_a_chain_is_a_name_and_not_every_output() -> None:
    """`a.drv^*^bin`: the outer level asks for an output literally named `*`."""
    outer = DerivedPath(f"{DRV}!*!bin").outer

    assert isinstance(outer.outputs, OutputsNames)
    assert not isinstance(outer.outputs, OutputsAll)
    assert isinstance(DerivedPath(f"{DRV}!*").outputs, OutputsAll)
