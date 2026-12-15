"""Every file of `src/libstore-tests/derivation` has a port, and every golden file of its data a reader.

A parameterised case names its golden file in a value list, which no scan of the macros sees: a new parameter
shows up here as a new file. nixidae/nixidae#1693.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from tests._conftest.nix_golden import nix_src, unit_test_data
from tests.unit import (
    test_nix_golden_derivation_advanced_attrs as advanced_attrs,
    test_nix_golden_derivation_external_formats as external_formats,
    test_nix_golden_derivation_full_inputs as full_inputs,
    test_nix_golden_derivation_invariants as invariants,
    test_nix_golden_derivation_masked as masked,
    test_nix_golden_derivation_parser_bench as parser_bench,
    test_nix_golden_derivation_path as path,
    test_nix_golden_derivation_resolution as resolution,
    test_nix_golden_derivation_write as write,
)

if TYPE_CHECKING:
    from types import ModuleType

PORTS: list[ModuleType] = [
    advanced_attrs,
    external_formats,
    full_inputs,
    invariants,
    masked,
    parser_bench,
    path,
    resolution,
    write,
]

OTHER_SOURCES: dict[str, str] = {
    "ca/self-contained.json": "`libstore-tests/nix_api_store.cc` reads it: the C API, which pynixd does not bind",
}
"""Files of `data/derivation` that a test outside `derivation/` reads, and why there is no port here."""


def test_every_test_file_has_a_port() -> None:
    files = {p.name for p in (nix_src() / "libstore-tests" / "derivation").glob("*.cc")}
    assert files, "the scan found no file"
    assert files == {port.SOURCE.rsplit("/", 1)[1] for port in PORTS}


def test_every_golden_file_has_a_reader_or_a_reason() -> None:
    root = unit_test_data("libstore-tests/derivation.cc") / "derivation"
    found = {str(p.relative_to(root)) for p in root.rglob("*") if p.is_file()}
    assert found, "the scan found no file"
    claimed = set(OTHER_SOURCES)
    for port in PORTS:
        assert not claimed & port.DATA.keys(), f"{port.__name__} claims a file another module claims"
        claimed |= port.DATA.keys()
    assert sorted(found - claimed) == []
    assert sorted(claimed - found) == [], "an entry names no file of the pinned Nix"
