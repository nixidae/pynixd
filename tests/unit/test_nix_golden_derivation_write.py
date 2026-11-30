"""`Store::writeDerivation`, `src/libstore-tests/derivation/write.cc`, which pynixd has no port of.

The case writes a derivation to a `dummy://` store, then asserts that a read-only one refuses it. pynixd writes
no derivation: a client computes the path and adds the text (`AddToStore`), and the path pynixd computes for a
derivation, `compute_store_path`, is tested against Nix's in `test_nix_golden_derivation_masked.py`. pynixd has
no dummy store. nixidae/nixidae#1693.
"""

from __future__ import annotations

from tests._conftest.nix_golden import gtest_cases

SOURCE = "libstore-tests/derivation/write.cc"

DATA: dict[str, str | None] = {}


def test_the_file_is_still_there_to_port() -> None:
    """A Nix that adds a case here fails this, so the mapping of nixidae/nixidae#1693 sees it."""
    assert {c.key for c in gtest_cases(SOURCE)} == {"WriteDerivationTest.addToStoreFromDumpCalledOnce"}
