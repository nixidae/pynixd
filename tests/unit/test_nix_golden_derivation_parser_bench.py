"""Nix's real derivations, `src/libstore-tests/derivation/parser-bench.cc`, through pynixd's ATerm codec.

Nix times a parse and an unparse of each, and asserts the unparse is as long as the file. pynixd asserts the
same bytes: speed is not a goal of the port. nixidae/nixidae#1693.
"""

from __future__ import annotations

import pytest

from pynixd_store.drv_parser import drv_bytes, drv_text, parse_drv
from tests._conftest.nix_golden import gtest_cases, unit_test_data

SOURCE = "libstore-tests/derivation/parser-bench.cc"

FILES = ["hello", "firefox"]

DATA: dict[str, str | None] = {f"{name}.drv": None for name in FILES}
"""The files of `data/derivation` this file reads: `None` for a port, else the reason there is none."""


def test_every_case_is_ported() -> None:
    keys = {c.key for c in gtest_cases(SOURCE)}
    assert keys == {
        f"{bench}.{name}" for bench in ("BM_ParseRealDerivationFile", "BM_UnparseRealDerivationFile") for name in FILES
    }


@pytest.mark.parametrize("name", FILES)
def test_pynixd_writes_back_the_bytes_it_read(name: str) -> None:
    raw = (unit_test_data(SOURCE) / "derivation" / f"{name}.drv").read_bytes()
    # `parser-bench.cc:25` parses under the name `test`.
    assert drv_bytes(parse_drv(drv_text(raw), name="test").serialize()) == raw
