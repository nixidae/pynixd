"""A derivation's path against `src/libstore-tests/derivation/path.cc` (nixidae/nixidae#1693).

`DerivationPath::require` is `derivation_name`, which refuses a path with no `.drv` in Nix's words, and
`DerivationPath::tryFrom` is `StorePath.is_derivation`.
"""

from __future__ import annotations

import re
from typing import TYPE_CHECKING

import pytest

from nix_daemon_protocol.build_derivation import derivation_name
from nix_daemon_protocol.store_path import StorePath
from tests._conftest.nix_golden import unaccounted

if TYPE_CHECKING:
    from collections.abc import Callable

SOURCE = "libstore-tests/derivation/path.cc"

ANSI = re.compile(r"\x1b\[[0-9;]*m")

DRV = StorePath("c015dhfh5l0lp6wxyvdn7bmwhbbr6hr9-dep2.drv")
NOT_DRV = StorePath("c015dhfh5l0lp6wxyvdn7bmwhbbr6hr9-dep2")

NOT_PORTED: dict[str, str] = {
    "DerivationPath.derivedPathMapRoots": (
        "pynixd has no `DerivedPathMap`: a derivation's inputs are a dict keyed by `StorePath`, and only the parser "
        "refuses a key that is no `.drv` (`DerivationTest.BadATerm_inputDrvNotDerivation`)"
    ),
}

DATA: dict[str, str | None] = {}
"""The files of `data/derivation` this file reads: none."""

HAND_PORTED: set[str] = set()


def ports[F](*keys: str) -> Callable[[F], F]:
    def mark(test: F) -> F:
        HAND_PORTED.update(keys)
        return test

    return mark


def test_every_case_is_ported_or_has_a_reason() -> None:
    missing, stale = unaccounted(SOURCE, HAND_PORTED, NOT_PORTED)
    assert missing == []
    assert stale == [], "an entry names no case of the pinned Nix"
    assert sorted(HAND_PORTED & NOT_PORTED.keys()) == [], "a case is both ported and not"


@ports("DerivationPath.acceptsDerivation")
def test_a_drv_path_is_a_derivation_path() -> None:
    assert DRV.is_derivation()
    assert derivation_name(DRV) == "dep2"


@ports("DerivationPath.rejectsNonDerivation")
def test_a_path_with_no_drv_is_refused() -> None:
    """`DerivationPath::require` throws `FormatError` (`path.cc:97`); `tryFrom` answers nothing."""
    assert not NOT_DRV.is_derivation()
    with pytest.raises(ValueError) as refused:  # noqa: PT011 -- the message is the assertion
        derivation_name(NOT_DRV)
    assert ANSI.sub("", str(refused.value)) == (
        "store path 'c015dhfh5l0lp6wxyvdn7bmwhbbr6hr9-dep2' is not a valid derivation path"
    )
