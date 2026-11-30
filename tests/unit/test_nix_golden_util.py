"""Sizes and string rewrites against `src/libutil-tests/util.cc` (nixidae/nixidae#1693).

`renderSize` is `optimise.render_size`, which the collector and the optimiser print. `rewriteStrings` is the rewrite of
a resolved derivation's placeholders. The other cases test C++ string and container helpers; pynixd uses Python's
`str` and `dict` methods.
"""

from __future__ import annotations

import pytest

from pynixd.goals.resolution import _rewrite_strings
from pynixd_store.optimise import render_size
from tests._conftest.nix_golden import unaccounted

SOURCE = "libutil-tests/util.cc"

PORTED = {
    "getSizeUnit.misc",
    "renderSize.misc",
    "rewriteStrings.emptyString",
    "rewriteStrings.emptyRewrites",
    "rewriteStrings.successfulRewrite",
    "rewriteStrings.doesntOccur",
}

HELPER = "a C++ string or container helper; pynixd uses Python's own"
NO_ALIGN = "pynixd renders a size only with its unit and with no padding: no Nix message it copies aligns a column"

NOT_PORTED: dict[str, str] = {
    "getCommonSizeUnit.misc": NO_ALIGN,
    "renderSizeWithoutUnit.misc": NO_ALIGN,
    **{
        key: HELPER
        for key in (
            "hasPrefix.emptyStringHasNoPrefix",
            "hasPrefix.emptyStringIsAlwaysPrefix",
            "hasPrefix.trivialCase",
            "hasSuffix.emptyStringHasNoSuffix",
            "hasSuffix.trivialCase",
            "getLine.all",
            "toLower.emptyString",
            "toLower.nonLetters",
            "toLower.umlauts",
            "string2Float.emptyString",
            "string2Float.trivialConversions",
            "string2Int.emptyString",
            "string2Int.trivialConversions",
            "replaceStrings.emptyString",
            "replaceStrings.successfulReplace",
            "replaceStrings.doesntOccur",
            "trim.emptyString",
            "trim.removesWhitespace",
            "chomp.emptyString",
            "chomp.removesWhitespace",
            "quoteStrings.empty",
            "quoteStrings.emptyStrings",
            "quoteStrings.trivialQuote",
            "quoteStrings.quotedStrings",
            "get.emptyContainer",
            "get.getFromContainer",
            "getOr.emptyContainer",
            "getOr.getFromContainer",
            "markLast.empty",
            "markLast.singleElement",
            "markLast.multipleElements",
            "markLast.mutateThroughReference",
            "stringsToCharPtrs.rejectsNulBytes",
        )
    },
}

DATA: dict[str, str | None] = {}

KIB = 1024
GIB = KIB**3


def test_every_case_is_ported_or_has_a_reason() -> None:
    missing, stale = unaccounted(SOURCE, PORTED, NOT_PORTED)
    assert missing == []
    assert stale == [], "an entry names no case of the pinned Nix"


@pytest.mark.parametrize(
    ("size", "rendered"),
    [
        (0, "0.0 KiB"),
        (100, "0.1 KiB"),
        (972, "0.9 KiB"),
        (973, "1.0 KiB"),
        (KIB, "1.0 KiB"),
        (-KIB, "-1.0 KiB"),
        (KIB * KIB, "1024.0 KiB"),
        (1100 * KIB, "1.1 MiB"),
        (2 * GIB, "2.0 GiB"),
        (2100 * GIB, "2.1 TiB"),
    ],
)
def test_a_size_renders_in_its_unit(size: int, rendered: str) -> None:
    """`renderSize` without `align`, and the unit `getSizeUnit` picks."""
    assert render_size(size) == rendered


@pytest.mark.parametrize(
    ("text", "rewrites", "expected"),
    [
        ("", {"this": "that"}, ""),
        ("this and that", {}, "this and that"),
        ("this and that", {"this": "that"}, "that and that"),
        ("this and that", {"foo": "bar"}, "this and that"),
    ],
    ids=["empty", "no-rewrites", "rewrite", "absent"],
)
def test_a_rewrite_replaces_each_occurrence(text: str, rewrites: dict[str, str], expected: str) -> None:
    assert _rewrite_strings(text, rewrites) == expected
