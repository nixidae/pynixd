"""Content-address methods against `src/libstore-tests/content-address.cc` (nixidae/nixidae#1693).

pynixd renders a method (`Method.render`) and never parses its name: Nix parses one from a command-line flag
(`misc-store-flags.cc:119`), the evaluator (`primops.cc:1573`) and JSON (`content-address.cc:324`), and pynixd
has none of the three.
"""

from __future__ import annotations

import pytest

from pynixd_store.content_address import Method
from tests._conftest.nix_golden import unaccounted

SOURCE = "libstore-tests/content-address.cc"

NO_PARSE = "pynixd parses no method name: Nix parses one from a flag, the evaluator and JSON, which pynixd lacks"
NO_JSON = "pynixd has no JSON codec of a content address: no operation it serves carries one"

NOT_PORTED: dict[str, str] = {
    "ContentAddressMethodTest.testRoundTripPrintParse_1": NO_PARSE,
    "ContentAddressMethodTest.testRoundTripPrintParse_2": NO_PARSE,
    "ContentAddressMethod.testParseContentAddressMethodOptException": NO_PARSE,
    "ContentAddressJsonTest.from_json": NO_JSON,
    "ContentAddressJsonTest.to_json": NO_JSON,
}

DATA: dict[str, str | None] = {
    "content-address/text.json": NO_JSON,
    "content-address/nar.json": NO_JSON,
}

METHODS = [(Method.TEXT, "text"), (Method.FLAT, "flat"), (Method.NAR, "nar"), (Method.GIT, "git")]
"""`methods` (`content-address.cc:13`)."""


def test_every_case_is_ported_or_has_a_reason() -> None:
    missing, stale = unaccounted(SOURCE, (), NOT_PORTED)
    assert missing == []
    assert stale == [], "an entry names no case of the pinned Nix"


@pytest.mark.parametrize(("method", "name"), METHODS)
def test_a_method_renders_as_nix_renders_it(method: Method, name: str) -> None:
    """The render half of `testRoundTripPrintParse_2`."""
    assert method.render() == name
