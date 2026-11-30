"""`DownstreamPlaceholder` against `src/libstore-tests/downstream-placeholder.cc` (nixidae/nixidae#1693).

pynixd needs no experimental feature to compute a placeholder: the feature checks of the Nix cases have no
counterpart.
"""

from __future__ import annotations

from pynixd.goals.resolution import downstream_placeholder, downstream_placeholder_unknown_derivation
from pynixd_store.store_path import StorePath
from pynixd_store.utils import nix32_decode
from tests._conftest.nix_golden import unaccounted

SOURCE = "libstore-tests/downstream-placeholder.cc"

PORTED = {"DownstreamPlaceholder.unknownCaOutput", "DownstreamPlaceholder.unknownDerivation"}

NOT_PORTED: dict[str, str] = {}

DATA: dict[str, str | None] = {}


def test_every_case_is_ported_or_has_a_reason() -> None:
    missing, stale = unaccounted(SOURCE, PORTED, NOT_PORTED)
    assert missing == []
    assert stale == [], "an entry names no case of the pinned Nix"


def test_an_unknown_ca_output_renders_as_nix_renders_it() -> None:
    placeholder = downstream_placeholder(StorePath("g1w7hy3qg1w7hy3qg1w7hy3qg1w7hy3q-foo.drv"), "out")
    assert placeholder == "/0c6rn30q4frawknapgwq386zq358m8r6msvywcvc89n6m5p2dgbz"


def test_an_unknown_derivation_renders_as_nix_renders_it() -> None:
    parent = downstream_placeholder(StorePath("g1w7hy3qg1w7hy3qg1w7hy3qg1w7hy3q-foo.drv.drv"), "out")
    placeholder = downstream_placeholder_unknown_derivation(nix32_decode(parent.removeprefix("/")), "out")
    assert placeholder == "/0gn6agqxjyyalf0dpihgyf49xq5hqxgw100f0wydnj6yqrhqsb3w"
