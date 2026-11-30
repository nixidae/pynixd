"""Path info, narinfo and build result against `src/libstore-tests/{path-info,nar-info,build-result}.cc`.

Those files test the JSON of `ValidPathInfo`, `NarInfo` and `BuildResult`, which pynixd has no codec for: the
daemon protocol carries binary path infos and build results, a binary cache serves narinfo text, and the JSON a
structured-attrs build reads is `pathInfoToJSON`, another format (`parsed-derivations.cc:74` says not to use
`ValidPathInfo::toJSON` there). `shortRefs` is what the narinfo `References:` line prints, and is ported.
nixidae/nixidae#1693.
"""

from __future__ import annotations

import hashlib

import pytest

from nix_daemon_protocol.content_address import ContentAddress as WireContentAddress
from nix_daemon_protocol.nar_hash import NARHash
from nix_daemon_protocol.path_info import UnkeyedValidPathInfo
from nix_daemon_protocol.valid_path_info import ValidPathInfo
from nix_daemon_protocol.wire_time import Time
from pynixd_store.content_address import ContentAddress, Method, content_addressed_path
from pynixd_store.store_path import StorePath
from tests._conftest.nix_golden import gtest_cases, unaccounted, unit_test_data

SOURCES = {
    "libstore-tests/path-info.cc": "path-info",
    "libstore-tests/nar-info.cc": "nar-info",
    "libstore-tests/build-result.cc": "build-result",
}

NO_JSON = (
    "pynixd has no JSON codec of a path info, a narinfo or a build result; the protocol and caches carry other forms"
)

SHORT_REFS = "PathInfoTestV2.PathInfo_full_shortRefs"

NOT_PORTED: dict[str, dict[str, str]] = {
    source: {c.key: NO_JSON for c in gtest_cases(source) if c.key != SHORT_REFS} for source in SOURCES
}


def data_files() -> dict[str, str | None]:
    """The golden files of the three directories; a module-level dict would read the Nix source at import."""
    root = unit_test_data("libstore-tests/path-info.cc")
    return {
        str(p.relative_to(root)): NO_JSON
        for directory in SOURCES.values()
        for p in (root / directory).rglob("*")
        if p.is_file()
    }


@pytest.mark.parametrize("source", SOURCES)
def test_every_case_is_ported_or_has_a_reason(source: str) -> None:
    ported = {SHORT_REFS} if source.endswith("path-info.cc") else set()
    missing, stale = unaccounted(source, ported, NOT_PORTED[source])
    assert missing == []
    assert stale == [], "an entry names no case of the pinned Nix"


def test_the_references_print_by_base_name_in_order() -> None:
    """`makeFullKeyed` (`path-info.cc:49`): a NAR-hashed `foo` that refers to `bar` and to itself."""
    bar = "/nix/store/g1w7hy3qg1w7hy3qg1w7hy3qg1w7hy3q-bar"
    address = ContentAddress(Method.NAR, "sha256", hashlib.sha256(b"(...)").digest())
    foo = content_addressed_path(address, "foo", [bar], "/nix/store", self_reference=True)
    assert foo == "/nix/store/n5wkd9frr45pa74if5gpz9j7mifg27fh-foo"
    info = ValidPathInfo(
        path=StorePath(foo),
        info=UnkeyedValidPathInfo(
            deriver=None,
            nar_hash=NARHash(hash="00" * 32),
            references={StorePath(bar), StorePath(foo)},
            registration_time=Time(ts=0),
            nar_size=34878,
            ultimate=False,
            sigs=set(),
            ca=WireContentAddress(value=address.render()),
        ),
    )
    [line] = [line for line in info.to_narinfo().splitlines() if line.startswith("References: ")]
    assert line.removeprefix("References: ").split() == [
        "g1w7hy3qg1w7hy3qg1w7hy3qg1w7hy3q-bar",
        "n5wkd9frr45pa74if5gpz9j7mifg27fh-foo",
    ]
