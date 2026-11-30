"""Store URLs against `src/libstore-tests/store-reference.cc` (nixidae/nixidae#1693).

pynixd parses a substituter's URL (`StoreReference.parse`) and opens a store for the schemes in `SCHEMES`; any
other URL goes to the daemon, which parses it as Nix does. So a case of a scheme pynixd opens must give Nix's
scheme, authority and parameters, and a case of any other must give no store of pynixd's own.
"""

from __future__ import annotations

from types import MappingProxyType

import pytest

from pynixd.store_url import SCHEMES, StoreReference, spec_for
from tests._conftest.nix_golden import GtestCase, gtest_cases, unaccounted, unit_test_data

SOURCE = "libstore-tests/store-reference.cc"

AUTO, DAEMON, LOCAL = "Auto", "Daemon", "Local"

EXPECTED: dict[str, tuple[str, str, dict[str, str]]] = {
    "auto": (AUTO, "", {}),
    "auto_param": (AUTO, "", {"root": "/foo/bar/baz"}),
    "local_1": ("local", "", {"root": "/foo/bar/baz"}),
    "local_2": ("local", "/foo/bar/baz", {"trusted": "true"}),
    "local_3": ("local", "", {"root": "/foo bar/baz"}),
    "local_3_no_percent": ("local", "", {"root": "/foo bar/baz"}),
    "local_shorthand_1": ("local", "", {"root": "/foo/bar/baz"}),
    "local_shorthand_path_unix": ("local", "/foo/bar/baz", {"trusted": "true"}),
    "local_shorthand_3": (LOCAL, "", {}),
    "unix": ("unix", "", {"max-connections": "7", "trusted": "true"}),
    "unix_shorthand": ("unix", "", {"max-connections": "7", "trusted": "true"}),
    "ssh": ("ssh", "localhost", {}),
    "daemon_shorthand": (DAEMON, "", {}),
    "ssh_unbracketed_ipv6_1": ("ssh", "[::1]", {}),
    "ssh_unbracketed_ipv6_2": ("ssh", "userinfo@[fea5:23e1:3916:fc24:cb52:2837:2ecb:ea8e]", {}),
    "ssh_unbracketed_ipv6_3": ("ssh", "userinfo@[fea5:23e1:3916:fc24:cb52:2837:2ecb:ea8e]", {"a": "b", "c": "d"}),
    **{
        f"ssh_unbracketed_ipv6_{n}": (
            "ssh",
            "userinfo@[fea5:23e1:3916:fc24:cb52:2837:2ecb:ea8e%25eth0]",
            {"a": "b", "c": "d"},
        )
        for n in (4, 5, 7)
    },
    "ssh_unbracketed_ipv6_6": ("ssh", "userinfo@[fea5:23e1:3916:fc24:cb52:2837:2ecb:ea8e%2525]", {"a": "b", "c": "d"}),
    "ssh_unbracketed_ipv6_8": ("ssh", "[fea5:23e1:3916:fc24:cb52:2837:2ecb:ea8e%25eth0]", {"a": "b", "c": "d"}),
    "ssh_unbracketed_ipv6_9": ("ssh", "[fea5:23e1:3916:fc24:cb52:2837:2ecb:ea8e%25eth0]", {}),
}
"""Each stem's `StoreReference` in the C++ case: the variant or the scheme, the authority, and the parameters."""

NO_RENDER = "pynixd never renders a store reference: it passes the URL it was given on"

WINDOWS = "URI_TEST_READ.local_shorthand_path_windows,localExample_windows"

READS = [c for c in gtest_cases(SOURCE) if c.fixture in {"URI_TEST", "URI_TEST_READ"} and c.key != WINDOWS]
"""Each case that reads its golden file; a `URI_TEST` also writes it."""

NOT_PORTED: dict[str, str] = {WINDOWS: "the case is `#ifdef _WIN32`, and pynixd runs on Unix only"}

DATA: dict[str, str | None] = {
    **{f"store-reference/{stem}.txt": None for stem in EXPECTED},
    "store-reference/local_shorthand_path_windows.txt": "a Windows path: the case is `#ifdef _WIN32`",
}


def test_every_case_is_ported_or_has_a_reason() -> None:
    missing, stale = unaccounted(SOURCE, {c.key for c in READS}, NOT_PORTED)
    assert missing == []
    assert stale == [], "an entry names no case of the pinned Nix"


def test_every_case_has_an_expectation() -> None:
    assert sorted(c.args[0] for c in READS) == sorted(EXPECTED)


@pytest.mark.parametrize("case", READS, ids=lambda c: c.args[0])
def test_pynixd_parses_a_store_url_as_nix_does(case: GtestCase) -> None:
    """`URI_TEST_WRITE` has no counterpart: `NO_RENDER`."""
    url = (unit_test_data(SOURCE) / "store-reference" / f"{case.args[0]}.txt").read_text("utf-8")
    scheme, authority, params = EXPECTED[case.args[0]]
    if scheme not in SCHEMES:
        assert spec_for(url) is None
        return
    ref = StoreReference.parse(url)
    assert (ref.scheme, ref.authority + ref.path, ref.params) == (scheme, authority, MappingProxyType(params))
