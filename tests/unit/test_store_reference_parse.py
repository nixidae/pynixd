"""Store URLs that pynixd read otherwise than Nix 2.35, each found by `tests/client/test_parse_store_reference.py`.

The comparison there runs Nix's `StoreReference::parse` through huggorm. These cases hold each fix without huggorm.
"""

from __future__ import annotations

from types import MappingProxyType

import pytest

from pynixd.store_url import StoreReference, StoreURLError


@pytest.mark.parametrize(
    "url",
    [
        "http://cache:0/",
        "http://cache:65536/",
        "http://cache:99999/",
        "file://host/cache",
        "x+file://host/cache",
        "http://a[b/",
        "http://[::1/",
        "http://[zz]/",
        "http://u@v@host/",
        "file://#/^?",
        "ssh://::1?a\\b",
        "C:\\foo\\bar",
    ],
    ids=[
        "port-0",
        "port-65536",
        "port-99999",
        "file-host",
        "file-transport-host",
        "bracket-in-host",
        "unclosed-literal",
        "bad-literal",
        "two-at",
        "caret-before-query",
        "fallback-bad-query",
        "windows-path",
    ],
)
def test_nix_refuses_it(url: str) -> None:
    """`url.cc:20` reads the authority: a port is 1 to 65535, a host is a name or a literal, and a file URL has no
    host (`url.cc:185`). `url.cc:132` finds the query at the first `?` anywhere, so a `^` in a fragment before it
    stays a `^`, which boost refuses. The fallback (`store-reference.cc:86`) refuses a bad query too."""
    with pytest.raises(StoreURLError):
        StoreReference.parse(url)


@pytest.mark.parametrize(
    ("url", "authority"),
    [
        ("ssh://::1", "[::1]"),
        ("ssh://u@fe80::1%eth0?a=b", "u@[fe80::1%25eth0]"),
        ("ssh://[fe80::1%eth0]", "[fe80::1%25eth0]"),
    ],
)
def test_an_unbracketed_ipv6_host_gets_its_brackets(url: str, authority: str) -> None:
    """`store-reference.cc:120`: Nix's back-compat shim brackets the address and escapes the `%` of a zone id."""
    assert StoreReference.parse(url).authority == authority


def test_a_zone_id_may_hold_an_escape() -> None:
    """RFC 6874 allows an escape in a zone id, and so does Nix's `parseURL`. `urlsplit` hands the host to
    `ipaddress`, which refuses it with a `ValueError` that is no `StoreURLError` (nixidae/nixidae#1709)."""
    ref = StoreReference.parse("ssh://u@[fe80::1%25%41eth0]?a=b")
    assert (ref.scheme, ref.authority, ref.path) == ("ssh", "u@[fe80::1%25%41eth0]", "")


def test_the_scheme_keeps_its_case() -> None:
    """Nix's store registry matches a scheme exactly, so `HTTP://` opens no HTTP store; `urlsplit` lowers it."""
    assert StoreReference.parse("HTTP://cache/").scheme == "HTTP"


def test_a_file_url_with_no_path_names_the_root() -> None:
    """`url.cc:191`."""
    assert StoreReference.parse("file://").path == "/"


def test_a_bare_path_is_absolute_and_encoded() -> None:
    """`store-reference.cc:113` encodes the absolute, canonical path, so a reader that decodes it gets it back: the
    directory `%41` stays `%41`, and a leading `//` is one `/`."""
    assert StoreReference.parse("//srv/%41?trusted=1") == StoreReference(
        "local", "", "/srv/%2541", MappingProxyType({"trusted": "1"})
    )


def test_an_authority_follows_only_the_first_colon() -> None:
    """In `s:sh://u@[::1]` the scheme is `s`, so the `[` is in the path, and boost refuses it there. Nix's fallback
    then reads `sh://u@` as user information before the IPv6 address."""
    assert StoreReference.parse("s:sh://u@[fe80::1%25eth0]").authority == "sh://u@[fe80::1%2525eth0]"
