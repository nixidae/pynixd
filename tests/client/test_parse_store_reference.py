"""Store URLs: pynixd's reading against Nix's `StoreReference::parse` (nixidae/nixidae#1709).

Both sides accept a text or both refuse it. On accept, the parts must mean the same: Nix renders its authority and
path again, percent-encoded its own way, and pynixd keeps them as written, so each side's parts are decoded before
the comparison. A refusal is compared by verdict alone: pynixd writes no message, and the daemon refuses in Nix's
words.
"""

from __future__ import annotations

import string
from urllib.parse import unquote

import huggorm  # type: ignore[import-not-found]  # the type gate has no huggorm; see default.nix
import pytest
from huggorm.errors import NixError  # type: ignore[import-not-found]  # the type gate has no huggorm; see default.nix
from hypothesis import given, strategies as st

from pynixd.store_url import StoreReference, StoreURLError
from pynixd_store.url import split_url
from tests._conftest.nix_golden import nix_src
from tests.client.parsers import EXTENDED, STANDARD, TRICKY, Accepted, Refused, mutated

type Parts = tuple[str, str | None, str | None, str | None, int | None, list[str], dict[str, str]]
"""The scheme, the user, the password, the host, the port, the path's segments, and the query parameters, decoded."""

SEEDS = sorted(p.read_text() for p in (nix_src() / "libstore-tests" / "data" / "store-reference").glob("*.txt"))

_text = st.text(alphabet=TRICKY, max_size=8)
_word = st.text(alphabet=string.ascii_letters + string.digits + "-._~", max_size=6)
_schemes = st.one_of(
    st.sampled_from(["file", "http", "https", "s3", "ssh", "ssh-ng", "unix", "local", "HTTP", "x+file"]),
    st.text(alphabet=string.ascii_letters + string.digits + "+-.", max_size=6),
)
_ports = st.one_of(st.just(""), st.sampled_from([":", ":0", ":22", ":08080", ":65535", ":65536", ":99999"]))
_hosts = st.tuples(
    st.sampled_from(["", "u@", "u:p@", "%41@", "u@v@"]),
    st.one_of(
        st.sampled_from(["", "host", "HoSt", "[::1]", "[fe80::1%25eth0]", "[v1.x]", "[V1.x]", "10.0.0.1", "::1"]), _text
    ),
    _ports,
).map("".join)
_paths = st.lists(st.one_of(_word, _text), max_size=3).map(lambda segments: "".join("/" + s for s in segments))
_queries = st.lists(st.tuples(st.one_of(_word, _text), st.one_of(_word, _text)), max_size=3).map(
    lambda pairs: "&".join(f"{k}={v}" for k, v in pairs)
)


@st.composite
def _urls(draw: st.DrawFn) -> str:
    url = f"{draw(_schemes)}://{draw(_hosts)}{draw(_paths)}"
    if draw(st.booleans()):
        url += "?" + draw(_queries)
    if draw(st.booleans()):
        url += "#" + draw(_text)
    return url


_words = st.sampled_from(["", "auto", "daemon", "local", "/nix/store", "rel/store", "::1", "x:y", "x:/y"]).map(
    lambda word: word + ("?" + "a=b" if word.endswith("e") else "")
)
urls = mutated(st.one_of(st.sampled_from(SEEDS), _urls(), _words))

ARMS = {
    "": "StoreReferenceAuto",
    "auto": "StoreReferenceAuto",
    "daemon": "StoreReferenceDaemon",
    "local": "StoreReferenceLocal",
}
"""The variant of a reference pynixd keeps with no scheme, by the word it keeps as its path."""


def _unquote(text: str) -> str:
    """Percent-decoded as Nix holds it: a byte that is no UTF-8 stays, as a lone surrogate."""
    return unquote(text, errors="surrogateescape")


def decoded(scheme: str, authority_and_path: str, params: dict[str, str]) -> Parts:
    # `split_url`, not `urlsplit`: that one refuses a zone id with an escape, which Nix and pynixd accept.
    split = split_url(f"//{authority_and_path}")
    try:
        port = split.port
    except ValueError:
        # No port: a URL with no authority keeps only its path (`a::b`). Compare it decoded and whole.
        return (scheme, None, None, _unquote(authority_and_path), None, [], params)

    def part(value: str | None) -> str | None:
        return None if value is None else _unquote(value)

    # Not `split.hostname`: it lowers the case, and a difference in case is one to see.
    host = split.netloc.rpartition("@")[2]
    host = host[1 : host.find("]")] if host.startswith("[") else host.partition(":")[0]
    return (
        scheme,
        part(split.username),
        part(split.password),
        _unquote(host),
        port,
        [_unquote(segment) for segment in split.path.split("/")],
        params,
    )


def nix(url: str) -> Accepted[Parts] | Refused:
    try:
        ref = huggorm.parse_store_reference(url)
    except NixError as error:
        return Refused(str(error))
    params = dict(ref.params())
    kind = ref.variant()
    if not isinstance(kind, huggorm.StoreReferenceSpecified):
        return Accepted((type(kind).__name__, None, None, None, None, [], params))
    return Accepted(decoded(kind.scheme(), kind.authority(), params))


def pynixd(url: str) -> Accepted[Parts] | Refused:
    try:
        ref = StoreReference.parse(url)
    except StoreURLError as error:
        return Refused(str(error))
    # Nix's IPv6 fallback takes an empty scheme too (`://::1`), and keeps the authority.
    if not ref.scheme and not ref.authority:
        return Accepted((ARMS[ref.path], None, None, None, None, [], dict(ref.params)))
    return Accepted(decoded(ref.scheme, ref.authority + ref.path, dict(ref.params)))


def _pads_a_zone() -> bool:
    ref = huggorm.parse_store_reference("ssh://[fe80::1%25eth0]")
    # Nix percent-encodes the NUL bytes again: `[fe80::1%25eth0%00%00]`.
    return "%00" in ref.variant().authority()


PADS_A_ZONE = _pads_a_zone()
"""Whether this lane's Nix pads the host of an IPv6 zone id with NUL bytes, two for each escape. Determinate's
lane does, likely through boost.url 1.91 (nixidae/nixidae#1730); pynixd reads it as the other lanes do."""


def compare(url: str) -> None:
    ours, theirs = pynixd(url), nix(url)
    if PADS_A_ZONE and isinstance(theirs, Accepted) and "\x00" in (theirs.parts[3] or "") and "\x00" not in url:
        return
    assert ours == theirs


@pytest.mark.parametrize("url", SEEDS)
def test_a_golden_url_reads_the_same(url: str) -> None:
    compare(url)


@pytest.mark.parametrize(
    "url",
    [
        "local://?root=/foo%bar/baz",  # `%ba` is a byte that is no UTF-8 (nixidae/nixidae#1711)
        "ssh://[V1.x]",  # the NIX-DEFECT of `_IPVFUTURE` (Lillecarl/nix#445)
    ],
)
def test_a_found_url_reads_the_same(url: str) -> None:
    """URLs the extended run found, held on every lane."""
    compare(url)


@STANDARD
@given(url=urls)
def test_a_store_url_reads_the_same_sample(url: str) -> None:
    compare(url)


@pytest.mark.extended
@EXTENDED
@given(url=urls)
def test_a_store_url_reads_the_same(url: str) -> None:
    compare(url)
