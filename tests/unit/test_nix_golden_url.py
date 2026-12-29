"""URLs against `src/libutil-tests/url.cc` (nixidae/nixidae#1693).

pynixd builds no `ParsedURL`. `urlsplit` takes a store URL apart, `pynixd_store.url` checks and decodes it as
`parseURL(url, lenient=true)` does, and `urllib.parse.quote` and `unquote` are `percentEncode` and `percentDecode`.
"""

from __future__ import annotations

from urllib.parse import quote, unquote

import pytest

from pynixd.store_url import StoreReference, spec_for
from pynixd_store.url import decode_query, invalid_character
from tests._conftest.nix_golden import unaccounted

SOURCE = "libutil-tests/url.cc"

PORTED = {
    "decodeQuery.emptyStringYieldsEmptyMap",
    "decodeQuery.simpleDecode",
    "decodeQuery.decodeUrlEncodedArgs",
    "decodeQuery.decodeArgWithEmptyValue",
    "percentDecode.decodesUrlEncodedString",
    "percentDecode.multipleDecodesAreIdempotent",
    "percentDecode.trailingPercent",
    "percentDecode.incompleteEncoding",
    "percentEncode.encodesUrlEncodedString",
    "percentEncode.keepArgument",
    "percentEncode.inverseOfDecode",
    "percentEncode.trailingPercent",
    "percentEncode.yen",
    "parseURL.parsesSimpleHttpUrlWithComplexFragment",
    "parseURL.rejectsAuthorityInUrlsWithFileTransportation",
    "parseURL.parseEmptyQueryParams",
    "parseURL.parsedUrlsWithUnescapedChars",
}

GIT_URL = "`fixGitURL` reads a flake input's Git URL; pynixd fetches no flake input"
PARSED_URL = (
    "a `ParsedURL` round trip: pynixd keeps the URL string it read and renders no URL from parts. Its checks are the "
    "`parseURL` cases ported here"
)
RELATIVE = "`parseURLRelative` resolves a flake input's relative URL; pynixd fetches no flake input"
URL_PATH = "pynixd builds no `file://` URL from a path; it reads a `file://` store URL's path with `unquote`"

NOT_PORTED: dict[str, str] = {
    "FixGitURLTestSuite.parsesVariedGitUrls": GIT_URL,
    "FixGitURLTestSuite.parsedNormalized": GIT_URL,
    "FixGitURLTestSuite.rejectFileURLWithAuthority": GIT_URL,
    "FixGitURLTestSuite.rejectRelativePath": GIT_URL,
    "FixGitURLTestSuite.rejectEmptyPathGitScp": GIT_URL,
    "FixGitURLTestSuite.rejectMalformedBracketedURLs": GIT_URL,
    "FixGitURLTestSuite.mismatchedBrackets": GIT_URL,
    "FixGitURLTestSuite.slashBeforeColonIsNotScp": GIT_URL,
    "FixGitURLTestSuite.noColonIsNotScp": GIT_URL,
    "FixGitURLTestSuite.gitBugDiscardedCharsBetweenBracketAndColon": GIT_URL,
    "ParseURLSuccess.parsesAsExpected": PARSED_URL,
    "ParseURLSuccess.toStringRoundTrips": PARSED_URL,
    "ParseURLSuccess.makeSureFixGitURLDoesNotModify": GIT_URL,
    "parseURL.parseUserPassword": PARSED_URL,
    "parseURL.parseFileURLWithQueryAndFragment": PARSED_URL,
    "parseURL.parseFileURL": PARSED_URL,
    "parseURL.parseFileURLWithAuthority": PARSED_URL,
    "parseURL.parseFileURLNoLeadingSlash": PARSED_URL,
    "parseURL.parseHttpTrailingSlash": PARSED_URL,
    "parseURL.parsedUrlsIsEqualToItself": PARSED_URL,
    "parseURL.parseFTPUrl": PARSED_URL,
    "parseURL.parsesAnythingInUriFormat": PARSED_URL,
    "parseURL.parsesAnythingInUriFormatWithoutDoubleSlash": PARSED_URL,
    "parseURL.emptyStringIsInvalidURL": (
        "an empty store URL is no URL to pynixd: it names the machine's own store, and the daemon answers for it"
    ),
    "parseURL.parsesHttpUrlWithEmptyPort": PARSED_URL,
    "parseURL.gitlabNamespacedProjectUrls": PARSED_URL,
    "ParseURLRelativeTestSuite.resolve": RELATIVE,
    "ParsedURLPathSegmentsTest.segmentsAreCorrect": PARSED_URL,
    "ParsedURLPathSegmentsTest.to_string": PARSED_URL,
    "VerbatimURL.lastPathSegment": "names what the fetchers and `nix store prefetch-file` download; pynixd names no download",
    "nix.isValidSchemeName": "pynixd opens a store only for a scheme it names; any other scheme stays with the daemon",
    "UrlPathTest.pathToUrlPath": URL_PATH,
    "UrlPathTest.urlPathToPath": URL_PATH,
    "UrlPathTest.urlToString": URL_PATH,
    "UrlPathTest.stringToUrl": URL_PATH,
}

DATA: dict[str, str | None] = {}


def test_every_case_is_ported_or_has_a_reason() -> None:
    missing, stale = unaccounted(SOURCE, PORTED, NOT_PORTED)
    assert missing == []
    assert stale == [], "an entry names no case of the pinned Nix"


@pytest.mark.parametrize(
    ("query", "expected"),
    [
        ("", {}),
        ("yi=one&er=two", {"yi": "one", "er": "two"}),
        ("arg=%3D%3D%40%3D%3D", {"arg": "==@=="}),
        ("arg=", {"arg": ""}),
        ("&&&&&", {}),
        ("field=value", {"field": "value"}),
        ('query "= 123"', {'query "': ' 123"'}),
    ],
    ids=["empty", "simple", "encoded", "empty-value", "empty-params", "fragment", "unescaped"],
)
def test_a_query_decodes(query: str, expected: dict[str, str]) -> None:
    assert decode_query(query) == expected


def test_a_store_url_keeps_its_query_apart_from_its_fragment() -> None:
    ref = StoreReference.parse("http://www.example.org/file.tar.gz?field=value#?foo=bar%23")
    assert dict(ref.params) == {"field": "value"}


def test_percent_decoding() -> None:
    once = unquote("%3D%3D%40%3D%3D")
    assert once == "==@=="
    assert unquote(once) == once
    assert unquote("%3D%3D%40%3D%3D%25") == "==@==%"


@pytest.mark.parametrize("url", ["https://cache?a=%1", "https://cache/%1", "https://cache?a=b#%1"])
def test_an_incomplete_percent_encoding_is_no_url(url: str) -> None:
    assert invalid_character(url) == "%"
    assert spec_for(url) is None


def test_percent_encoding() -> None:
    assert quote("==@==", safe="") == "%3D%3D%40%3D%3D"
    assert quote("abd / def", safe="") == "abd%20%2F%20def"
    assert quote("abd / def", safe="/") == "abd%20/%20def"
    assert unquote(quote("%3D%3D%40%3D%3D", safe="")) == "%3D%3D%40%3D%3D"
    assert quote("==@==%", safe="") == "%3D%3D%40%3D%3D%25"
    assert quote("円", safe="") == "%E5%86%86"
    assert unquote("%E5%86%86") == "円"


def test_a_file_url_with_a_host_opens_no_store() -> None:
    assert spec_for("file://www.example.org/video.mp4") is None


@pytest.mark.parametrize(
    "url",
    [
        'http://www.example.org/file.tar.gz?query "= 123"#shevron^quote"space ',
        "http://[::1]:8080/cache",
        "file:///cache?a=[x]",
        "file:///cache?a=b?c",
        "file:///cache#a#b",
        "file:///cache#a?b",
    ],
    ids=["unescaped", "ipv6", "bracket-in-query", "question-in-query", "second-hash", "question-in-fragment"],
)
def test_the_lenient_parse_accepts(url: str) -> None:
    """Nix 2.35's `nix store info --store URL` accepts each of these."""
    assert invalid_character(url) is None


@pytest.mark.parametrize(
    ("url", "char"),
    [
        ("http://www.example.org/a b", " "),
        ("file:///cache/a[b", "["),
        ("file:///cache?a=x^y", "^"),
        ("file:///cache?a=<x", "<"),
        ("file:///cache#a<b", "<"),
        ("file:///cache#a[b", "["),
    ],
    ids=[
        "space-in-path",
        "bracket-in-path",
        "caret-in-query",
        "angle-in-query",
        "angle-in-fragment",
        "bracket-in-frag",
    ],
)
def test_the_lenient_parse_refuses_the_rest(url: str, char: str) -> None:
    """Nix 2.35's `nix store info --store URL` refuses each of these."""
    assert invalid_character(url) == char
