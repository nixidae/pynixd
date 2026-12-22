"""URLs as Nix reads them: which it refuses, and how it decodes a query (``url.cc``)."""

from __future__ import annotations

import ipaddress
import re
import string
from urllib.parse import SplitResult, unquote, urlunsplit

import structlog

log = structlog.get_logger(__name__)

_PATH_CHARS = frozenset(string.ascii_letters + string.digits + "-._~" + "!$&'()*+,;=" + ":@/%")
"""What RFC 3986 allows in a scheme and a path: unreserved, sub-delims, the delimiters, ``%``."""

_AUTHORITY_CHARS = _PATH_CHARS | frozenset("[]")
"""The same plus the brackets of an IPv6 host."""

_STRICT_QUERY_CHARS = _AUTHORITY_CHARS | frozenset("?")
"""What boost accepts in a query. Probed on Nix 2.35: ``[`` and ``?`` pass, ``^`` and ``<`` fail."""

_QUERY_CHARS = _STRICT_QUERY_CHARS | frozenset(' "')
"""The same with the space and the quote that the lenient parse encodes (``url.cc:103``)."""

_FRAGMENT_CHARS = _PATH_CHARS | frozenset("?#")
"""What boost accepts in a fragment. Probed on Nix 2.35: ``#`` and ``?`` pass, ``[`` and ``<`` fail."""

_LENIENT_IN_QUERY = ' "'
_LENIENT_IN_FRAGMENT = ' "^'

_BAD_PERCENT = re.compile(r"%(?![0-9A-Fa-f]{2})")
_SCHEME = re.compile(r"[A-Za-z][A-Za-z0-9+.\-]*")
_REG_NAME_CHARS = frozenset(string.ascii_letters + string.digits + "-._~" + "!$&'()*+,;=" + "%")
"""RFC 3986's ``reg-name``: unreserved, sub-delims, and a percent escape (:func:`invalid_character` checks each escape)."""
_USERINFO_CHARS = _REG_NAME_CHARS | {":"}
_PORT = re.compile(r"[0-9]*")
_ZONE_ID = re.compile(r"(?:[A-Za-z0-9\-._~]|%[0-9A-Fa-f]{2})+")
# NIX-DEFECT (#23): RFC 3986's `IPvFuture` starts with a `v` of either case, and boost.url, which Nix parses a store
# URL with, takes a lower-case one alone (`delim_rule('v')`, `boost/url/rfc/detail/impl/ipvfuture_rule.hpp:45`,
# boost 1.91.0, through `parseURL` at `url.cc`). pynixd refuses `[V1.x]` as Nix does, for parity. Lillecarl/nix#445.
_IPVFUTURE = re.compile(r"v[0-9A-Fa-f]+\.[A-Za-z0-9\-._~!$&'()*+,;=:]+")


_SPLIT = re.compile(r"(?:([^:/?#]+):)?(?://([^/?#]*))?([^?#]*)(?:\?([^#]*))?(?:#(.*))?", re.DOTALL)
"""RFC 3986, appendix B: a URL in parts, checked for nothing. Every group is optional, so it matches any text."""


def split_url(url: str) -> SplitResult:
    """*url* in parts, as :func:`urlsplit` splits it, with no check of a bracketed host.

    :func:`urlsplit` hands the host to :mod:`ipaddress`, which refuses a zone id holding an escape (``[fe80::1%25%41x]``). RFC 6874
    allows one and so does Nix; :func:`url_error` checks the URL as Nix does.
    """
    match = _SPLIT.fullmatch(url)
    if match is None:
        raise RuntimeError(f"RFC 3986 appendix B matches any text, and not {url!r}")
    scheme, netloc, path, query, fragment = match.groups()
    return SplitResult(scheme or "", netloc or "", path, query or "", fragment or "")


def display_url(url: str) -> str:
    """``FileTransferRequest::displayUri`` (``filetransfer.cc``): *url* without its user and password, for a log line."""
    split = split_url(url)
    if "@" not in split.netloc:
        return url
    return urlunsplit(split._replace(netloc=split.netloc.rpartition("@")[2]))


def without_password(authority: str) -> str:
    """*authority* with the user kept and the password dropped: a name that tells two users apart and holds no secret."""
    userinfo, sep, host = authority.rpartition("@")
    return f"{userinfo.partition(':')[0]}@{host}" if sep else authority


def _lenient(url: str) -> str:
    """*url* with the back-compat fix-up of ``parseURL(url, lenient=true)`` (``url.cc:132``): a space or a quote in the
    query, and a space, a quote or a caret in the fragment, percent-encoded.

    Nix finds the query at the first ``?`` anywhere, even after a ``#``, and the fragment at the first ``#`` after the
    query. So a ``?`` after the ``#`` leaves the fragment as written, and a caret there stays a caret.
    """
    fixed, view = "", url
    before, question, after = view.partition("?")
    if question:
        query, hash_, rest = after.partition("#")
        fixed = before + "?" + "".join(f"%{ord(c):02X}" if c in _LENIENT_IN_QUERY else c for c in query)
        view = hash_ + rest
    before, hash_, fragment = view.partition("#")
    if not hash_:
        return fixed + view
    return fixed + before + "#" + "".join(f"%{ord(c):02X}" if c in _LENIENT_IN_FRAGMENT else c for c in fragment)


def invalid_character(url: str) -> str | None:
    """The first character that makes *url* no URL, as ``parseURL(url, lenient=true)`` (``url.cc:119``) refuses it, or
    ``None``. A ``%`` that two hex digits do not follow is one: boost refuses it in every part of a URL."""
    fixed = _lenient(url)
    rest, _, fragment = fixed.partition("#")
    head, _, query = rest.partition("?")
    # The scheme ends at the first `:`, and an authority follows only a `//` right after it: in `s:h://[x]` the `[`
    # is in the path.
    scheme, colon, after = head.partition(":")
    if colon and after.startswith("//"):
        authority, slash, path = after[2:].partition("/")
        start = scheme + "://"
    else:
        authority, slash, path, start = "", "", head, ""
    parts = (
        (start, _PATH_CHARS),
        (authority, _AUTHORITY_CHARS),
        (slash + path, _PATH_CHARS),
        (query, _STRICT_QUERY_CHARS),
        (fragment, _FRAGMENT_CHARS),
    )
    char = next((char for part, chars in parts for char in part if char not in chars), None)
    if char is None and _BAD_PERCENT.search(fixed):
        return "%"
    return char


def url_error(url: str) -> str | None:
    """Why ``parseURL(url, lenient=true)`` (``url.cc:119``) refuses *url*, or ``None`` when it reads it.

    Beyond :func:`invalid_character`: the scheme, and the authority as ``ParsedURL::Authority::parse`` (``url.cc:20``) reads it.
    """
    if (char := invalid_character(url)) is not None:
        return f"invalid character '{char}'"
    head = url.partition("#")[0].partition("?")[0]
    scheme, colon, after = head.partition(":")
    if not colon or not _SCHEME.fullmatch(scheme):
        return "doesn't have a scheme"
    if not after.startswith("//"):
        return None
    return _authority_error(after[2:].partition("/")[0], is_file=is_file_transport(scheme))


def is_file_transport(scheme: str) -> bool:
    """Whether *scheme* reads files, as ``parseUrlScheme(scheme).transport == "file"`` (``url.cc:398``): ``file``, and
    ``tarball+file`` and its kind, where the transport follows the first ``+``."""
    application, plus, transport = scheme.partition("+")
    return (transport if plus else application) == "file"


def _ip_literal_error(inner: str) -> str | None:
    if _IPVFUTURE.fullmatch(inner):
        return None
    # RFC 6874: a zone id follows an escaped `%`. `ipaddress` reads a bare `%` as one, so it never sees the zone.
    address, escape, zone = inner.partition("%25")
    if escape and not _ZONE_ID.fullmatch(zone):
        return "invalid IP literal"
    try:
        if "%" not in address:
            ipaddress.IPv6Address(address)
            return None
    except ValueError:
        pass
    return "invalid IP literal"


def _authority_error(authority: str, *, is_file: bool) -> str | None:
    userinfo, at, hostport = authority.partition("@")
    if not at:
        userinfo, hostport = "", authority
    if not set(userinfo) <= _USERINFO_CHARS:
        return "invalid userinfo"
    if hostport.startswith("["):
        close = hostport.find("]")
        if close < 0:
            return "unclosed IP literal"
        host, rest = hostport[: close + 1], hostport[close + 1 :]
        if (error := _ip_literal_error(host[1:-1])) is not None:
            return error
        if rest and not rest.startswith(":"):
            return "invalid authority"
        port = rest[1:]
    else:
        host, _, port = hostport.partition(":")
        if not set(host) <= _REG_NAME_CHARS:
            return "invalid host"
    if not _PORT.fullmatch(port):
        return "invalid port"
    # `port_number()` is 0 for port 0 and for a port past 65535, and Nix refuses both (`url.cc:42`).
    if port and not 0 < int(port) < 1 << 16:
        return f"port '{port}' is invalid"
    if host and is_file:
        return "file:// URL has unexpected authority"
    return None


def query_error(query: str) -> str | None:
    """Why ``decodeQuery(query, lenient=true)`` (``url.cc:277``) refuses *query*, or ``None``."""
    if (char := next((char for char in query if char not in _QUERY_CHARS), None)) is not None:
        return f"invalid character '{char}'"
    return "invalid percent escape" if _BAD_PERCENT.search(query) else None


def decode_query(query: str) -> dict[str, str]:
    """``decodeQuery`` (``url.cc:277``): the first value of each parameter, percent-decoded.

    Not :func:`urllib.parse.parse_qs`: that reads ``+`` as a space, and Nix keeps it, so a base64 parameter such as
    ``base64-ssh-public-host-key`` survives. A parameter with no ``=`` is dropped, with Nix's warning. An escape of a
    byte that is no UTF-8 (``%ba``) keeps the byte, as a lone surrogate: Nix holds the byte.
    """
    result: dict[str, str] = {}
    for param in query.split("&") if query else ():
        key, sep, value = param.partition("=")
        if not sep:
            log.warning("uri_query_param_without_equal_sign", query=query, param=key)
            continue
        result.setdefault(unquote(key, errors="surrogateescape"), unquote(value, errors="surrogateescape"))
    return result
