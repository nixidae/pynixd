"""The query of a URL, as Nix decodes it (`url.cc`)."""

from __future__ import annotations

import re
import string
from urllib.parse import unquote, urlsplit, urlunsplit

import structlog

log = structlog.get_logger(__name__)

_PATH_CHARS = frozenset(string.ascii_letters + string.digits + "-._~" + "!$&'()*+,;=" + ":@/%")
"""What RFC 3986 allows in a scheme and a path: unreserved, sub-delims, the delimiters, `%`."""

_AUTHORITY_CHARS = _PATH_CHARS | frozenset("[]")
"""The same plus the brackets of an IPv6 host."""

_QUERY_CHARS = _AUTHORITY_CHARS | frozenset('? "')
"""What Nix 2.35 accepts in a store URL's query: boost's query, with the space and the quote that the lenient
parse encodes (`url.cc:103`). Probed: `[` and `?` pass, `^` and `<` fail."""

_FRAGMENT_CHARS = _PATH_CHARS | frozenset('?#^ "')
"""What Nix 2.35 accepts in a fragment, with the lenient parse's `^`, space and quote (`url.cc:98`). Probed: `#`
and `?` pass, `[` and `<` fail."""

_BAD_PERCENT = re.compile(r"%(?![0-9A-Fa-f]{2})")


def display_url(url: str) -> str:
    """`FileTransferRequest::displayUri` (`filetransfer.cc`): *url* without its user and password, for a log line."""
    split = urlsplit(url)
    if "@" not in split.netloc:
        return url
    return urlunsplit(split._replace(netloc=split.netloc.rpartition("@")[2]))


def without_password(authority: str) -> str:
    """*authority* with the user kept and the password dropped: a name that tells two users apart and holds no secret."""
    userinfo, sep, host = authority.rpartition("@")
    return f"{userinfo.partition(':')[0]}@{host}" if sep else authority


def invalid_character(url: str) -> str | None:
    """The first character that makes *url* no URL, as `parseURL(url, lenient=true)` (`url.cc:119`) refuses it, or
    `None`. A `%` that two hex digits do not follow is one: boost refuses it in every part of a URL."""
    rest, _, fragment = url.partition("#")
    head, _, query = rest.partition("?")
    scheme, sep, after = head.partition("://")
    authority, slash, path = after.partition("/") if sep else ("", "", head)
    parts = (
        (scheme + sep, _PATH_CHARS),
        (authority, _AUTHORITY_CHARS),
        (slash + path, _PATH_CHARS),
        (query, _QUERY_CHARS),
        (fragment, _FRAGMENT_CHARS),
    )
    char = next((char for part, chars in parts for char in part if char not in chars), None)
    if char is None and _BAD_PERCENT.search(url):
        return "%"
    return char


def decode_query(query: str) -> dict[str, str]:
    """`decodeQuery` (`url.cc:277`): the first value of each parameter, percent-decoded.

    Not `urllib.parse.parse_qs`: that reads `+` as a space, and Nix keeps it, so a base64 parameter such as
    `base64-ssh-public-host-key` survives. A parameter with no `=` is dropped, with Nix's warning.
    """
    result: dict[str, str] = {}
    for param in query.split("&") if query else ():
        key, sep, value = param.partition("=")
        if not sep:
            log.warning("uri_query_param_without_equal_sign", query=query, param=key)
            continue
        result.setdefault(unquote(key), unquote(value))
    return result
