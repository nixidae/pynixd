"""The query of a URL, as Nix decodes it (`url.cc`)."""

from __future__ import annotations

import string
from urllib.parse import unquote

import structlog

log = structlog.get_logger(__name__)

_URL_CHARS = frozenset(string.ascii_letters + string.digits + "-._~" + "!$&'()*+,;=" + ":@/%[]")
"""What RFC 3986 allows outside a query and a fragment: unreserved, sub-delims, the delimiters, `%`."""


def invalid_character(url: str) -> str | None:
    """The first character before the query that makes *url* no URL, as `parseURL(url, lenient=true)` (`url.cc:119`)
    refuses it, or `None`. The lenient parse relaxes only the query and the fragment."""
    head = url.partition("?")[0].partition("#")[0]
    return next((char for char in head if char not in _URL_CHARS), None)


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
