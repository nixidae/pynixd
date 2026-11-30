"""The query of a URL, as Nix decodes it (`url.cc`)."""

from __future__ import annotations

from urllib.parse import unquote

import structlog

log = structlog.get_logger(__name__)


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
