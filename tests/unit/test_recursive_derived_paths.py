"""Recursive Nix reads a derived path by its root store path (`pathPartOfReq`, `restricted-store.cc`).

A nested path names its root derivation first; the build may know that one and nothing else. The refusal names
the path as `DerivedPath::to_string` prints it, `^` between the levels (`restricted-store.cc:242`).
"""

from __future__ import annotations

from pathlib import Path

import pytest

from nix_daemon_protocol.build_paths import BuildPathsRequest
from nix_daemon_protocol.build_result import BuildMode
from nix_daemon_protocol.derived_path import DerivedPath
from nix_daemon_protocol.query_missing import QueryMissingRequest, QueryMissingResponse
from nix_daemon_protocol.store_path import StorePath
from nix_daemon_protocol.wire_ops import WireRequest, WireResponse
from pynixd.recursive import RestrictedError, RestrictedProxy
from pynixd_store.builder.restriction import RestrictionContext
from pynixd_store.hintfmt import magenta

KNOWN = StorePath(f"/nix/store/{'0' * 32}-known.drv")
UNKNOWN = StorePath(f"/nix/store/{'1' * 32}-unknown.drv")


class _Proxy(RestrictedProxy):
    """A restricted proxy that knows KNOWN, with no session and a store that answers nothing missing."""

    def __init__(self) -> None:
        self.restriction = RestrictionContext(
            {KNOWN}, None, lambda path: Path("/nix/store") / path.name, submitting=False
        )
        self.asked: list[WireRequest] = []

    async def _next(self, request: WireRequest) -> WireResponse:
        self.asked.append(request)
        return QueryMissingResponse(download_size=0, nar_size=0)


async def test_a_nested_build_of_an_unknown_root_is_refused_in_the_caret_form() -> None:
    nested = DerivedPath(f"{UNKNOWN}!out!bin")

    with pytest.raises(RestrictedError) as refused:
        await _Proxy().execute(BuildPathsRequest(derived_paths=[nested], build_mode=BuildMode.NORMAL))

    assert str(refused.value) == (
        f"cannot build '{magenta(f'{UNKNOWN}^out^bin')}' in recursive Nix because path is unknown"
    )


async def test_query_missing_asks_for_what_the_build_knows_and_names_the_root_of_the_rest() -> None:
    known, unknown = DerivedPath(f"{KNOWN}!out!bin"), DerivedPath(f"{UNKNOWN}!out!bin")
    proxy = _Proxy()

    response = await proxy.execute(QueryMissingRequest(derived_paths={known, unknown}))

    assert isinstance(response, QueryMissingResponse)
    assert response.unknown == {UNKNOWN}
    (asked,) = proxy.asked
    assert isinstance(asked, QueryMissingRequest)
    assert asked.derived_paths == {known}
