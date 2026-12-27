"""Recursive Nix reads a derived path by its root store path (`pathPartOfReq`, `restricted-store.cc`).

A nested path names its root derivation first; the build may know that one and nothing else. The refusal names
the path as `DerivedPath::to_string` prints it, `^` between the levels (`restricted-store.cc:242`).
"""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING, cast

import pytest

from nix_daemon_protocol.build_paths import BuildPathsRequest
from nix_daemon_protocol.build_paths_with_results import BuildPathsWithResultsRequest, BuildPathsWithResultsResponse
from nix_daemon_protocol.build_result import BuildMode
from nix_daemon_protocol.derived_path import DerivedPath
from nix_daemon_protocol.query_missing import QueryMissingRequest, QueryMissingResponse
from nix_daemon_protocol.store_path import StorePath
from nix_daemon_protocol.wire_ops import WireRequest, WireResponse
from pynixd.recursive import RestrictedError, RestrictedProxy
from pynixd.serde.auth import Role
from pynixd.service import StoreService
from pynixd_store.builder.restriction import RestrictionContext
from pynixd_store.hintfmt import magenta

if TYPE_CHECKING:
    from collections.abc import Collection

    from pynixd.connection import ClientConn
    from pynixd.service import BuildRequest
    from pynixd.store.base import Store
    from pynixd_store.engine import StoreEngine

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


class _Builds:
    """The service's builds: each request answers BuildPathsWithResults with no results, and records it."""

    def __init__(self) -> None:
        self.asked: list[WireRequest] = []

    def request(self, role: Role) -> BuildRequest:
        del role
        return cast("BuildRequest", self)

    @property
    def request_id(self) -> None:
        return None

    async def build_paths_with_results(
        self, request: BuildPathsWithResultsRequest, client: object = None, hold: object = None
    ) -> BuildPathsWithResultsResponse:
        del client, hold
        self.asked.append(request)
        return BuildPathsWithResultsResponse(results=[])


class _NoClosure:
    async def query_closure(self, paths: list[str]) -> list[StorePath]:
        del paths
        return []


class _Serving(RestrictedProxy):
    """A restricted proxy over *service*, with no session: the base's dispatch runs, the store behind it does not."""

    def __init__(self, service: StoreService) -> None:
        self._service = service
        self.restriction = RestrictionContext(
            {KNOWN}, None, lambda path: Path("/nix/store") / path.name, submitting=False
        )
        self.role = Role.USER
        self.client = cast("ClientConn", None)
        self.request_id = None
        self._adding = None
        self.named: set[str] = set()

    async def hold(self, paths: Collection[str]) -> None:
        self.named |= set(paths)

    @property
    def _engine(self) -> StoreEngine:
        return cast("StoreEngine", _NoClosure())


async def test_a_nested_build_goes_through_the_service_of_the_build_s_job() -> None:
    """A build pod's nested build reaches central through the pod's `Forward`; a central build's, the goals."""
    builds = _Builds()
    nested = DerivedPath(f"{KNOWN}!out")

    proxy = _Serving(StoreService(cast("Store", object()), builds))

    await proxy.execute(BuildPathsRequest(derived_paths=[nested], build_mode=BuildMode.NORMAL))

    (asked,) = builds.asked
    assert isinstance(asked, BuildPathsWithResultsRequest)
    assert asked.derived_paths == [nested]
    assert proxy.named == {str(KNOWN)}, "a collection could delete the derivation under the build"
