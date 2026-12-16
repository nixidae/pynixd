"""`StoreService`: the store a front serves, and what builds for it (`docs/design/store-architecture.md`)."""

from __future__ import annotations

from types import SimpleNamespace
from typing import TYPE_CHECKING, cast

import pytest

from nix_daemon_protocol.unkeyed_realisation import UnkeyedRealisation
from pynixd import service
from pynixd.exceptions import BackendError
from pynixd.goals.engine import GoalEngine
from pynixd.serde import (
    BuildMode,
    BuildPathsRequest,
    BuildPathsWithResultsRequest,
    BuildPathsWithResultsResponse,
    BuildResult,
    BuildResultStatus,
    DerivedPath,
    KeyedBuildResult,
    QueryMissingRequest,
    QueryMissingResponse,
)
from pynixd.serde.auth import Role
from pynixd.service import Builds, Forward, Goals
from pynixd_store.store_path import StorePath

if TYPE_CHECKING:
    from collections.abc import Iterable

    from pynixd.context import PynixdContext
    from pynixd.service import BuildRequest
    from pynixd.store.abilities import BuildingStore
    from pynixd.store.base import Store

BUILT_DRV = "/nix/store/00000000000000000000000000000001-built.drv"
FAILED_DRV = "/nix/store/00000000000000000000000000000002-failed.drv"
OUT = "/nix/store/00000000000000000000000000000003-out"


def test_each_request_to_the_goals_is_its_own_engine() -> None:
    """The build queue tells apart the requests that still want a build by their engine's id (nixidae/nixidae#325)."""
    ctx = cast("PynixdContext", SimpleNamespace())
    goals = Goals(ctx)

    first, second = goals.request(Role.ADMIN), goals.request(Role.USER)

    assert isinstance(first, GoalEngine)
    assert first is not second
    assert first.request_id != second.request_id
    assert (first.role, second.role) == (Role.ADMIN, Role.USER)
    assert first.ctx is ctx


class _Missing:
    """The served store's goals: each request answers QueryMissing, and nothing else."""

    def __init__(self) -> None:
        self.asked: list[QueryMissingRequest] = []

    def request(self, role: Role) -> BuildRequest:
        del role
        return cast("BuildRequest", self)

    @property
    def request_id(self) -> None:
        return None

    async def query_missing(self, request: QueryMissingRequest, client: object = None) -> QueryMissingResponse:
        del client
        self.asked.append(request)
        return QueryMissingResponse(download_size=0, nar_size=0)


class _Central:
    """A daemon that builds one derivation and fails the other, and says which paths it held at the build."""

    def __init__(self, copies: list[tuple[object, object, frozenset[str]]]) -> None:
        self.copies = copies
        self.copies_before_build: int | None = None

    async def execute(self, request: BuildPathsWithResultsRequest) -> BuildPathsWithResultsResponse:
        del request
        self.copies_before_build = len(self.copies)
        built = BuildResult(
            status=int(BuildResultStatus.BUILT),
            built_outputs_by_name={"out": UnkeyedRealisation(out_path=StorePath(OUT), signatures=set())},
        )
        failed = BuildResult(status=int(BuildResultStatus.MISC_FAILURE))
        return BuildPathsWithResultsResponse(
            results=[
                KeyedBuildResult(path=DerivedPath(f"{BUILT_DRV}!out"), result=built),
                KeyedBuildResult(path=DerivedPath(f"{FAILED_DRV}!out"), result=failed),
            ]
        )


@pytest.mark.anyio
async def test_forward_sends_the_derivations_and_brings_back_what_was_built(monkeypatch: pytest.MonkeyPatch) -> None:
    """A build pod's nested build: central gets the derivations first, the pod gets the outputs (nixidae/nixidae#1560)."""
    copies: list[tuple[object, object, frozenset[str]]] = []

    async def stream(src: Store, dst: Store, paths: Iterable[StorePath]) -> int:
        copies.append((src, dst, frozenset(str(path) for path in paths)))
        return 0

    monkeypatch.setattr(service, "stream_paths_store_to_store", stream)
    pod, central = cast("Store", object()), _Central(copies)
    forward = Forward(pod, cast("BuildingStore", central), _Missing())
    request = BuildPathsWithResultsRequest(
        derived_paths=[DerivedPath(f"{BUILT_DRV}!out"), DerivedPath(f"{FAILED_DRV}!out")], build_mode=BuildMode.NORMAL
    )

    response = await forward.build_paths_with_results(request)

    assert len(response.results) == 2
    assert central.copies_before_build == 1
    assert copies == [
        (pod, central, frozenset({BUILT_DRV, FAILED_DRV})),
        (central, pod, frozenset({OUT})),
    ]


@pytest.mark.anyio
async def test_a_forwarded_request_builds_on_the_daemon_and_asks_the_goals_what_is_missing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A pod's service: its builds go to central, and QueryMissing stays with the goals that hold the derivations."""

    async def stream(src: Store, dst: Store, paths: Iterable[StorePath]) -> int:
        del src, dst, paths
        return 0

    monkeypatch.setattr(service, "stream_paths_store_to_store", stream)
    missing = _Missing()
    central = _Central([])
    builds: Builds = Forward(cast("Store", object()), cast("BuildingStore", central), missing)
    request = builds.request(Role.ADMIN)

    asked = QueryMissingRequest(derived_paths={DerivedPath(f"{BUILT_DRV}!out")})
    await request.query_missing(asked)
    with pytest.raises(BackendError):
        await request.build_paths(
            BuildPathsRequest(
                derived_paths=[DerivedPath(f"{BUILT_DRV}!out"), DerivedPath(f"{FAILED_DRV}!out")],
                build_mode=BuildMode.NORMAL,
            )
        )

    assert missing.asked == [asked]
    assert central.copies_before_build == 0
