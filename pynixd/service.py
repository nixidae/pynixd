"""What a front serves: the store, and what builds for it (`docs/design/store-architecture.md`, "StoreService")."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Protocol

from nix_daemon_protocol.build_paths_with_results import BuildPathsWithResultsResponse
from pynixd_store.store_path import StorePath

from .build_result import result_succeeded
from .goals.engine import GoalEngine
from .store.transfer import stream_paths_store_to_store

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Collection

    from nix_daemon_protocol.ids import RequestId

    from .connection import ClientConn
    from .context import PynixdContext
    from .serde import (
        BuildPathsRequest,
        BuildPathsResponse,
        BuildPathsWithResultsRequest,
        QueryMissingRequest,
        QueryMissingResponse,
    )
    from .store.abilities import BuildingStore
    from .store.base import Store

    type Hold = Callable[[Collection[StorePath]], Awaitable[None]]


class BuildRequest(Protocol):
    """One client request to build: BuildPaths (op 9), BuildPathsWithResults (op 46) or QueryMissing (op 40)."""

    @property
    def request_id(self) -> RequestId | None:
        """What the build queue calls this request, or `None` when the queue never sees it."""
        ...

    async def build_paths_with_results(
        self, request: BuildPathsWithResultsRequest, client: ClientConn | None = None, hold: Hold | None = None
    ) -> BuildPathsWithResultsResponse: ...

    async def build_paths(
        self, request: BuildPathsRequest, client: ClientConn | None = None, hold: Hold | None = None
    ) -> BuildPathsResponse: ...

    async def query_missing(
        self, request: QueryMissingRequest, client: ClientConn | None = None
    ) -> QueryMissingResponse: ...


class Builds(Protocol):
    """What builds for a served store: configuration, not an ability of the store."""

    def request(self) -> BuildRequest:
        """A new request. Each op is one: the build queue tells the requests that still want a build apart."""
        ...


class Goals:
    """Nix's `Worker`: pynixd's goals, with the substituters, the scheduler and the instance's records."""

    def __init__(self, ctx: PynixdContext) -> None:
        self.ctx = ctx

    def request(self) -> GoalEngine:
        """A `GoalEngine` of its own: the engine is the request."""
        return GoalEngine(self.ctx)


class Forward:
    """Send the builds to a daemon that builds into another store: a build pod's nested builds go to central.

    The daemon gets the derivations first, and the served store gets the outputs back, so the client sees them
    there. A build pod's key may add only its own outputs and content-addressed paths, so whatever the pod built
    for another derivation never reaches central: central builds it, as for any untrusted client.
    nixidae/nixidae#1560.
    """

    def __init__(self, served: Store, daemon: BuildingStore) -> None:
        self.served = served
        self.daemon = daemon

    async def build_paths_with_results(self, request: BuildPathsWithResultsRequest) -> BuildPathsWithResultsResponse:
        """BuildPathsWithResults (op 46) on the daemon, between the two copies."""
        drvs = {derived.base_store_path() for derived in request.derived_paths}
        await stream_paths_store_to_store(self.served, self.daemon, drvs)
        results = await self.daemon.execute(request)
        if not isinstance(results, BuildPathsWithResultsResponse):
            raise TypeError(f"BuildPathsWithResults answered {type(results).__name__}")
        built = {
            StorePath(str(realised.out_path)).with_store_prefix()
            for keyed in results.results
            if result_succeeded(keyed.result)
            for realised in keyed.result.realised_outputs().values()
            if realised.out_path is not None
        }
        await stream_paths_store_to_store(self.daemon, self.served, built)
        return results


@dataclass(frozen=True, slots=True)
class StoreService:
    """The store a front serves, and what builds for it."""

    store: Store
    builds: Builds
