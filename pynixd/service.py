"""What a front serves: the store, and what builds for it (`docs/design/store-architecture.md`, "StoreService")."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Protocol

from .goals.engine import GoalEngine

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Collection

    from nix_daemon_protocol.ids import RequestId
    from pynixd_store.store_path import StorePath

    from .connection import ClientConn
    from .context import PynixdContext
    from .serde import (
        BuildPathsRequest,
        BuildPathsResponse,
        BuildPathsWithResultsRequest,
        BuildPathsWithResultsResponse,
        QueryMissingRequest,
        QueryMissingResponse,
    )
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


@dataclass(frozen=True, slots=True)
class StoreService:
    """The store a front serves, and what builds for it."""

    store: Store
    builds: Builds
