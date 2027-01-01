"""A dry-run answers the plan, not the pressure. Issue #73.

On a disk under `gc_target_usage` the pressure bound empties every
execute batch by construction -- and the dry-run rode the same bound,
so it reported "no paths eligible" with tens of thousands droppable.
The bound now narrows execute passes only; the dry-run answers the
whole plan, and the execute test below locks the bound in place.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, ClassVar

import pytest

from nix_daemon_protocol import (
    GCAction,
    QueryAllValidPathsRequest,
    QueryAllValidPathsResponse,
    QueryValidPathsRequest,
    QueryValidPathsResponse,
)
from nix_daemon_protocol.query_path_infos import QueryPathInfosRequest, QueryPathInfosResponse
from nix_daemon_protocol.store_path import StorePath
from pynixd.daemon_extensions import (
    PynixdGCAction,
    QueryClosureRequest,
    QueryClosureResponse,
)
from pynixd.gc import Collector
from pynixd.gc_activity import GCActivity
from pynixd.store.abilities import IndexedStore, PolicyGcStore
from pynixd_store.gc import GarbagePlanner
from tests._conftest.not_a_store import NotAStore
from tests._conftest.policy_gc import planner_over_layout
from tests._conftest.wire_answers import all_valid_over_execute, closure_over_execute, valid_over_execute
from tests.unit.test_gc_execute_permit import _weighed

A = "/nix/store/00000000000000000000000000000000-a"
B = "/nix/store/11111111111111111111111111111111-b"


@dataclass
@IndexedStore.register
@PolicyGcStore.register
class FakeLocal(NotAStore):
    """A local store with one droppable path and a target above usage."""

    query_closure = closure_over_execute
    query_all_valid_paths = all_valid_over_execute
    garbage_planner = planner_over_layout

    layout: Any = None
    gc_max_age: int | None = None
    gc_allow_execute: bool = False
    gc_defer: bool = False
    gc_target_usage: float | None = 0.7
    live: set[str] = field(default_factory=set)
    deleted: list[str] = field(default_factory=list)

    async def execute(self, request: Any, **_kwargs: Any) -> Any:
        if isinstance(request, QueryAllValidPathsRequest):
            return QueryAllValidPathsResponse(paths={StorePath(A), StorePath(B)})
        if isinstance(request, QueryClosureRequest):
            return QueryClosureResponse(paths={StorePath(str(path)) for path in request.paths})
        if isinstance(request, QueryPathInfosRequest):
            return QueryPathInfosResponse(infos=[_weighed(A, 100)])
        raise AssertionError(f"unexpected request {type(request).__name__}")

    @property
    def db(self) -> Any:
        return self

    async def query_weights(self, paths: set[str]) -> dict[str, tuple[int, int | None]]:
        return {A: (100, 0)} if A in paths else {}

    async def retire_idle_connections(self) -> int:
        return 0

    async def call(self, request: Any, **_kwargs: Any) -> Any:
        if request.action == GCAction.RETURN_LIVE:
            return _Deleted({StorePath(path) for path in self.live})
        self.deleted.extend(str(path) for path in request.paths_to_delete)
        return _Deleted(set(request.paths_to_delete))


@dataclass
class _Deleted:
    paths_deleted: set[Any]
    bytes_freed: int = 1


@dataclass
class FakeCache:
    """A substituter holding `A`, so the plan drops exactly it."""

    gc_defer: bool = True
    store_id: str = "upstream"
    want_mass_query: bool = False

    query_valid_paths = valid_over_execute

    async def execute(self, request: Any, **_kwargs: Any) -> Any:
        if not isinstance(request, QueryValidPathsRequest):
            raise AssertionError(f"unexpected request {type(request).__name__}")
        return QueryValidPathsResponse(paths={path for path in request.paths if str(path) == A})


@dataclass
class FakeContext:
    local: FakeLocal
    gc_activity: GCActivity = field(default_factory=GCActivity)

    @property
    def local_store(self) -> Any:
        return self.local

    @property
    def stores(self) -> dict[str, Any]:
        return {"local": self.local, "upstream": FakeCache()}

    cold_store: ClassVar[None] = None


def _collector(**kwargs: Any) -> tuple[Collector, FakeLocal]:
    local = FakeLocal(**kwargs)
    return Collector(FakeContext(local=local)), local  # type: ignore[arg-type]  # a fake context


@pytest.mark.anyio
async def test_dry_run_reports_droppable_under_target(monkeypatch: pytest.MonkeyPatch) -> None:
    """Usage 0.61 under a 0.7 target: the dry-run still names the plan."""
    monkeypatch.setattr(GarbagePlanner, "disk_usage", lambda _self: (61, 100))
    collector, local = _collector()

    resp = await collector.run(PynixdGCAction.DRY_RUN)

    assert {str(path) for path in resp.store_paths} == {A}
    assert local.deleted == []
    # And says that an execute takes none of it: nixidae/nixidae#2017.
    assert (resp.would_take, resp.would_free) == (0, 0)
    assert (resp.used, resp.capacity, resp.has_target, resp.target_used) == (61, 100, True, 70)
    assert not resp.may_execute


@pytest.mark.anyio
async def test_execute_still_bounds_under_target(monkeypatch: pytest.MonkeyPatch) -> None:
    """The same pressure on an execute pass deletes nothing: the bound stays."""
    monkeypatch.setattr(GarbagePlanner, "disk_usage", lambda _self: (61, 100))
    collector, local = _collector(gc_allow_execute=True)

    resp = await collector.run(PynixdGCAction.EXECUTE)

    assert resp.store_paths == set()
    assert local.deleted == []
