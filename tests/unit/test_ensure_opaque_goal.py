"""An opaque path a backend holds is a path pynixd can produce.

A fleet build leaves its outputs on the backend that ran it.
`Executor.collect_outputs` records where each one went in `ctx.output_locations`, and
`DaemonProxy` and `NarFromPathHandler` both read a path from the backend that
holds it. `EnsureDerivedPathGoal` asked the local store alone, so the build
succeeded and the very next request for its outputs failed with `opaque path
is not valid locally` -- issue nixidae/nixidae#199.

`nix copy` asks this way. It realises its installables against the source
store before it copies anything, and a store path installable is an opaque
derived path.
"""

from __future__ import annotations

from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, cast

import pytest

from nix_daemon_protocol.derived_path import DerivedPath
from nix_daemon_protocol.ids import StoreId
from pynixd.build_result import result_succeeded
from pynixd.config import StoreSpecBase
from pynixd.context import PynixdContext
from pynixd.goals.ensure import EnsureDerivedPathGoal
from pynixd.serde import BuildMode, IsValidPathResponse, QueryValidPathsRequest, QueryValidPathsResponse
from pynixd.store.daemon import DaemonStore
from pynixd_store.store_path import StorePath
from tests._conftest.wire_answers import valid_path_over_execute
from tests.goal_group import result_of

if TYPE_CHECKING:
    from nix_daemon_protocol.wire_ops import WireRequest
    from pynixd.connection import ClientConn
    from pynixd.goals.engine import GoalEngine
    from pynixd.store.base import Store

_OUTPUT = "/nix/store/00000000000000000000000000000000-diff-single"


class FakeLocalStore:
    """A local store that holds nothing, which is the state under test."""

    is_valid_path = valid_path_over_execute

    def __init__(self) -> None:
        self.store_id = StoreId("local")
        self.queried: list[str] = []

    async def execute(self, request: Any, **kwargs: Any) -> Any:
        del kwargs
        self.queried.append(str(request.path))
        return IsValidPathResponse(valid=False)


class FakeEngine:
    """Enough of `GoalEngine` for the opaque branch.

    `get_substitute_path_goal` raises. A backend-resident path must be
    answered from the map, and a substitution attempt for a path pynixd
    already has would be wasted work as well as a wrong answer.
    """

    def __init__(self, ctx: PynixdContext) -> None:
        self.ctx = ctx
        self.substitutions_attempted = 0

    async def hold_what_it_made(self, result: Any) -> None:
        del result

    async def get_substitute_path_goal(
        self,
        path: StorePath,
        substituter_ids: tuple[str, ...],
        *,
        ca: object = None,
        keys: object = (),
    ) -> Any:
        del path, substituter_ids, ca
        self.substitutions_attempted += 1
        raise AssertionError("the goal must answer from `output_locations` before it asks a substituter")


class OfflineBackend(DaemonStore):
    """A real `DaemonStore` that never connects, and answers `QueryValidPaths` from *holds*.

    A real one and not a fake, because `store_for_output_path` type-checks
    what it returns: only a store that speaks the wire can serve a mapped
    read. `create_conn` is the one abstract method, and nothing here calls it.
    """

    def __init__(self, spec: StoreSpecBase, holds: set[str]) -> None:
        super().__init__(spec)
        self.holds = holds

    async def create_conn(self, *args: Any, **kwargs: Any) -> Any:
        del args, kwargs
        raise AssertionError("this test opens no connection")

    async def execute(
        self,
        request: WireRequest,
        client: ClientConn | None = None,
        suppress_last: bool = False,
        skip_probe: bool = False,
        mark: bool = True,
    ) -> Any:
        del client, suppress_last, skip_probe, mark
        assert isinstance(request, QueryValidPathsRequest)
        return QueryValidPathsResponse(paths={p for p in request.paths if str(p) in self.holds})


def _backend(store_id: str, holds: set[str] | None = None) -> DaemonStore:
    return OfflineBackend(StoreSpecBase(store_id=StoreId(store_id)), {_OUTPUT} if holds is None else holds)


def _context(stores: dict[StoreId, Store], locations: dict[str, StoreId]) -> PynixdContext:
    return PynixdContext(
        settings=cast("Any", None),
        _stores=stores,
        output_locations=locations,
    )


def _goal(engine: FakeEngine) -> EnsureDerivedPathGoal:
    return EnsureDerivedPathGoal(
        engine=cast("GoalEngine", engine),
        derived_path=DerivedPath(_OUTPUT),
        build_mode=BuildMode.NORMAL,
        substituter_ids=(),
    )


@pytest.mark.anyio
async def test_an_opaque_path_a_backend_holds_is_ensured() -> None:
    """The defect of issue nixidae/nixidae#199, stated at the goal that reported it."""
    local = FakeLocalStore()
    builder = _backend("builder")
    ctx = _context(
        {StoreId("local"): cast("Store", local), StoreId("builder"): builder},
        {_OUTPUT: StoreId("builder")},
    )
    engine = FakeEngine(ctx)

    result = await result_of(_goal(engine))

    assert result_succeeded(result.result), result.result.error_msg
    assert result.resolved_outputs == {"out": StorePath(_OUTPUT)}
    assert result.produced_paths == {StorePath(_OUTPUT)}
    assert engine.substitutions_attempted == 0
    assert local.queried == [_OUTPUT], "the local store is still asked first"


@pytest.mark.anyio
async def test_a_path_its_backend_lost_is_substituted_and_unmapped() -> None:
    """The map alone made this succeed, and the first read of the path failed: nixidae/nixidae#1382."""
    local = FakeLocalStore()
    ctx = _context(
        {StoreId("local"): cast("Store", local), StoreId("builder"): _backend("builder", holds=set())},
        {_OUTPUT: StoreId("builder")},
    )
    engine = FakeEngine(ctx)

    with pytest.raises(AssertionError, match="before it asks a substituter"):
        await result_of(_goal(engine))
    assert engine.substitutions_attempted == 1
    assert _OUTPUT not in ctx.output_locations


@pytest.mark.anyio
async def test_an_opaque_path_no_store_holds_is_still_a_failure() -> None:
    """The guard answers for a recorded path, and for no other one.

    Without this, the correction above reads as "opaque paths now always
    succeed", which would hide every real missing path.
    """
    local = FakeLocalStore()
    ctx = _context({StoreId("local"): cast("Store", local)}, {})
    engine = FakeEngine(ctx)
    engine.substitutions_attempted = 0

    # No backend holds it, so the goal reaches the substituter it would have
    # reached before. `FakeEngine` raises there, which is the proof it got
    # that far.
    with pytest.raises(AssertionError, match="before it asks a substituter"):
        await result_of(_goal(engine))


@pytest.mark.anyio
async def test_a_backend_that_left_the_fleet_is_not_a_location() -> None:
    """`output_locations` outlives a store, so the lookup checks the store is there."""
    ctx = _context({}, {_OUTPUT: StoreId("builder")})
    assert ctx.store_for_output_path(_OUTPUT) is None


def test_the_lookup_ignores_a_store_that_does_not_speak_the_wire() -> None:
    """Only a store that serves what it built (`Store.output_source`) can serve a mapped read, so only one
    counts: an HTTP binary cache builds nothing."""
    ctx = _context(
        {StoreId("cache"): cast("Store", SimpleNamespace(output_source=None))},
        {_OUTPUT: StoreId("cache")},
    )
    assert ctx.store_for_output_path(_OUTPUT) is None


def test_an_unrecorded_path_has_no_location() -> None:
    ctx = _context({StoreId("builder"): _backend("builder")}, {})
    assert ctx.store_for_output_path(_OUTPUT) is None
