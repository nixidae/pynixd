"""Unit tests for build request root goals."""

from __future__ import annotations

import contextlib
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, cast

import anyio
import pytest

from nix_daemon_protocol.ids import LOCAL_STORE_ID, StoreId
from pynixd.exceptions import BackendError
from pynixd.goals.engine import GoalEngine
from pynixd.goals.goal import Goal
from pynixd.goals.requests import SLOW_ROOT_GOAL_SECONDS, BuildPathsWithResultsGoal
from pynixd.goals.results import GoalResult, goal_failure, goal_success
from pynixd.serde import (
    MAX_WIRE_STATUS,
    BuildMode,
    BuildPathsRequest,
    BuildPathsWithResultsRequest,
    BuildPathsWithResultsResponse,
    BuildResultStatus,
    DerivedPath,
)
from pynixd.tracing import OpTrace
from tests.goal_group import result_of

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Iterator, Mapping

    from nix_daemon_protocol.derived_path import DerivedPath
    from pynixd.connection import ClientConn
    from pynixd.goals.dispatch_order import DispatchTurn
    from pynixd.tracing import AttributeValue


class FakeEnsureGoal(Goal[GoalResult]):
    def __init__(
        self,
        engine: GoalEngine,
        result: GoalResult,
        *,
        before_result: Callable[[], Awaitable[None]] | None = None,
    ) -> None:
        super().__init__(engine)
        self._result = result
        self._before_result = before_result
        # `FakeEngine.get_ensure_derived_path_goal` fills this in, the way the
        # real goal carries the path it was made for. `_goal_order` reads it to
        # take the goals in the order that Nix takes them, which is the order
        # of the derivation name. Issue nixidae/nixidae#235.
        self.derived_path: DerivedPath | None = None
        self.subscribers: list[ClientConn] = []
        self.outcome: str | None = "substituted"
        self.steps: dict[str, float] = {"substitute the known outputs": 0.5}

    def take_a_turn(self, turn: DispatchTurn) -> None:
        """Accept the place of this goal in the order, and hold nobody.

        The real goal keeps the turn until its build reaches the queue. This
        fake enqueues no build, so it marks the turn decided at once and the
        goals after it start with no delay. Issue nixidae/nixidae#246.
        """
        turn.decided()

    async def subscribe(self, client: ClientConn | None) -> None:
        if client is not None:
            self.subscribers.append(client)

    async def _run(self) -> GoalResult:
        if self._before_result is not None:
            await self._before_result()
        return self._result


class FakeEngine:
    def __init__(self, goals: dict[str, FakeEnsureGoal]) -> None:
        self.goals = goals
        # A backend is present, so `max-jobs` of the client does not reach the
        # loop of the root goals. `_build_slots` gives the reason. Issue nixidae/nixidae#229.
        # `no_schedule` is the property that separates a builder from a
        # substituter, and `_build_slots` counts the builders alone. Issue nixidae/nixidae#235.
        self.ctx = SimpleNamespace(
            stores={
                LOCAL_STORE_ID: SimpleNamespace(no_schedule=False),
                StoreId("builder"): SimpleNamespace(no_schedule=False),
            }
        )

    def substituter_ids(self) -> tuple[str, ...]:
        return ()

    async def substituter_ids_for(self, client: object) -> tuple[str, ...]:
        return self.substituter_ids()

    async def get_ensure_derived_path_goal(
        self,
        path: DerivedPath,
        build_mode: int,
        substituter_ids: tuple[str, ...],
        *,
        keys: object = (),
    ) -> FakeEnsureGoal:
        del build_mode, substituter_ids
        goal = self.goals[str(path)]
        goal.derived_path = path
        return goal

    async def build_paths_with_results(
        self,
        request: BuildPathsWithResultsRequest,
        client: ClientConn | None = None,
        hold: Any = None,
    ) -> BuildPathsWithResultsResponse:
        del hold
        return await result_of(BuildPathsWithResultsGoal(cast("GoalEngine", self), request, client))


def _serde_path(path: str) -> Any:
    return DerivedPath(path)


def _request(paths: set[str]) -> BuildPathsWithResultsRequest:
    derived_paths: list[Any] = [_serde_path(path) for path in sorted(paths)]
    return BuildPathsWithResultsRequest(
        derived_paths=cast("list[DerivedPath]", derived_paths),
        build_mode=BuildMode.NORMAL,
    )


@pytest.mark.anyio
async def test_build_paths_with_results_keeps_successes_when_one_root_fails() -> None:
    success_path = "/nix/store/11111111111111111111111111111111-success.drv!out"
    failure_path = "/nix/store/22222222222222222222222222222222-failure.drv!out"
    engine = FakeEngine(
        {
            success_path: FakeEnsureGoal(cast("GoalEngine", None), goal_success()),
            failure_path: FakeEnsureGoal(
                cast("GoalEngine", None),
                goal_failure("pynixd: expected test failure", BuildResultStatus.UNKNOWN),
            ),
        }
    )
    for goal in engine.goals.values():
        goal.engine = cast("GoalEngine", engine)

    response = await result_of(
        BuildPathsWithResultsGoal(
            cast("GoalEngine", engine),
            _request({success_path, failure_path}),
        )
    )

    results_by_path = {str(item.path): item.result for item in response.results}
    assert set(results_by_path) == {success_path, failure_path}
    assert BuildResultStatus(results_by_path[success_path].status).is_success

    # A failure, and one a client can read. The goal above produced `UNKNOWN`,
    # and this used to assert that value came back. It cannot: `UNKNOWN` is 102,
    # the wire carries the status as one byte a client looks up in a table of
    # 15, and `BuildPathsWithResultsGoal` now calls `for_the_wire()` on the way
    # out. The subject of this test is that one failing root does not take the
    # successful one with it, and that is unchanged.
    failure_status = BuildResultStatus(results_by_path[failure_path].status)
    assert not failure_status.is_success
    assert failure_status <= MAX_WIRE_STATUS, f"{failure_status.name} cannot be written to the wire"


@pytest.mark.anyio
async def test_build_paths_reports_failure_when_any_root_fails() -> None:
    success_path = "/nix/store/11111111111111111111111111111111-success.drv!out"
    failure_path = "/nix/store/22222222222222222222222222222222-failure.drv!out"
    engine = FakeEngine(
        {
            success_path: FakeEnsureGoal(cast("GoalEngine", None), goal_success()),
            failure_path: FakeEnsureGoal(
                cast("GoalEngine", None),
                goal_failure("pynixd: expected test failure", BuildResultStatus.UNKNOWN),
            ),
        }
    )
    for goal in engine.goals.values():
        goal.engine = cast("GoalEngine", engine)

    derived_paths: list[Any] = [_serde_path(success_path), _serde_path(failure_path)]

    # **An error, and not a value.** `daemon.cc:558` of Nix writes a constant
    # `1` after `buildPaths`, and `buildPaths` throws when a build fails. A
    # client of Nix reads that number and drops it, so a failure carried in
    # the number reached nobody. Issue nixidae/nixidae#216.
    with pytest.raises(BackendError, match="expected test failure"):
        await GoalEngine.build_paths(
            cast("GoalEngine", engine),
            BuildPathsRequest(
                derived_paths=cast("list[DerivedPath]", derived_paths),
                build_mode=BuildMode.NORMAL,
            ),
        )


@pytest.mark.anyio
async def test_build_paths_answers_one_when_every_root_succeeds() -> None:
    """The same constant that Nix writes, and not a status of its own."""
    success_path = "/nix/store/11111111111111111111111111111111-success.drv!out"
    engine = FakeEngine({success_path: FakeEnsureGoal(cast("GoalEngine", None), goal_success())})
    for goal in engine.goals.values():
        goal.engine = cast("GoalEngine", engine)

    derived_paths: list[Any] = [_serde_path(success_path)]
    response = await GoalEngine.build_paths(
        cast("GoalEngine", engine),
        BuildPathsRequest(
            derived_paths=cast("list[DerivedPath]", derived_paths),
            build_mode=BuildMode.NORMAL,
        ),
    )

    assert response.value == 1


class StageRecorder(OpTrace):
    __slots__ = ("children", "stages")

    def __init__(self) -> None:
        self.stages: list[str] = []
        self.children: list[tuple[str, float, Mapping[str, AttributeValue]]] = []

    def child(self, name: str, started_ns: int, ended_ns: int, attributes: Mapping[str, AttributeValue]) -> None:
        self.children.append((name, (ended_ns - started_ns) / 1e9, attributes))

    @contextlib.contextmanager
    def stage(self, name: str) -> Iterator[None]:
        self.stages.append(name)
        yield


@pytest.mark.anyio
async def test_the_request_s_goals_are_stages_of_its_operation() -> None:
    """Where a no-op `BuildPaths` spends 40 s is invisible without them. nixidae/nixidae#1713."""
    path = "/nix/store/11111111111111111111111111111111-success.drv!out"
    engine = FakeEngine({path: FakeEnsureGoal(cast("GoalEngine", None), goal_success())})
    for goal in engine.goals.values():
        goal.engine = cast("GoalEngine", engine)
    recorder = StageRecorder()
    client = SimpleNamespace(op_trace=recorder, options=None, standard_features=frozenset())

    await result_of(BuildPathsWithResultsGoal(cast("GoalEngine", engine), _request({path}), cast("ClientConn", client)))

    assert recorder.stages == ["take the goals", "run the goals"]


@pytest.mark.anyio
async def test_a_slow_root_goal_is_a_span_with_its_branch_and_steps() -> None:
    """Only the slow one: a request of thousands of paths must not cost thousands of spans. nixidae/nixidae#1713."""
    slow_path = "/nix/store/11111111111111111111111111111111-slow.drv!out"
    fast_path = "/nix/store/22222222222222222222222222222222-fast.drv!out"
    engine = FakeEngine(
        {
            slow_path: FakeEnsureGoal(
                # Past the threshold, not on it: the loop's millisecond timer can wake a hair before the wall clock
                # that the span measures reaches it.
                cast("GoalEngine", None),
                goal_success(),
                before_result=lambda: anyio.sleep(SLOW_ROOT_GOAL_SECONDS * 2),
            ),
            fast_path: FakeEnsureGoal(cast("GoalEngine", None), goal_success()),
        }
    )
    for goal in engine.goals.values():
        goal.engine = cast("GoalEngine", engine)
    recorder = StageRecorder()
    client = SimpleNamespace(op_trace=recorder, options=None, standard_features=frozenset())

    await result_of(
        BuildPathsWithResultsGoal(
            cast("GoalEngine", engine), _request({slow_path, fast_path}), cast("ClientConn", client)
        )
    )

    [(name, seconds, attributes)] = recorder.children
    assert name == "root goal"
    assert seconds >= SLOW_ROOT_GOAL_SECONDS
    assert attributes == {
        "pynixd.derived_path": slow_path,
        "pynixd.outcome": "substituted",
        "pynixd.step.substitute the known outputs": 0.5,
    }


@pytest.mark.anyio
async def test_build_paths_with_results_runs_root_goals_in_parallel() -> None:
    first_path = "/nix/store/11111111111111111111111111111111-first.drv!out"
    second_path = "/nix/store/22222222222222222222222222222222-second.drv!out"
    second_started = anyio.Event()

    async def wait_for_second() -> None:
        await second_started.wait()

    async def mark_second_started() -> None:
        second_started.set()

    engine = FakeEngine(
        {
            first_path: FakeEnsureGoal(
                cast("GoalEngine", None),
                goal_success(),
                before_result=wait_for_second,
            ),
            second_path: FakeEnsureGoal(
                cast("GoalEngine", None),
                goal_success(),
                before_result=mark_second_started,
            ),
        }
    )
    for goal in engine.goals.values():
        goal.engine = cast("GoalEngine", engine)

    with anyio.fail_after(1):
        response = await result_of(
            BuildPathsWithResultsGoal(
                cast("GoalEngine", engine),
                _request({first_path, second_path}),
            )
        )

    assert {str(item.path) for item in response.results} == {first_path, second_path}


@pytest.mark.anyio
async def test_the_answers_come_back_in_the_order_of_the_request() -> None:
    """The client reads the answers by position, so the order is the contract.

    `DerivedPaths` of Nix is a vector, and `Store::buildPathsWithResults`
    answers one result for each request in that order. pynixd held the request
    in a set and then sorted it, so the answer followed the hash part of each
    store path. `build.sh:8` of the functional suite passed or failed by luck
    of that hash. Issue nixidae/nixidae#219.
    """
    # `z...` sorts after `a...`, and the request asks for it first.
    later = "/nix/store/zz111111111111111111111111111111-later.drv!out"
    earlier = "/nix/store/aa222222222222222222222222222222-earlier.drv!out"
    engine = FakeEngine(
        {
            later: FakeEnsureGoal(cast("GoalEngine", None), goal_success()),
            earlier: FakeEnsureGoal(cast("GoalEngine", None), goal_success()),
        }
    )
    for goal in engine.goals.values():
        goal.engine = cast("GoalEngine", engine)

    derived_paths: list[Any] = [_serde_path(later), _serde_path(earlier)]
    response = await result_of(
        BuildPathsWithResultsGoal(
            cast("GoalEngine", engine),
            BuildPathsWithResultsRequest(
                derived_paths=cast("list[DerivedPath]", derived_paths),
                build_mode=BuildMode.NORMAL,
            ),
        )
    )

    assert [str(item.path) for item in response.results] == [later, earlier]


@pytest.mark.anyio
async def test_a_repeated_path_gets_one_answer_for_each_request() -> None:
    """A set dropped the second one, and Nix answers both."""
    path = "/nix/store/11111111111111111111111111111111-twice.drv!out"
    engine = FakeEngine({path: FakeEnsureGoal(cast("GoalEngine", None), goal_success())})
    for goal in engine.goals.values():
        goal.engine = cast("GoalEngine", engine)

    derived_paths: list[Any] = [_serde_path(path), _serde_path(path)]
    response = await result_of(
        BuildPathsWithResultsGoal(
            cast("GoalEngine", engine),
            BuildPathsWithResultsRequest(
                derived_paths=cast("list[DerivedPath]", derived_paths),
                build_mode=BuildMode.NORMAL,
            ),
        )
    )

    assert [str(item.path) for item in response.results] == [path, path]


@pytest.mark.anyio
@pytest.mark.parametrize("raised", [True, False], ids=["raised", "result"])
async def test_an_error_the_builder_raised_ends_the_request(raised: bool) -> None:
    """Nix's `buildPathsWithResults` lets the `Error` end the operation, with its text.

    `provenance.sh:371` of the functional suite greps the client's stderr for
    `tag name '123-invalid' is invalid`. The builder answers it as a
    `MiscFailure` result, and Determinate's client prints that as
    `(cancelled)`. A `MiscFailure` of pynixd's own stays a result.
    nixidae/nixidae#1277.
    """
    message = "tag name '123-invalid' is invalid"
    failing = "/nix/store/11111111111111111111111111111111-simple.drv!out"
    fine = "/nix/store/22222222222222222222222222222222-fine.drv!out"
    failure = goal_failure(message, BuildResultStatus.RAISED if raised else BuildResultStatus.MISC_FAILURE)
    if raised:
        failure.raised = message
    engine = FakeEngine(
        {
            failing: FakeEnsureGoal(cast("GoalEngine", None), failure),
            fine: FakeEnsureGoal(cast("GoalEngine", None), goal_success()),
        }
    )
    for goal in engine.goals.values():
        goal.engine = cast("GoalEngine", engine)

    request = BuildPathsWithResultsGoal(cast("GoalEngine", engine), _request({failing, fine}))
    if raised:
        with pytest.raises(BackendError, match=message):
            await result_of(request)
        return
    response = await result_of(request)
    results = {str(item.path): item.result for item in response.results}
    assert results[failing].status == BuildResultStatus.MISC_FAILURE
    assert results[failing].error_msg == message
