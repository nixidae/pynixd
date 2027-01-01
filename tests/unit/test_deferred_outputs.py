"""An output that only deferrable goals wait for stays on the store that built it.

``docs/design/deferred-outputs.md``, nixidae/nixidae#2043.
"""

from __future__ import annotations

from dataclasses import dataclass
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, cast

import anyio
import pytest

from nix_daemon_protocol.ids import BuildId, RequestId, StoreId
from nix_daemon_protocol.store_path import StorePath
from pynixd import builders
from pynixd.build_queue import BuildQueue, QueuedBuild, new_request_id
from pynixd.deferred import DeferredPath
from pynixd.exceptions import BackendError
from pynixd.execution import Executor
from pynixd.goals.build_derivation import BuildDerivationGoal
from pynixd.handlers.build_derivation import _brought_here
from pynixd.output_holds import OutputHolds
from pynixd.serde import (
    BasicDerivation,
    BuildDerivationRequest,
    BuildDerivationResponse,
    BuildMode,
    BuildResult,
    BuildResultStatus,
    DerivationOutput,
)
from pynixd.staging import InputsUnavailable
from tests._conftest.execution import (
    SIGNATURE,
    FakeConn,
    FakeLocal,
    FakeSandbox,
    Streamed,
    Triggers,
    answering,
    fake_executor,
    request,
)
from tests._conftest.placement import FakeStore
from tests._conftest.probe import info
from tests.goal_group import goals_running
from tests.unit.test_build_derivation_goal import FakeEngine, FakeScheduler

if TYPE_CHECKING:
    from collections.abc import Iterable, Sequence

    from nix_daemon_protocol.valid_path_info import ValidPathInfo
    from pynixd.answer import Answer
    from pynixd.goals.engine import GoalEngine
    from pynixd.goals.results import GoalResult

OUT = "/nix/store/00000000000000000000000000000001-out"
BUILDER = StoreId("aws-arm-big-1")
ONE, TWO = RequestId(1), RequestId(2)


def _builder(steps: list[str]) -> FakeStore:
    store = FakeStore(BUILDER)
    store.events = steps
    store.conn = FakeConn(events=steps)
    store.conn.answer = answering(BuildResultStatus.BUILT)

    async def closure(paths: Iterable[StorePath]) -> list[ValidPathInfo]:
        return [info(str(p)) for p in paths]

    store.query_closure_with_info = closure  # type: ignore[method-assign]
    return store


async def _run(*, here: Sequence[bool], local: FakeLocal | None = None) -> tuple[list[str], QueuedBuild, BuildQueue]:
    """One remote build, which a goal of request *i* + 1 asks for with ``outputs_here=here[i]``."""
    steps: list[str] = []
    store = _builder(steps)
    stream = Streamed()
    stream.before = lambda: steps.append("pull")
    queue = BuildQueue()
    build_id = None
    for i, wanted_here in enumerate(here, start=1):
        build_id, _ = await queue.enqueue(
            request("x", outputs={"out": OUT}),
            from_goal_path=True,
            goal_request_id=RequestId(i),
            outputs_here=wanted_here,
        )
    assert build_id is not None
    build = queue.by_id[build_id]
    executor = fake_executor(
        queue, {store.store_id: store}, local=local or FakeLocal(), stream=stream, trigger=Triggers(steps)
    )
    await executor.run(build, store)
    return steps, build, queue


@pytest.mark.anyio
async def test_an_output_no_goal_needs_here_is_not_pulled_and_stays_held_on_its_builder() -> None:
    steps, build, queue = await _run(here=[False])

    assert "pull" not in steps
    assert build.answer.result().result.status == BuildResultStatus.BUILT
    assert steps.index("hold conn") < steps.index("slot given back"), "the hold roots before the build's worker ends"
    assert "closed" not in steps, "the hold outlives the run"
    assert queue.holds.holding(BUILDER)
    [(path, deferred)] = build.held_outputs.items()
    assert path == StorePath(OUT)
    assert deferred.held_by == BUILDER
    assert deferred.info.path == StorePath(OUT)


@pytest.mark.anyio
@pytest.mark.parametrize("link_lost", [False, True])
async def test_a_machine_that_goes_with_the_outputs_of_a_build_costs_an_attempt(link_lost: bool) -> None:
    """``docs/design/end-notice.md``: the build succeeded, and its outputs went away before they were here."""
    store = _builder([])
    stream = Streamed(fail_first=9)
    only_sends: list[bool] = []

    def pulls() -> None:
        store.link_lost = link_lost
        only_sends.append(build.only_sends)

    stream.before = pulls
    queue = BuildQueue()
    build_id, _ = await queue.enqueue(
        request("x", outputs={"out": OUT}), from_goal_path=True, goal_request_id=ONE, outputs_here=True
    )
    build = queue.by_id[build_id]
    executor = fake_executor(queue, {store.store_id: store}, local=FakeLocal(), stream=stream, trigger=Triggers([]))
    executor.remote.pull_backoff = 0.0
    build.worker = anyio.CancelScope()

    await executor.run(build, store)

    assert set(only_sends) == {True}, "the end of the machine cuts no pull"

    if link_lost:
        assert build.is_pending
        assert build.store_failures == {BUILDER: 1}, "a pod that is gone rules out no other pod"
    else:
        assert build.answer.result().result.status == BuildResultStatus.MISC_FAILURE


@pytest.mark.anyio
async def test_the_hold_ends_when_the_request_that_built_it_lets_go() -> None:
    steps, build, queue = await _run(here=[False])
    assert build.holders == {ONE}

    await queue.release_request(ONE)

    assert steps[-1] == "closed"
    assert not queue.holds.holding(BUILDER)


@pytest.mark.anyio
async def test_an_output_a_goal_needs_here_is_pulled_as_before() -> None:
    steps, build, queue = await _run(here=[True])

    assert "pull" in steps
    assert "hold conn" not in steps
    assert steps.index("transfer given back") > steps.index("pull")
    assert build.held_outputs == {}
    assert not queue.holds.holding(BUILDER)


@pytest.mark.anyio
@pytest.mark.parametrize("here", [[False, True], [True, False]], ids=["needs it last", "needs it first"])
async def test_one_asker_that_needs_the_output_here_makes_the_shared_build_pull(here: list[bool]) -> None:
    steps, build, _queue = await _run(here=here)

    assert "pull" in steps
    assert build.held_outputs == {}


@pytest.mark.anyio
async def test_an_output_the_local_store_holds_is_pulled_for_nothing_rather_than_held() -> None:
    steps, build, queue = await _run(here=[False], local=FakeLocal([info(OUT)]))

    assert "hold conn" not in steps
    assert build.held_outputs == {}
    assert not queue.holds.holding(BUILDER)


@pytest.mark.anyio
async def test_a_store_hold_ends_with_the_last_request_that_needs_it() -> None:
    steps: list[str] = []
    store = _builder(steps)
    holds = OutputHolds()

    await holds.hold(store, [StorePath(OUT)], [ONE])
    await holds.hold(store, [StorePath(OUT)], [TWO])
    await holds.release(ONE)
    assert holds.holding(BUILDER)
    assert "closed" not in steps

    await holds.release(TWO)
    assert not holds.holding(BUILDER)
    assert steps == ["hold conn", "hold", "closed"], "one connection, and a path held once"


@pytest.mark.anyio
async def test_a_hold_that_failed_to_root_closes_its_connection() -> None:
    steps: list[str] = []
    store = _builder(steps)
    holds = OutputHolds()

    created = store.open_hold

    async def refusing() -> FakeConn:
        conn = await created()

        async def call(request: object, **_kwargs: object) -> None:
            del request
            raise ConnectionError("gone")

        conn.call = call  # type: ignore[method-assign]
        return conn

    store.open_hold = refusing  # type: ignore[method-assign]
    with pytest.raises(ConnectionError):
        await holds.hold(store, [StorePath(OUT)], [ONE])

    assert not holds.holding(BUILDER)
    assert steps[-1] == "closed"

    store.open_hold = created  # type: ignore[method-assign]
    await holds.hold(store, [StorePath(OUT)], [TWO])
    assert holds.holding(BUILDER)
    assert steps.count("hold conn") == 2, "the next hold opens a connection of its own"


class _Scheduler(FakeScheduler):
    """A scheduler whose one queued build left *held* on its builder."""

    def __init__(self, held: dict[StorePath, DeferredPath]) -> None:
        super().__init__()
        self.outputs_here: bool | None = None
        self.queued = SimpleNamespace(
            wants_here=False,
            held_outputs=held,
            lost_inputs=frozenset(),
            options=None,
            limits={},
            goes_on_for=frozenset(),
        )
        self.queue = SimpleNamespace(by_id={BuildId(1): self.queued})

    async def build_derivation(  # type: ignore[override]  # records the one keyword the fake drops
        self, request: BuildDerivationRequest, *, outputs_here: bool = True, **kwargs: Any
    ) -> tuple[BuildId, Answer[BuildDerivationResponse]]:
        self.outputs_here = outputs_here
        self.queued.request = request
        return await super().build_derivation(request, **kwargs)


def _goal(held: dict[StorePath, DeferredPath]) -> tuple[BuildDerivationGoal, _Scheduler]:
    scheduler = _Scheduler(held)
    request = BuildDerivationRequest(
        drv_path=StorePath(path="/nix/store/00000000000000000000000000000001-test.drv"),
        derivation=BasicDerivation(platform="x86_64-linux", builder="", outputs={"out": DerivationOutput(path=OUT)}),
        build_mode=BuildMode.NORMAL,
    )
    # The local store answers nothing: a goal that waited for the held output to appear here would fail.
    return BuildDerivationGoal(cast("GoalEngine", FakeEngine(scheduler)), request), scheduler


async def _built(goal: BuildDerivationGoal, scheduler: _Scheduler) -> GoalResult:
    async with goals_running(goal.engine):
        await goal.start()
        await scheduler.started.wait()
        if scheduler.answer is None:
            raise RuntimeError("no build answer")
        scheduler.answer.set(BuildDerivationResponse(result=BuildResult(status=BuildResultStatus.BUILT)))
        return await goal.result()


HELD = {StorePath(OUT): DeferredPath(info(OUT), (), held_by=BUILDER)}


@pytest.mark.anyio
async def test_a_build_only_deferrable_goals_wait_for_answers_its_outputs_as_held() -> None:
    goal, scheduler = _goal(dict(HELD))
    goal.wanted(here=False)

    result = await _built(goal, scheduler)

    assert scheduler.outputs_here is False
    assert result.result.status == BuildResultStatus.BUILT
    assert result.absent == HELD


@pytest.mark.anyio
async def test_one_goal_that_needs_the_outputs_here_before_the_queue_asks_for_them() -> None:
    goal, scheduler = _goal(dict(HELD))
    goal.wanted(here=False)
    goal.wanted(here=True)
    goal.wanted(here=False)

    await _built(goal, scheduler)

    assert scheduler.outputs_here is True


@pytest.mark.anyio
async def test_a_goal_that_needs_the_outputs_here_after_the_queue_tells_the_queued_build() -> None:
    goal, scheduler = _goal(dict(HELD))
    goal.wanted(here=False)
    async with goals_running(goal.engine):
        await goal.start()
        await scheduler.started.wait()
        # While the scheduler call runs: the goal does not know its build's id yet.
        goal.wanted(here=True)
        if scheduler.answer is None:
            raise RuntimeError("no build answer")
        scheduler.answer.set(BuildDerivationResponse(result=BuildResult(status=BuildResultStatus.BUILT)))
        await goal.result()

    assert scheduler.queued.wants_here is True


@pytest.mark.anyio
async def test_a_caller_that_says_nothing_needs_the_outputs_here() -> None:
    goal, scheduler = _goal(dict(HELD))

    await _built(goal, scheduler)

    assert scheduler.outputs_here is True


@dataclass
class _World:
    """One remote build that only a deferrable goal asks for, not run yet."""

    steps: list[str]
    store: FakeStore
    build: QueuedBuild
    executor: Executor[FakeStore, FakeStore, FakeLocal, FakeSandbox]
    local: FakeLocal
    here: FakeSandbox


async def _deferring(*, out: str = OUT) -> _World:
    steps: list[str] = []
    store = _builder(steps)
    local = FakeLocal()
    stream = Streamed()

    def pulled() -> None:
        steps.append("pull")
        local.infos.append(info(OUT))

    stream.before = pulled
    queue = BuildQueue()
    build_id, _ = await queue.enqueue(
        request("x", outputs={"out": out}), from_goal_path=True, goal_request_id=ONE, outputs_here=False
    )
    here = FakeSandbox()
    executor = fake_executor(
        queue, {store.store_id: store}, local=local, here=here, stream=stream, trigger=Triggers(steps)
    )
    return _World(steps, store, queue.by_id[build_id], executor, local, here)


def _pulled_as_before(world: _World) -> None:
    assert "hold conn" not in world.steps
    assert "pull" in world.steps
    assert world.build.held_outputs == {}
    assert world.build.answer.result().result.status == BuildResultStatus.BUILT
    assert world.build.retries == 0, "the build succeeded; nothing retries it"


@pytest.mark.anyio
async def test_an_output_the_derivation_does_not_name_is_pulled() -> None:
    """A floating output has no path until it is built: a realisation here would name a path the store lacks."""
    world = await _deferring(out="")
    world.store.conn.answer = answering(BuildResultStatus.BUILT, realised=OUT)

    await world.executor.run(world.build, world.store)

    assert "hold conn" not in world.steps
    assert "pull" in world.steps
    assert world.build.held_outputs == {}


@pytest.mark.anyio
async def test_a_clients_own_builder_keeps_nothing() -> None:
    world = await _deferring()
    world.store.session_only = True

    await world.executor.run(world.build, world.store)

    _pulled_as_before(world)


@pytest.mark.anyio
async def test_a_build_pod_keeps_nothing() -> None:
    """A pod ends with its build, and its pull is confined."""
    world = await _deferring()

    await world.executor._build_remote(world.build, world.store, world.store, confined=True)  # noqa: SLF001 -- the pod path's call

    _pulled_as_before(world)


@pytest.mark.anyio
async def test_a_local_post_build_hook_keeps_the_pull() -> None:
    """The hook runs for each built output once it is here; a deferred output would skip it."""
    world = await _deferring()
    world.here.hook_set = True

    await world.executor.run(world.build, world.store)

    _pulled_as_before(world)
    assert world.here.hooks == [{StorePath(OUT)}]


@pytest.mark.anyio
async def test_a_hold_that_fails_pulls_as_before() -> None:
    """A reverse builder that came back has a new connection; the hold's old one fails, and the build stands."""
    world = await _deferring()

    async def gone() -> FakeConn:
        raise ConnectionError("the builder's old connection is gone")

    world.store.open_hold = gone  # type: ignore[method-assign]

    await world.executor.run(world.build, world.store)

    _pulled_as_before(world)


@pytest.mark.anyio
async def test_a_builder_that_does_not_tell_the_closure_of_the_outputs_pulls_as_before() -> None:
    """The build succeeded, so a question about its outputs that fails must not end it."""
    world = await _deferring()

    async def silent(paths: Iterable[StorePath]) -> list[ValidPathInfo]:
        raise TimeoutError(f"no answer about {len(list(paths))} paths")

    world.store.query_closure_with_info = silent  # type: ignore[method-assign]

    await world.executor.run(world.build, world.store)

    _pulled_as_before(world)


@pytest.mark.anyio
@pytest.mark.parametrize("where", ["closure", "hold"])
async def test_a_builder_that_goes_silent_after_the_build_costs_a_pull(
    monkeypatch: pytest.MonkeyPatch, where: str
) -> None:
    """A builder that runs pynixd answers the question about the closure in one call, which has no limit of its own."""
    monkeypatch.setattr(builders, "HOLD_LIMIT", 0.05)
    world = await _deferring()

    async def silent(*_args: object) -> Any:
        await anyio.sleep_forever()

    monkeypatch.setattr(world.store, "query_closure_with_info" if where == "closure" else "open_hold", silent)

    with anyio.fail_after(5):
        await world.executor.run(world.build, world.store)

    _pulled_as_before(world)


@pytest.mark.anyio
@pytest.mark.parametrize("first_ends", [False, True], ids=["the first stays", "the first ends"])
async def test_a_client_that_joins_during_the_hold_gets_its_output_here(
    monkeypatch: pytest.MonkeyPatch, *, first_ends: bool
) -> None:
    """The run asked whether a goal needs the outputs here before it waited for the builder."""
    world = await _deferring()
    queue, opened = world.executor.queue, world.store.open_hold

    async def joins() -> FakeConn:
        joined, _ = await queue.enqueue(world.build.request)
        assert joined == world.build.build_id
        if first_ends:
            await queue.release_request(ONE)
        return await opened()

    monkeypatch.setattr(world.store, "open_hold", joins)

    await world.executor.run(world.build, world.store)

    assert "pull" in world.steps
    assert world.build.held_outputs == {}
    assert world.build.answer.result().result.status == BuildResultStatus.BUILT
    assert queue.holds.holding(BUILDER) is not first_ends


@pytest.mark.anyio
async def test_a_goal_that_joins_while_the_hold_of_nobody_closes_gets_a_pull() -> None:
    """The hold saw no request, so nothing roots the output, though the build has a holder again."""
    world = await _deferring()
    queue, opened = world.executor.queue, world.store.open_hold

    async def nobody_left() -> FakeConn:
        await queue.enqueue(world.build.request)
        await queue.release_request(ONE)
        conn = await opened()
        closes = conn.close

        async def close() -> None:
            await queue.enqueue(world.build.request, from_goal_path=True, goal_request_id=TWO, outputs_here=False)
            await closes()

        conn.close = close  # type: ignore[method-assign]
        return conn

    world.store.open_hold = nobody_left  # type: ignore[method-assign]
    # Only the check of the hold is left: the client that kept the build alive needs it here, and says so late.
    world.executor.remote._defers = lambda build: True  # type: ignore[method-assign]  # noqa: SLF001

    await world.executor.run(world.build, world.store)

    assert world.build.holders == {TWO}
    assert "pull" in world.steps
    assert world.build.held_outputs == {}


class _Bringer:
    def __init__(self, *, gone: bool = False) -> None:
        self.gone = gone
        self.brought: list[set[StorePath]] = []

    async def bring_here(self, drv_path: str, absent: object, paths: set[StorePath]) -> None:
        del absent
        if self.gone:
            raise InputsUnavailable(drv_path, paths)
        self.brought.append(paths)


@pytest.mark.anyio
async def test_a_client_that_joined_after_the_hold_gets_its_output_before_its_answer() -> None:
    world = await _deferring()
    await world.executor.run(world.build, world.store)
    assert world.build.held_outputs
    answer = world.build.answer.result()

    scheduler = _Bringer()
    assert await _brought_here(cast("Any", scheduler), world.build, answer) is answer
    assert scheduler.brought == [{StorePath(OUT)}]

    lost = await _brought_here(cast("Any", _Bringer(gone=True)), world.build, answer)
    assert lost.result.status == BuildResultStatus.TRANSIENT_FAILURE, "not `built` for an output that nobody can read"


@pytest.mark.anyio
async def test_a_client_that_joined_late_keeps_the_outputs_held_until_it_has_them() -> None:
    world = await _deferring()
    await world.executor.run(world.build, world.store)
    queue = world.executor.queue

    # The ids this file writes itself are the first ones.
    new_request_id()
    new_request_id()
    claim = queue.claim_held(world.build)
    assert claim is not None
    await queue.release_request(ONE)
    assert queue.holds.holding(BUILDER), "the machine stays while the client's pull runs"

    await queue.holds.release(claim)
    assert not queue.holds.holding(BUILDER)
    world.build.held_outputs = {}
    assert queue.claim_held(world.build) is None


@pytest.mark.anyio
async def test_a_late_pull_signs_what_it_brings_though_the_last_request_ended_meanwhile() -> None:
    world = await _deferring()
    await world.executor.run(world.build, world.store)
    remote = world.executor.remote
    pull = remote.pull_held

    async def slow(store_id: StoreId, paths: Sequence[StorePath]) -> int:
        moved = await pull(store_id, paths)
        await world.executor.queue.release_request(ONE)
        return moved

    remote.pull_held = slow  # type: ignore[assignment,method-assign]

    await world.executor.pull_held(BUILDER, [StorePath(OUT)])

    assert world.here.signed == [{StorePath(OUT)}]
    assert world.executor.output_locations[OUT] == BUILDER


@pytest.mark.anyio
async def test_a_failed_build_and_one_whose_outputs_are_here_bring_nothing() -> None:
    world = await _deferring()
    await world.executor.run(world.build, world.store)
    scheduler = cast("Any", _Bringer())
    failed = BuildDerivationResponse(result=BuildResult(status=BuildResultStatus.PERMANENT_FAILURE))
    assert await _brought_here(scheduler, world.build, failed) is failed
    world.build.held_outputs = {}
    answer = world.build.answer.result()
    assert await _brought_here(scheduler, world.build, answer) is answer
    assert await _brought_here(scheduler, None, answer) is answer
    assert scheduler.brought == []


@pytest.mark.anyio
async def test_a_late_pull_signs_locates_and_records_what_the_build_made() -> None:
    world = await _deferring()
    world.executor.ca_derivations = lambda: True
    await world.executor.run(world.build, world.store)
    assert world.build.held_outputs
    assert world.here.signed == []

    here = await world.executor.pull_held(BUILDER, [StorePath(OUT)])

    assert here == {StorePath(OUT)}
    assert world.here.signed == [{StorePath(OUT)}]
    assert world.executor.output_locations[OUT] == BUILDER
    assert [(str(r.out_path), r.signatures) for r in world.local.realisations.values()] == [(OUT, [SIGNATURE])]


@pytest.mark.anyio
async def test_a_late_pull_from_a_store_that_is_gone_fails() -> None:
    world = await _deferring()

    with pytest.raises(BackendError, match="is gone"):
        await world.executor.remote.pull_held(StoreId("gone"), [StorePath(OUT)])
