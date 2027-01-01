"""A holder of a shared build enforces its own timeouts. Issue nixidae/nixidae#231.

The upstream build runs with the options of the client that made it, as the
first of two Nix clients builds while the second waits on the output lock.
A later client that set a tighter `max-silent-time` or `timeout` waited on
the owner's build without end -- the shape of the hang in #89.
"""

from __future__ import annotations

import contextlib
import time
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, cast

import anyio
import pytest

from nix_daemon_protocol.ids import RequestId
from pynixd.build_queue import BuildQueue, QueuedBuild
from pynixd.connection import ClientConn
from pynixd.goals import build_derivation
from pynixd.goals.build_derivation import BuildDerivationGoal, limit_reached, limits_the_owner_leaves
from pynixd.limits import BUILDS_AGAIN, Limit, SetLimit, outlasts
from pynixd.reach import ANYWHERE, Reach, RouteSource
from pynixd.serde import (
    BasicDerivation,
    BuildDerivationRequest,
    BuildDerivationResponse,
    BuildMode,
    BuildResult,
    BuildResultStatus,
    SetOptionsRequest,
    StorePath,
)
from pynixd.wire import BytesWriter
from tests._conftest.client_options import set_options
from tests.goal_group import goals_running, result_of
from tests.unit.test_build_derivation_goal import FakeEngine

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Mapping, Sequence

    from pynixd.connection import ClientConn
    from pynixd.goals.engine import GoalEngine
    from pynixd.goals.results import GoalResult


def _options(*, silent: int = 0, timeout: int | None = None) -> SetOptionsRequest:
    return set_options(max_silent_time=silent, overrides={} if timeout is None else {"timeout": str(timeout)})


def test_a_holder_enforces_only_what_the_owner_leaves() -> None:
    assert limits_the_owner_leaves(_options(silent=600), _options()) == (600, 0)
    assert limits_the_owner_leaves(_options(silent=600), _options(silent=60)) == (0, 0)
    assert limits_the_owner_leaves(_options(silent=60), _options(silent=600)) == (60, 0)
    assert limits_the_owner_leaves(_options(timeout=30), _options(timeout=0)) == (0, 30)
    assert limits_the_owner_leaves(_options(silent=0), _options(silent=600)) == (0, 0)
    assert limits_the_owner_leaves(None, _options()) == (0, 0)


def test_the_owner_enforces_nothing_itself() -> None:
    """The upstream daemon already applies the owner's limits."""
    owner = _options(silent=5, timeout=5)
    assert limits_the_owner_leaves(owner, owner) == (0, 0)


def _build(*, started: float | None, output: float | None) -> QueuedBuild:
    return cast("QueuedBuild", SimpleNamespace(started_at=started, last_output_at=output))


def test_queue_time_counts_against_no_limit() -> None:
    passed, wait = limit_reached(_build(started=None, output=None), 1, 1, now=1000.0)
    assert passed is None
    assert wait > 0


def test_silence_counts_from_the_last_output() -> None:
    build = _build(started=100.0, output=150.0)
    assert limit_reached(build, 60, 0, now=200.0) == (None, 10.0)
    assert limit_reached(build, 60, 0, now=210.0) == (60, 0.0)


def test_timeout_counts_from_the_start_whatever_the_output() -> None:
    build = _build(started=100.0, output=195.0)
    assert limit_reached(build, 0, 100, now=200.0) == (100, 0.0)


class _QueueScheduler:
    """`build_derivation` onto a real queue, with nothing that schedules."""

    def __init__(self) -> None:
        self.queue = BuildQueue()

    async def build_derivation(
        self,
        request: BuildDerivationRequest,
        *,
        from_goal_path: bool,
        goal_request_id: RequestId,
        options: SetOptionsRequest | None,
        delegated: bool = False,
        askers: Sequence[ClientConn] = (),
        absent_inputs: object = None,
        outputs_here: bool = True,
        route: Reach | None = None,
        runs_with: SetOptionsRequest | None = None,
    ) -> object:
        del absent_inputs, outputs_here
        return await self.queue.enqueue(
            request,
            from_goal_path=from_goal_path,
            goal_request_id=goal_request_id,
            options=options,
            askers=askers,
            delegated=delegated,
            reach=route or ANYWHERE,
            runs_with=runs_with,
        )


async def test_a_later_holder_with_a_tighter_silence_limit_times_out_alone() -> None:
    scheduler = _QueueScheduler()
    request = BuildDerivationRequest(
        drv_path=StorePath(path="/nix/store/00000000000000000000000000000001-silent.drv"),
        derivation=BasicDerivation(platform="x86_64-linux", builder=""),
        build_mode=BuildMode.NORMAL,
    )
    build_id, shared = await scheduler.queue.enqueue(
        request, from_goal_path=True, goal_request_id=RequestId(99), options=_options()
    )
    build = scheduler.queue.by_id[build_id]
    build.started_at = build.last_output_at = time.monotonic() - 10

    client = ClientConn(BytesWriter("client"))
    client.options = _options(silent=2)
    goal = BuildDerivationGoal(cast("GoalEngine", FakeEngine(cast("object", scheduler))), request)  # type: ignore[arg-type]  # a fake scheduler
    await goal.subscribe(client)

    result = await result_of(goal)

    assert result.result.status == BuildResultStatus.TIMED_OUT
    assert result.result.error_msg == "timed out after 2 seconds"
    # The owner still holds the build, and it runs on. This request does not, although it has not ended.
    assert not shared.done()
    assert build.holders == {RequestId(99)}


async def test_a_build_that_ends_as_the_limit_passes_is_no_timeout() -> None:
    """The goal waits for the queue's lock to let go, and the build's end is before it in that line."""
    scheduler = _QueueScheduler()
    queue = scheduler.queue
    request = BuildDerivationRequest(
        drv_path=StorePath(path="/nix/store/00000000000000000000000000000001-just-in-time.drv"),
        derivation=BasicDerivation(platform="x86_64-linux", builder=""),
        build_mode=BuildMode.NORMAL,
    )
    build_id, _ = await queue.enqueue(request, from_goal_path=True, goal_request_id=RequestId(99), options=_options())
    build = queue.by_id[build_id]
    build.started_at = build.last_output_at = time.monotonic()
    client = ClientConn(BytesWriter("client"))
    client.options = _options(silent=1)
    goal = BuildDerivationGoal(cast("GoalEngine", FakeEngine(cast("object", scheduler))), request)  # type: ignore[arg-type]  # a fake scheduler
    await goal.subscribe(client)
    results: list[GoalResult] = []

    async def waits() -> None:
        results.append(await result_of(goal))

    with anyio.fail_after(30):
        async with anyio.create_task_group() as tg:
            tg.start_soon(waits)
            await goal.wait_until_it_reached_the_queue()
            async with queue.lock:
                built = BuildDerivationResponse(result=BuildResult(status=BuildResultStatus.BUILT))
                tg.start_soon(queue.complete, build_id, built)
                await anyio.sleep(1.5)

    assert results[0].result.status == BuildResultStatus.BUILT


async def test_a_holder_that_goes_away_leaves_the_build_to_the_others() -> None:
    """A reaped goal must not cancel the future that every holder awaits. nixidae/nixidae#15."""
    scheduler = _QueueScheduler()
    request = BuildDerivationRequest(
        drv_path=StorePath(path="/nix/store/00000000000000000000000000000001-shared.drv"),
        derivation=BasicDerivation(platform="x86_64-linux", builder=""),
        build_mode=BuildMode.NORMAL,
    )
    async with contextlib.AsyncExitStack() as requests:
        goals: list[BuildDerivationGoal] = []
        for request_id in (1, 2):
            engine = FakeEngine(cast("object", scheduler))  # type: ignore[arg-type]  # a fake scheduler
            engine.request_id = RequestId(request_id)
            await requests.enter_async_context(goals_running(engine))
            goal = BuildDerivationGoal(cast("GoalEngine", engine), request)
            await goal.start()
            await goal.wait_until_it_reached_the_queue()
            goals.append(goal)
        hung_up, waiting = goals
        shared = next(iter(scheduler.queue.by_id.values())).answer

        hung_up.cancel()
        await anyio.sleep(0)
        await anyio.sleep(0)

        assert not shared.done()
        shared.set(
            BuildDerivationResponse(
                result=BuildResult(
                    status=BuildResultStatus.BUILT,
                    error_msg="",
                    times_built=1,
                    is_non_deterministic=0,
                    start_time=0,
                    stop_time=0,
                    built_outputs={},
                ),
            )
        )
        result = await waiting.result()
        assert result.result.status == BuildResultStatus.BUILT


def _ended(error: str, status: BuildResultStatus = BuildResultStatus.TIMED_OUT) -> BuildResult:
    return BuildResult(status=status, error_msg=error)


@pytest.mark.parametrize(
    ("mine", "error", "again"),
    [
        (_options(), "timed out after 5 seconds", True),
        (None, "timed out after 5 seconds", True),
        (_options(timeout=6), "timed out after 5 seconds", True),
        (_options(timeout=5), "timed out after 5 seconds", False),
        (_options(timeout=4), "timed out after 5 seconds", False),
        (_options(timeout=5), "timed out after 7 seconds of silence", True),
        (_options(silent=7), "timed out after 7 seconds of silence", False),
        (_options(silent=9, timeout=5), "timed out after 7 seconds of silence", True),
        # Nix gives the number a colour.
        (_options(), "building 'x' timed out after \x1b[35;1m5\x1b[0m seconds", True),
        (_options(silent=7), "timed out after \x1b[35;1m7\x1b[0m seconds of silence", False),
        # No limit of the first client: the builder did not follow its options.
        (_options(), "timed out after 60 seconds", False),
        (_options(timeout=90), "timed out after 60 seconds", False),
        (_options(), "timed out after 0 seconds", False),
        (_options(), "no machine of pool 'big' took the build within 5 seconds", False),
    ],
)
def test_who_builds_again_after_the_first_client_timed_out(
    mine: SetOptionsRequest | None, error: str, again: bool
) -> None:
    assert outlasts(mine, _options(silent=7, timeout=5), _ended(error)) is again


@pytest.mark.parametrize("owner", [None, _options()])
def test_the_machines_own_limit_is_replaced_only_by_a_longer_one(owner: SetOptionsRequest | None) -> None:
    """``timeout = 60`` in the machine's `nix.conf`, and the first client sent none."""
    at_60 = _ended("timed out after 60 seconds")
    assert outlasts(_options(timeout=90), owner, at_60)
    assert not outlasts(_options(timeout=60), owner, at_60)
    assert not outlasts(_options(), owner, at_60)
    assert not outlasts(_options(silent=90), owner, at_60)
    assert not outlasts(_options(), owner, _ended("timed out after 0 seconds"))


def test_the_client_whose_options_the_build_had_never_builds_again() -> None:
    owner = _options()
    assert not outlasts(owner, owner, _ended("timed out after 0 seconds"))
    assert not outlasts(None, None, _ended("timed out after 5 seconds"))


def test_the_words_say_which_of_two_equal_limits_passed() -> None:
    silence = _ended("timed out after 7 seconds of silence")
    assert not outlasts(_options(silent=7), _options(silent=7, timeout=7), silence)
    assert outlasts(_options(timeout=7), _options(silent=7, timeout=7), silence)


def test_only_a_timeout_makes_a_client_build_again() -> None:
    """The log of a failed build can hold the words too."""
    words = _ended("builder failed: timed out after 5 seconds", BuildResultStatus.PERMANENT_FAILURE)
    assert not outlasts(_options(), _options(timeout=5), words)


SHARED = BuildDerivationRequest(
    drv_path=StorePath(path="/nix/store/00000000000000000000000000000001-shared-timeout.drv"),
    derivation=BasicDerivation(platform="x86_64-linux", builder=""),
    build_mode=BuildMode.NORMAL,
)
LATE = BuildDerivationResponse(result=_ended("building the derivation timed out after 5 seconds"))
BUILT = BuildDerivationResponse(result=BuildResult(status=BuildResultStatus.BUILT))


NO_RULES: Mapping[int, Mapping[Limit, SetLimit]] = {}


@contextlib.asynccontextmanager
async def _asking(
    scheduler: _QueueScheduler, *options: SetOptionsRequest, rules: Mapping[int, Mapping[Limit, SetLimit]] = NO_RULES
) -> AsyncIterator[list[tuple[BuildDerivationGoal, BytesWriter]]]:
    """One goal for each of *options*, each of a request of its own, that want one build in this order."""
    async with contextlib.AsyncExitStack() as requests:
        asked: list[tuple[BuildDerivationGoal, BytesWriter]] = []
        for number, each in enumerate(options, 1):
            engine = FakeEngine(cast("object", scheduler))  # type: ignore[arg-type]  # a fake scheduler
            engine.request_id = RequestId(number)
            await requests.enter_async_context(goals_running(engine))
            reads = BytesWriter(f"client {number}")
            client = ClientConn(reads)
            client.options = each
            goal = BuildDerivationGoal(cast("GoalEngine", engine), SHARED, limits=rules.get(number, {}))
            await goal.subscribe(client)
            await goal.start()
            await goal.wait_until_it_reached_the_queue()
            asked.append((goal, reads))
        yield asked


def _running(scheduler: _QueueScheduler) -> QueuedBuild:
    [build] = [build for build in scheduler.queue.queue if not build.is_done]
    return build


async def _next_build(scheduler: _QueueScheduler, last: QueuedBuild) -> QueuedBuild:
    with anyio.fail_after(10):
        while not (waiting := [build for build in scheduler.queue.queue if not build.is_done]):
            await anyio.sleep(0.01)  # the queue sends no event for a new build
    assert waiting != [last]
    await anyio.wait_all_tasks_blocked()
    return _running(scheduler)


async def test_the_first_clients_timeout_ends_the_build_for_that_client_alone() -> None:
    """Each attempt runs with the options of one client, and ends its wait. nixidae/nixidae#2427."""
    scheduler = _QueueScheduler()
    short, longer, none = _options(timeout=5), _options(timeout=6), _options()
    async with _asking(scheduler, short, longer, none) as [(first, _), (second, reads), (third, _)]:
        build = _running(scheduler)
        assert build.holders == {RequestId(1), RequestId(2), RequestId(3)}
        await scheduler.queue.complete(build.build_id, LATE)
        assert (await first.result()).result.status == BuildResultStatus.TIMED_OUT

        build = await _next_build(scheduler, build)
        assert build.holders == {RequestId(2), RequestId(3)}
        assert build.options is longer
        assert BUILDS_AGAIN.encode() in reads.get_bytes()
        heard = [number for number, _ in cast("FakeEngine", second.engine).subscribed]
        assert heard[-1] == build.build_id, "the client does not get the log of the second build"
        left = [number for number, _ in cast("FakeEngine", second.engine).unsubscribed]
        assert build.build_id not in left, "the client hears nothing of the second build"
        later = BuildDerivationResponse(result=_ended("timed out after 6 seconds"))
        await scheduler.queue.complete(build.build_id, later)
        assert (await second.result()).result.status == BuildResultStatus.TIMED_OUT

        build = await _next_build(scheduler, build)
        assert build.holders == {RequestId(3)}
        assert build.options is none
        await scheduler.queue.complete(build.build_id, BUILT)
        assert (await third.result()).result.status == BuildResultStatus.BUILT


async def test_a_client_that_builds_again_did_not_give_up() -> None:
    """Without `keep-going` a failed build ends its request: the next builds of that request then never start."""
    scheduler = _QueueScheduler()
    async with _asking(scheduler, _options(timeout=5), _options()):
        build = _running(scheduler)
        await scheduler.queue.complete(build.build_id, LATE)
        assert scheduler.queue._given_up == {RequestId(1)}


async def test_a_second_attempt_keeps_the_limits_of_each_client(monkeypatch: pytest.MonkeyPatch) -> None:
    """The rule of the one that starts it is in the build, and a shorter limit still ends the wait of its client."""
    monkeypatch.setattr(build_derivation, "_RECHECK_S", 0.05)
    scheduler = _QueueScheduler()
    clients = _options(timeout=5), _options(), _options(timeout=8)
    rules = {2: {Limit.CORES: SetLimit(3, "/r.nix", RouteSource.HOST)}}
    async with _asking(scheduler, *clients, rules=rules) as [_, _, (third, _)]:
        build = _running(scheduler)
        await scheduler.queue.complete(build.build_id, LATE)
        build = await _next_build(scheduler, build)
        assert build.holders == {RequestId(2), RequestId(3)}
        assert build.options is not None
        assert build.options.build_cores == 3
        build.started_at = build.last_output_at = time.monotonic() - 10
        with anyio.fail_after(10):
            left = await third.result()
        assert left.result.error_msg == "timed out after 8 seconds"
        assert build.holders == {RequestId(2)}


async def test_a_client_that_comes_between_two_attempts_reads_the_second(monkeypatch: pytest.MonkeyPatch) -> None:
    scheduler = _QueueScheduler()
    late = ClientConn(BytesWriter("late"))
    queue_again = scheduler.build_derivation

    async with _asking(scheduler, _options(timeout=5), _options()) as [_, (second, _)]:

        async def after_it_came(*args: Any, **given: Any) -> object:
            await second.subscribe(late)
            return await queue_again(*args, **given)

        monkeypatch.setattr(scheduler, "build_derivation", after_it_came)
        build = _running(scheduler)
        await scheduler.queue.complete(build.build_id, LATE)
        build = await _next_build(scheduler, build)
        assert cast("FakeEngine", second.engine).subscribed.count((build.build_id, late)) == 1
