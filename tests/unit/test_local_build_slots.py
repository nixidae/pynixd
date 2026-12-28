"""`max-jobs` of the client limits the builds that pynixd runs itself.

`Worker::waitForBuildSlot` at `worker.cc:261` counts `getNrLocalBuilds()`
against `settings.maxBuildJobs`, and it starts no further local build until
one ends. A build on a backend costs no slot.

`_build_slots` of `goals/requests.py` limited the root goals of one request
already, and that is not the whole fan-out: a root goal realises the input
derivations of its derivation at the same time, and each one is a separate
build. `main:build` of the functional suite measured three builds together
under `-j1`. Issue nixidae/nixidae#235.
"""

from __future__ import annotations

from collections.abc import Awaitable
from typing import Any, cast

import anyio
import pytest

from nix_daemon_protocol.ids import LOCAL_STORE_ID, BuildId, RequestId, StoreId
from pynixd.answer import Answer
from pynixd.build_queue import BuildQueue, QueuedBuild
from pynixd.placement import local_slot_is_full
from pynixd.scheduler import Scheduler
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
from tests._conftest.client_options import set_options
from tests._conftest.placement import FakeStore as PlacedStore, FixedRanking, Spawned, fake_placer

_BUILDER = StoreId("builder1")


def _options(max_build_jobs: int) -> SetOptionsRequest:
    """A `SetOptions` request with every field, because no field has a default."""
    return set_options(max_build_jobs=max_build_jobs)


class FakeStore:
    def __init__(self, store_id: StoreId) -> None:
        self.store_id = store_id
        # `DaemonStore.in_flight` answers `pool.active_connections`, and a
        # busy store reports many. A number well above any build count, so a
        # test that confuses the two cannot pass by accident.
        self.in_flight = 9


class FakeBuild:
    def __init__(self, options: SetOptionsRequest | None) -> None:
        self.options = options
        self.build_id = "build-1"
        self.is_building = False
        self.is_done = False
        self.assigned_store_id: StoreId | None = None
        self.holders: set[RequestId] = set()
        # The count frees the slot of a build that waits on a nested one (nixidae/nixidae#1576).
        self.nested_in: set[BuildId] = set()


def _running_build(store_id: StoreId) -> FakeBuild:
    build = FakeBuild(None)
    build.is_building = True
    build.assigned_store_id = store_id
    return build


def _pending_build() -> FakeBuild:
    return FakeBuild(None)


@pytest.mark.anyio
async def test_a_standalone_build_takes_no_slot_of_another_connection() -> None:
    """**nixidae/nixidae#2376.** A `BuildDerivation` with no goal request is the only build of its connection.

    A delegating client sends `max-jobs = 1` with each one (`build-remote.cc:97`). Nix's worker for that
    connection runs no other build, so it starts. Counted against every local build, one build of another
    client held seven runner builds on dynhetz, and they ran one at a time.
    """
    queue = BuildQueue()
    await _local_build(queue, "1", RequestId(1), 1, running=True)
    await _local_build(queue, "2", RequestId(2), 4, running=True)
    standalone, _ = await queue.enqueue(_request("3"), options=_options(1), delegated=True)

    assert local_slot_is_full(queue, LOCAL_STORE_ID, queue.by_id[standalone]) is False


@pytest.mark.anyio
async def test_a_standalone_build_keeps_its_slot_when_a_goal_request_wants_it_too() -> None:
    """Deduplicated with a goal request whose one slot is taken, the build waited for that request's other build.
    Nix's worker for the standalone connection runs no other build, so it starts. nixidae/nixidae#2376."""
    queue = BuildQueue()
    await _local_build(queue, "1", RequestId(1), 1, running=True)
    shared = await _local_build(queue, "2", RequestId(1), 1, running=False)
    assert _waits(queue, shared) is True

    await queue.enqueue(_request("2"), options=_options(1), delegated=True)

    assert shared.standalone == 1
    assert _waits(queue, shared) is False


@pytest.mark.anyio
async def test_a_runner_build_starts_beside_the_build_of_another_client() -> None:
    """The pass of dynhetz on 2026-12-28 15:28: one local build of another client, room in the build limit."""
    queue = BuildQueue()
    await _local_build(queue, "1", RequestId(1), 64, running=True)
    standalone, _ = await queue.enqueue(_request("2"), options=_options(1), delegated=True)
    local = PlacedStore(LOCAL_STORE_ID)
    spawned = Spawned()

    await fake_placer(queue, FixedRanking.of(local), spawned, local=local).assign(
        [queue.by_id[standalone]], {LOCAL_STORE_ID: 1}
    )

    assert spawned.stores == [LOCAL_STORE_ID]


async def test_a_build_of_pynixd_itself_takes_no_limit() -> None:
    """No client asked for it, so no client named `max-jobs`."""
    build = QueuedBuild(BuildId(1), _request("1"), Answer(), options=None)
    assert local_slot_is_full(BuildQueue(), LOCAL_STORE_ID, build) is False


@pytest.mark.anyio
async def test_a_build_on_a_backend_costs_no_local_slot() -> None:
    """A build of the same request on a backend does not reach the local limit."""
    queue = BuildQueue()
    elsewhere = await _local_build(queue, "1", RequestId(1), 1, running=True)
    elsewhere.assigned_store_id = _BUILDER
    mine = await _local_build(queue, "2", RequestId(1), 1, running=False)

    assert _waits(queue, mine) is False


async def test_the_count_that_reaches_the_limit_is_the_count_of_builds() -> None:
    """`_filter_schedulable` counts builds, not the connections of `DaemonStore.in_flight`.

    One `QueryPathInfo` raises the connection count. Read as builds, a single
    query filled the one slot of `-j1`, every build waited for a slot, and no
    build ran to end and triggered the next pass: the `ca` suite took more
    than ten minutes instead of one. The build limit and the ranker read this
    count (nixidae/nixidae#1125).
    """
    pending = [
        _running_build(LOCAL_STORE_ID),
        _running_build(_BUILDER),
        _pending_build(),
    ]
    scheduler: Any = type(
        "S", (), {"stores": {LOCAL_STORE_ID: FakeStore(LOCAL_STORE_ID), _BUILDER: FakeStore(_BUILDER)}}
    )()

    _schedulable, running_builds = Scheduler._filter_schedulable(  # noqa: SLF001 -- the count is the unit under test
        scheduler,
        cast("list[QueuedBuild]", pending),
    )

    # The fake stores report 9 connections each; only the builds count.
    assert running_builds == {LOCAL_STORE_ID: 1, _BUILDER: 1}


# ── Each client counts its own builds. Issue #89 ──────────────────────────


async def _local_build(queue: BuildQueue, name: str, request: RequestId, jobs: int, *, running: bool) -> QueuedBuild:
    build_id, _ = await queue.enqueue(
        _request(name), from_goal_path=True, goal_request_id=request, options=_options(jobs)
    )
    build = queue.by_id[build_id]
    if running:
        build.assigned_store_id = LOCAL_STORE_ID
        build.worker = anyio.CancelScope()
    return build


def _waits(queue: BuildQueue, build: QueuedBuild) -> bool:
    return local_slot_is_full(queue, LOCAL_STORE_ID, build)


@pytest.mark.anyio
async def test_another_clients_builds_take_none_of_my_slots() -> None:
    """**#89.** Nix counts the builds of one connection: `Worker::waitForBuildSlot`
    at `worker.cc:261` reads the worker's own `getNrLocalBuilds()`, and each
    client has a worker of its own.

    Two test builds of other clients held both local slots for 58 hours on
    dynhetz, and an `ekn render` with `-j2` that had nothing running waited
    behind them the whole time.
    """
    queue = BuildQueue()
    await _local_build(queue, "1", RequestId(1), 2, running=True)
    await _local_build(queue, "2", RequestId(2), 2, running=True)
    mine = await _local_build(queue, "3", RequestId(3), 2, running=False)

    assert _waits(queue, mine) is False


@pytest.mark.anyio
async def test_my_own_running_build_still_fills_my_one_slot() -> None:
    """The control for the test above: the limit still holds for its owner."""
    queue = BuildQueue()
    await _local_build(queue, "1", RequestId(1), 1, running=True)
    second = await _local_build(queue, "2", RequestId(1), 1, running=False)

    assert _waits(queue, second) is True


@pytest.mark.anyio
async def test_zero_jobs_still_leaves_one_slot() -> None:
    """`max-jobs = 0` sends every build to a builder in Nix; pynixd places it, so the request keeps one local slot,
    and only one: its second build waits for the first."""
    queue = BuildQueue()
    first = await _local_build(queue, "1", RequestId(1), 0, running=False)
    assert _waits(queue, first) is False

    first.assigned_store_id = LOCAL_STORE_ID
    first.worker = anyio.CancelScope()
    second = await _local_build(queue, "2", RequestId(1), 0, running=False)
    assert _waits(queue, second) is True


@pytest.mark.anyio
async def test_a_shared_build_starts_when_any_client_wanting_it_has_a_slot() -> None:
    """Two Nix workers would both try it, and the one with a slot starts it."""
    queue = BuildQueue()
    await _local_build(queue, "1", RequestId(1), 1, running=True)
    shared = await _local_build(queue, "2", RequestId(1), 1, running=False)
    assert _waits(queue, shared) is True

    await queue.enqueue(_request("2"), from_goal_path=True, goal_request_id=RequestId(2), options=_options(2))

    assert _waits(queue, shared) is False


# ── A build that no live request wants takes no slot. Issue nixidae/nixidae#325 ─────


def _assign(queue: BuildQueue, pending: QueuedBuild, spawned: Spawned) -> Awaitable[list[QueuedBuild]]:
    """One pass over *pending*, with the local store ranked alone (nixidae/nixidae#1001).

    Every other check of the placer passes: no cost, room on every store. So a
    build that is not assigned was stopped by the rule under test and by nothing else.
    """
    local = PlacedStore(LOCAL_STORE_ID)
    return fake_placer(queue, FixedRanking.of(local), spawned, local=local).assign([pending], {})


def _request(name: str) -> BuildDerivationRequest:
    return BuildDerivationRequest(
        drv_path=StorePath(path=f"/nix/store/0000000000000000000000000000000{name}-{name}.drv"),
        derivation=BasicDerivation(platform="x86_64-linux", builder=""),
        build_mode=BuildMode.NORMAL,
    )


async def _queue_with_a_failed_first_build(*, keep_going: bool) -> tuple[BuildQueue, QueuedBuild]:
    """x1 fails; the answer is the still-pending x2 of the same request."""
    queue = BuildQueue()
    request = RequestId(1)
    options = _options(1)
    options.keep_going = keep_going
    first, _ = await queue.enqueue(_request("1"), from_goal_path=True, goal_request_id=request, options=options)
    second, _ = await queue.enqueue(_request("2"), from_goal_path=True, goal_request_id=request, options=options)
    await queue.complete(
        first,
        BuildDerivationResponse(result=BuildResult(status=BuildResultStatus.PERMANENT_FAILURE)),
    )
    return queue, queue.by_id[second]


@pytest.mark.anyio
async def test_the_slot_a_failure_frees_does_not_go_to_the_same_request() -> None:
    """**This test stands for `build.sh:167` and `build.sh:176`.**

    `nix build -f fod-failing.nix -j1 -L` builds four fixed-output derivations
    that all give the wrong hash, and asserts one `error:` line naming x1. The
    scheduling pass that hands out the freed slot runs from the completion of
    x1, so without this rule x2 takes it. Issue nixidae/nixidae#325.
    """
    queue, pending = await _queue_with_a_failed_first_build(keep_going=False)
    spawned = Spawned()

    waiting = await _assign(queue, pending, spawned)

    assert spawned.stores == []
    assert not pending.is_building
    assert waiting == []
    # **And it is answered, not left pending.** A goal of the same request can
    # still be awaiting this future -- an input of a root that has not
    # answered -- and that root is what releases the build. Leaving it pending
    # deadlocks, and `main:build` measured that: build 12 of
    # `nix build -f fod-failing.nix -L x4` was skipped, never cancelled and
    # never completed, and the test hit its 300 s cap. Issue nixidae/nixidae#325.
    assert pending.is_done
    # **And it says nothing to the client.** Nix reports nothing for the
    # waitees that `Goal::amDone` drops, and `build.sh:167` counts the
    # `error:` lines of the run. A reason here made that count three where
    # the test asserts one. `_cancel_locked` keeps the reason in the log.
    assert not pending.answer.result().result.error_msg


@pytest.mark.anyio
async def test_keep_going_still_gives_the_slot_to_the_next_build() -> None:
    """`build.sh:180` asks for exactly this, and `build.sh:183` counts four errors."""
    queue, pending = await _queue_with_a_failed_first_build(keep_going=True)

    spawned = Spawned()

    await _assign(queue, pending, spawned)

    assert spawned.stores == [LOCAL_STORE_ID]
    assert pending.is_building
