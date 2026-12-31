"""A drained store is waited on until its last build ends and its last connection goes back, or until the timeout."""

from __future__ import annotations

import functools
import math
from typing import TYPE_CHECKING

import anyio
import pytest
import structlog

from nix_daemon_protocol.ids import LOCAL_STORE_ID, RequestId, StoreId
from pynixd.config import PynixdSettings
from pynixd.context import PynixdContext
from pynixd.scheduler import Scheduler
from tests.functional.mock_store import MockStore
from tests.unit.test_local_build_slots import _options, _request

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from anyio.abc import TaskStatus

    from pynixd.store import Store


def _scheduler(store: MockStore) -> Scheduler:
    local = MockStore(LOCAL_STORE_ID, feature_matrix={"x86_64-linux": set()})
    stores: dict[StoreId, Store] = {LOCAL_STORE_ID: local, StoreId(store.store_id): store}
    return Scheduler(PynixdContext(settings=PynixdSettings(), _stores=stores))


def _timeouts(logs: Sequence[Mapping[str, object]]) -> list[Mapping[str, object]]:
    return [entry for entry in logs if entry["event"] == "drain_timeout_reached"]


async def test_an_idle_store_drains_at_once_even_with_no_timeout() -> None:
    store = MockStore("drain-idle", feature_matrix={"x86_64-linux": set()})
    with structlog.testing.capture_logs() as logs:
        await _scheduler(store).drain_store(store.store_id, drain_timeout=0)
    assert _timeouts(logs) == []


async def test_a_drain_ends_when_the_last_connection_goes_back() -> None:
    store = MockStore("drain-busy", feature_matrix={"x86_64-linux": set()})
    scheduler = _scheduler(store)
    held = anyio.Event()
    release = anyio.Event()
    drained_at: list[float] = []

    async def build() -> None:
        async with store.build_conn():
            held.set()
            await release.wait()

    async def drain() -> None:
        await scheduler.drain_store(store.store_id, drain_timeout=10)
        drained_at.append(anyio.current_time())

    with structlog.testing.capture_logs() as logs, anyio.fail_after(5):
        async with anyio.create_task_group() as tg:
            tg.start_soon(build)
            await held.wait()
            tg.start_soon(drain)
            await anyio.sleep(0.05)
            assert drained_at == [], "the drain ended with a connection out"
            released_at = anyio.current_time()
            release.set()

    assert drained_at[0] - released_at < 0.5
    assert _timeouts(logs) == []


async def test_a_drain_waits_for_a_build_between_two_connections() -> None:
    """A build whose builder is done holds no connection until the pull of its outputs opens one."""
    store = MockStore("drain-between", feature_matrix={"x86_64-linux": set()})
    scheduler = _scheduler(store)
    build_id, _ = await scheduler.queue.enqueue(
        _request("0"), from_goal_path=True, goal_request_id=RequestId(7), options=_options(1)
    )
    build = scheduler.queue.by_id[build_id]
    build.assigned_store_id = StoreId(store.store_id)
    worker = build.worker = anyio.CancelScope()
    drained = anyio.Event()

    async def drain() -> None:
        await scheduler.drain_store(store.store_id, drain_timeout=10)
        drained.set()

    with anyio.fail_after(5):
        async with anyio.create_task_group() as tg:
            tg.start_soon(drain)
            await anyio.wait_all_tasks_blocked()
            assert not drained.is_set(), "the drain ended with a build that had not copied its outputs"
            assert not worker.cancel_called
            build.worker_ended(worker)
            await drained.wait()


@pytest.mark.parametrize("only_sends", [False, True])
async def test_the_end_of_a_machine_cuts_a_build_and_not_the_way_of_its_outputs(only_sends: bool) -> None:
    """``docs/design/end-notice.md``: a build that ran to its end is not built again because its outputs are on their way."""
    store = MockStore("drain-notice", feature_matrix={"x86_64-linux": set()})
    scheduler = _scheduler(store)
    build_id, _ = await scheduler.queue.enqueue(
        _request("0"), from_goal_path=True, goal_request_id=RequestId(7), options=_options(1)
    )
    build = scheduler.queue.by_id[build_id]
    build.assigned_store_id = StoreId(store.store_id)
    worker = build.worker = anyio.CancelScope()
    if only_sends:
        build.note_that_it_only_sends()
    until = anyio.CancelScope(deadline=math.inf)

    with anyio.fail_after(5):
        async with anyio.create_task_group() as tg:
            tg.start_soon(functools.partial(scheduler.drain_store, store.store_id, until=until))
            await anyio.wait_all_tasks_blocked()
            assert not worker.cancel_called
            until.deadline = anyio.current_time()

    assert worker.cancel_called is not only_sends
    assert build.is_building is only_sends
    assert build.retries == (0 if only_sends else 1)


async def test_a_new_attempt_of_a_build_does_not_only_send() -> None:
    queue = _scheduler(MockStore("again")).queue
    build_id, _ = await queue.enqueue(
        _request("0"), from_goal_path=True, goal_request_id=RequestId(7), options=_options(1)
    )
    build = queue.by_id[build_id]
    assert not build.only_sends, "no worker has it"
    build.worker = anyio.CancelScope()
    build.note_that_it_only_sends()
    build.reset_for_disruption()
    assert not build.only_sends
    build.worker = anyio.CancelScope()
    assert not build.only_sends


async def test_a_drain_past_its_timeout_says_so() -> None:
    store = MockStore("drain-stuck", feature_matrix={"x86_64-linux": set()})
    release = anyio.Event()
    with structlog.testing.capture_logs() as logs, anyio.fail_after(5):
        async with anyio.create_task_group() as tg:

            async def build(*, task_status: TaskStatus[None] = anyio.TASK_STATUS_IGNORED) -> None:
                async with store.build_conn():
                    task_status.started()
                    await release.wait()

            await tg.start(build)
            await _scheduler(store).drain_store(store.store_id, drain_timeout=0.05)
            release.set()

    [timeout] = _timeouts(logs)
    assert timeout["in_flight"] == 1
