"""What a draining process does when its builds do not reach the successor (docs/design/handover-queue.md, "A hand-off that
does not work"). Three old processes on dynhetz kept builds for up to 146 minutes. nixidae/nixidae#2379."""

from __future__ import annotations

import contextlib
from typing import TYPE_CHECKING

import anyio
import pytest

from nix_daemon_protocol.ids import LOCAL_STORE_ID, StoreId
from pynixd import instance
from pynixd.builders import Builder
from pynixd.config import LocalSocketStoreSpec, PynixdSettings, SuccessorStoreSpec
from pynixd.context import PynixdContext
from pynixd.exceptions import StoreUnreachable
from pynixd.instance import Server
from pynixd.placement import StartFailure
from pynixd.scheduler import Scheduler
from pynixd.store.successor import SuccessorStore
from tests._conftest.execution import queued
from tests.functional.mock_store import MockStore

if TYPE_CHECKING:
    from collections.abc import AsyncIterator
    from pathlib import Path


def _server(tmp_path: Path) -> Server:
    spec = LocalSocketStoreSpec(managed=False)
    server = Server(settings=PynixdSettings(unix_path=tmp_path / "socket", stores={"local": spec}))
    if server.ctx.scheduler is None:
        server.ctx.scheduler = Scheduler(server.ctx)
    return server


def _scheduler() -> Scheduler:
    local = MockStore(LOCAL_STORE_ID, feature_matrix={"x86_64-linux": set()})
    return Scheduler(PynixdContext(settings=PynixdSettings(), _stores={LOCAL_STORE_ID: local}))


@contextlib.asynccontextmanager
async def _loop_of(scheduler: Scheduler) -> AsyncIterator[None]:
    async with anyio.create_task_group() as tg:
        tg.start_soon(scheduler.start)
        yield
        tg.cancel_scope.cancel()


async def test_a_scheduler_that_runs_ends_a_pass() -> None:
    scheduler = _scheduler()
    async with _loop_of(scheduler):
        assert await scheduler.ends_a_pass(10)
    assert not scheduler.pass_listeners


async def test_a_scheduler_that_waits_for_its_stores_ends_none() -> None:
    """The three processes of 2026-12-28: the loop waited for the start of a Mac builder that never ended."""
    scheduler = _scheduler()
    scheduler.stores_opened = anyio.Event()
    async with _loop_of(scheduler):
        assert not await scheduler.ends_a_pass(0.1)
        scheduler.stores_opened.set()
        assert await scheduler.ends_a_pass(10)


async def test_a_drain_does_not_wait_for_stores_that_still_start(tmp_path: Path) -> None:
    server = _server(tmp_path)
    assert server.ctx.scheduler is not None
    opened = server.ctx.scheduler.stores_opened = anyio.Event()
    async with server._background.running(), server._singleton_loops.running():
        await server.drain()
        assert opened.is_set()


async def test_a_drain_ends_the_waits_for_a_restart_that_never_comes(tmp_path: Path) -> None:
    """A drain stops the restart loops, so an attempt after a build's deadline never came, and the build waited on."""
    server = _server(tmp_path)
    mac = StoreId("mac")
    server.ctx.failed_starts[mac] = StartFailure(
        MockStore("mac", feature_matrix={"aarch64-darwin": set()}), "ConnectionLost", unreachable=True, attempted_at=1.0
    )
    async with server._background.running(), server._singleton_loops.running():
        await server.drain()
        assert server.ctx.failed_starts[mac].attempted_at > 1e12


async def test_the_clients_hear_of_a_scheduler_that_is_stuck(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(instance, "HAND_OFF_LIMIT", 0.1)
    monkeypatch.setattr(instance, "HAND_OFF_CHECK", 0.05)
    server = _server(tmp_path)
    assert server.ctx.scheduler is not None
    build = await queued(server.ctx.scheduler.queue)
    async with server._background.running():
        server._spawn(server._tell_stuck_builds)
        with anyio.fail_after(10):
            while build.told_wait is None:  # noqa: ASYNC110 -- the build has no event for its clients' lines
                await anyio.sleep(0.02)
    assert "run it again" in build.told_wait
    assert not build.is_done


async def test_the_hand_off_is_tried_again_until_the_successor_answers(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(instance, "HAND_OFF_BACKOFF", (0.01, 0.02))
    server = _server(tmp_path)
    scheduler = server.ctx.scheduler
    assert scheduler is not None
    tries = 0
    handed = anyio.Event()

    async def start(self: SuccessorStore, sync_paths: bool = True) -> None:
        nonlocal tries
        del self, sync_paths
        tries += 1
        if tries < 3:
            raise StoreUnreachable("ConnectionRefusedError")

    hand_off_to = scheduler.hand_off_to

    async def noted(store: SuccessorStore, builds_into: MockStore) -> Builder:
        target = await hand_off_to(store, builds_into)
        handed.set()
        return target

    monkeypatch.setattr(SuccessorStore, "start", start)
    monkeypatch.setattr(scheduler, "hand_off_to", noted)
    async with server._background.running():
        server._spawn(server._hand_off_to_successor)
        with anyio.fail_after(10):
            await handed.wait()
        assert tries == 3
        assert scheduler.handoff is not None


async def test_a_system_the_successor_names_later_takes_the_build_that_waits_for_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The successor's Mac started after the last connection, so no connection had named its system."""
    monkeypatch.setattr(instance, "HAND_OFF_CHECK", 0.02)
    server = _server(tmp_path)
    scheduler = server.ctx.scheduler
    assert scheduler is not None
    await queued(scheduler.queue, platform="aarch64-darwin")
    asked = 0

    async def start(self: SuccessorStore, sync_paths: bool = True) -> None:
        del sync_paths
        self.feature_matrix = {"x86_64-linux": set()}

    class Answered:
        features = frozenset({"feature_matrix:x86_64-linux", "feature_matrix:aarch64-darwin"})
        version = nix_version = None
        closed = False

        async def close(self) -> None:
            self.closed = True

    conn = Answered()

    async def create_conn(self: SuccessorStore) -> Answered:
        nonlocal asked
        del self
        asked += 1
        if asked == 1:
            raise StoreUnreachable("busy")
        return conn

    monkeypatch.setattr(SuccessorStore, "start", start)
    monkeypatch.setattr(SuccessorStore, "create_conn", create_conn)
    async with server._background.running():
        server._spawn(server._hand_off_to_successor)
        with anyio.fail_after(10):
            while asked < 2:  # noqa: ASYNC110 -- the hand-off tells nobody that it asked
                await anyio.sleep(0.01)
        await anyio.sleep(0.2)
        assert not scheduler.handoff_misses_a_build()
        assert asked == 2, "asked again with no build that needs it"
    assert conn.closed


async def test_a_build_that_failed_on_the_successor_asks_it_nothing(tmp_path: Path) -> None:
    scheduler = _server(tmp_path).ctx.scheduler
    assert scheduler is not None
    store = SuccessorStore(SuccessorStoreSpec(store_id=StoreId("handover-successor"), socket_path=tmp_path / "socket"))
    await scheduler.hand_off_to(store, scheduler.local_store)
    build = await queued(scheduler.queue, platform="aarch64-darwin")
    assert scheduler.handoff_misses_a_build()
    build.store_failures[store.store_id] = 1
    assert not scheduler.handoff_misses_a_build()


async def test_a_start_that_fails_during_the_drain_is_not_waited_for(tmp_path: Path) -> None:
    server = _server(tmp_path)
    server.draining = True
    mac = MockStore("mac", feature_matrix={"aarch64-darwin": set()})

    async def refused(sync_paths: bool = True) -> None:
        del sync_paths
        raise ConnectionRefusedError

    mac.start = refused  # type: ignore[method-assign]  # the start is what fails
    async with server._background.running():
        assert not await server.add_store(mac, False, None, 10)
    assert server.ctx.failed_starts[StoreId("mac")].attempted_at > 1e12


async def test_a_line_that_cannot_be_written_does_not_end_the_process(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(instance, "HAND_OFF_LIMIT", 0.01)
    monkeypatch.setattr(instance, "HAND_OFF_CHECK", 0.01)
    server = _server(tmp_path)
    scheduler = server.ctx.scheduler
    assert scheduler is not None
    await queued(scheduler.queue)
    told = 0
    twice = anyio.Event()

    async def full(reason: str) -> None:
        nonlocal told
        del reason
        told += 1
        if told == 2:
            twice.set()
        raise OSError(28, "No space left on device")

    monkeypatch.setattr(scheduler, "tell_waiting", full)
    async with server._background.running():
        server._spawn(server._tell_stuck_builds)
        with anyio.fail_after(10):
            await twice.wait()
