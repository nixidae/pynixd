"""A background loop that dies says so at once.

The daemon's GC loop, liveness watch and loop-lag monitor run in the
server's background task group: one that raises is logged when it happens
and leaves `async with Server(...)`. A store's loops run in that store's
group: one that raises closes that store, and the server serves on.
nixidae/nixidae#1143.
"""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any, Self, cast

import anyio
import pytest
import structlog.testing

from nix_daemon_protocol.ids import StoreId
from pynixd import Server, instance, store_start
from pynixd.cold_tier import ColdUploader, LossWatch
from pynixd.config import LocalSocketStoreSpec, StoreSpecBase
from pynixd.serde import BasicDerivation, BuildDerivationRequest, BuildMode
from pynixd_store.store_path import StorePath
from tests.functional.mock_store import MockStore

_DARWIN_DRV = StorePath("/nix/store/00000000000000000000000000000002-darwin.drv")


async def _fails() -> None:
    raise RuntimeError("boom")


async def _waits() -> None:
    await anyio.sleep(3600)


def _server() -> Server:
    return Server(
        stores={StoreId("local"): MockStore("local", feature_matrix={"x86_64-linux": set()})},
        ssh_port=None,
        unix_path=None,
        stall_traceback_seconds=0,
    )


class _RefusesStart(MockStore):
    async def __aenter__(self) -> Self:
        raise RuntimeError("managed nix daemon exited")


@pytest.mark.anyio
async def test_a_store_that_fails_to_start_leaves_the_stores() -> None:
    """Left in the stores, it was priced and sent builds that failed on its unopened task group. nixidae/nixidae#1572."""
    broken = _RefusesStart("broken", feature_matrix={"x86_64-linux": {"pod"}})
    server = Server(
        stores={
            StoreId("local"): MockStore("local", feature_matrix={"x86_64-linux": set()}),
            StoreId("broken"): broken,
        },
        ssh_port=None,
        unix_path=None,
        stall_traceback_seconds=0,
    )
    async with server:
        await server._stores_opened()
        assert StoreId("broken") not in server.ctx.stores
        # Its construction mark goes with the start: left, it read as starting for ever. nixidae/nixidae#2377.
        assert StoreId("broken") not in server.ctx.starting
        assert server.scheduler is not None
        assert StoreId("broken") not in server.scheduler.stores
        failure = server.scheduler.placer.start_failures()[StoreId("broken")]
        assert "managed nix daemon exited" in failure.error


_STARTS: list[bool] = []
"""Whether each start of `_Flaky` succeeds, in order. A module list, because a spec field is a copy."""


class _Flaky(MockStore):
    """Starts as `_STARTS` says; a fresh one comes from its spec, as a configured store's does."""

    def __init__(self) -> None:
        super().__init__("flaky", feature_matrix={"x86_64-linux": set()})
        self.spec = _FlakySpec(store_id=StoreId("flaky"))

    async def __aenter__(self) -> Self:
        if not _STARTS.pop(0):
            raise OSError(-3, "Temporary failure in name resolution")
        return await super().__aenter__()


class _FlakySpec(StoreSpecBase):
    def to_store(self, store_id: str) -> _Flaky:
        del store_id
        return _Flaky()


@pytest.mark.anyio
async def test_a_configured_store_whose_start_fails_starts_again(monkeypatch: pytest.MonkeyPatch) -> None:
    """A builder whose first start met no network stayed out until pynixd restarted. nixidae/nixidae#1789."""
    monkeypatch.setattr(instance, "STORE_START_BACKOFF", (0.01, 0.02))
    _STARTS[:] = [False, False, True]
    server = Server(
        stores={
            StoreId("local"): MockStore("local", feature_matrix={"x86_64-linux": set()}),
            StoreId("flaky"): _Flaky(),
        },
        ssh_port=None,
        unix_path=None,
        stall_traceback_seconds=0,
    )
    with structlog.testing.capture_logs() as logs:
        async with server:
            await server._stores_opened()
            assert server.scheduler is not None
            with anyio.fail_after(5):
                while StoreId("flaky") not in server.scheduler.stores:  # noqa: ASYNC110 -- no event says a store came
                    await anyio.sleep(0.01)
            assert StoreId("flaky") not in server.scheduler.placer.start_failures()
    failed = [entry for entry in logs if entry["event"] == "store_start_failed"]
    assert [entry["exc_info"] for entry in failed] == [True, False]


class _Silent(MockStore):
    """A builder that takes the connection and says nothing, until *answers* is set: dynhetz, 2026-12-28."""

    def __init__(self, answers: anyio.Event) -> None:
        super().__init__("silent", feature_matrix={"aarch64-darwin": set()})
        self.answers = answers

    async def __aenter__(self) -> Self:
        await self.answers.wait()
        return await super().__aenter__()


@pytest.mark.anyio
async def test_a_store_that_never_starts_does_not_hold_the_others(monkeypatch: pytest.MonkeyPatch) -> None:
    """Every cache question waits for the store set to open. A builder whose start never ended held it for good, and
    no cache was asked for 20 minutes. At the limit the set opens without it, and it joins when it starts.
    nixidae/nixidae#2377.
    """
    monkeypatch.setattr(instance, "STORES_OPEN_LIMIT", 0.05)
    answers = anyio.Event()
    server = Server(
        stores={
            StoreId("local"): MockStore("local", feature_matrix={"x86_64-linux": set()}),
            StoreId("cache"): MockStore("cache", feature_matrix={"x86_64-linux": set()}),
            StoreId("silent"): _Silent(answers),
        },
        ssh_port=None,
        unix_path=None,
        stall_traceback_seconds=0,
    )
    with structlog.testing.capture_logs() as logs:
        async with server:
            with anyio.fail_after(5):
                await server._stores_opened()
            assert server.scheduler is not None
            assert StoreId("cache") in server.scheduler.stores
            assert set(server.ctx.starting) == {StoreId("silent")}
            answers.set()
            with anyio.fail_after(5):
                while StoreId("silent") in server.ctx.starting:  # noqa: ASYNC110 -- no event says a start ended
                    await anyio.sleep(0.01)
            assert StoreId("silent") in server.scheduler.stores
            assert StoreId("silent") not in server.ctx.failed_starts
    assert [entry["stores"] for entry in logs if entry["event"] == "stores_opened_without"] == [["silent"]]


@pytest.mark.anyio
async def test_a_build_waits_for_a_configured_store_that_still_starts(monkeypatch: pytest.MonkeyPatch) -> None:
    """A configured store sat in the stores from construction. Once the set opened without it, placement sent it a
    build that only it could take, to a store that had not started. A store that still starts is no candidate: the
    build waits for it, as for a store whose start failed for want of a connection, and goes to it when it starts.
    nixidae/nixidae#2377.
    """
    monkeypatch.setattr(instance, "STORES_OPEN_LIMIT", 0.05)
    answers = anyio.Event()
    silent = _Silent(answers)
    silent.block_build(_DARWIN_DRV)
    server = Server(
        stores={
            StoreId("local"): MockStore("local", feature_matrix={"x86_64-linux": set()}),
            StoreId("silent"): silent,
        },
        ssh_port=None,
        unix_path=None,
        stall_traceback_seconds=0,
    )
    async with server:
        with anyio.fail_after(5):
            await server._stores_opened()
        scheduler = server.scheduler
        assert scheduler is not None
        build_id, answer = await scheduler.queue.enqueue(
            BuildDerivationRequest(
                drv_path=_DARWIN_DRV,
                derivation=BasicDerivation(platform="aarch64-darwin", builder="/bin/sh"),
                build_mode=BuildMode.NORMAL,
            )
        )
        build = scheduler.queue.by_id[build_id]
        scheduler.trigger()
        await anyio.wait_all_tasks_blocked()
        assert build.assigned_store_id is None
        assert build.is_pending
        assert not answer.done()
        assert server.ctx.stores[StoreId("silent")] is silent
        assert StoreId("silent") not in scheduler.stores
        waits = scheduler.placer.start_failures()[StoreId("silent")]
        assert (waits.unreachable, waits.starting) == (True, True)
        assert waits.error.startswith("is starting since ")

        answers.set()
        with anyio.fail_after(5):
            while build.assigned_store_id is None:  # noqa: ASYNC110 -- no event says a build was placed
                await anyio.sleep(0.01)
        assert build.assigned_store_id == StoreId("silent")
        assert StoreId("silent") not in scheduler.placer.start_failures()
        silent.unblock_build(_DARWIN_DRV)


@pytest.mark.anyio
async def test_a_store_that_dials_under_a_starting_id_does_not_start_it(monkeypatch: pytest.MonkeyPatch) -> None:
    """A reverse builder that dials under the id of a configured store that still starts took its mark, and the
    configured store read as started: placement sent it builds (nixidae/nixidae#1572). The id stays the configured
    store's, and the newcomer is refused. nixidae/nixidae#2377."""
    monkeypatch.setattr(instance, "STORES_OPEN_LIMIT", 0.05)
    answers = anyio.Event()
    silent = _Silent(answers)
    server = Server(
        stores={
            StoreId("local"): MockStore("local", feature_matrix={"x86_64-linux": set()}),
            StoreId("silent"): silent,
        },
        ssh_port=None,
        unix_path=None,
        stall_traceback_seconds=0,
    )
    async with server:
        await server._stores_opened()
        assert server.scheduler is not None
        assert not await server.add_store(MockStore("silent", feature_matrix={"aarch64-darwin": set()}), True)
        assert not server.ctx.started(silent)
        assert StoreId("silent") not in server.scheduler.stores
        answers.set()


@pytest.mark.parametrize("fails", [False, True])
@pytest.mark.anyio
async def test_the_cold_tier_waits_for_its_store_to_start(monkeypatch: pytest.MonkeyPatch, fails: bool) -> None:
    """The open limit can pass while the cold store starts, and its bucket refuses every call until it has started:
    the uploader raised, and a singleton loop that raises ends the daemon. A cold store whose start failed serves
    nothing, and the log sweep would delete each log with no copy. nixidae/nixidae#2377."""
    monkeypatch.setattr(instance, "STORES_OPEN_LIMIT", 0.05)
    # `_RefusesStart` has no spec to start again from: the restart stays out of the test.
    monkeypatch.setattr(instance, "STORE_START_BACKOFF", (3600.0, 3600.0))
    answers = anyio.Event()
    cold = _RefusesStart("cold") if fails else _Silent(answers)
    server = Server(
        stores={StoreId("local"): MockStore("local", feature_matrix={"x86_64-linux": set()}), cold.store_id: cold},
        ssh_port=None,
        unix_path=None,
        stall_traceback_seconds=0,
    )
    tier = cast("Any", SimpleNamespace(cold=cold))
    serves: list[bool] = []

    async def ask() -> None:
        serves.append(await server._cold_store_started(tier))

    async with server, anyio.create_task_group() as tg:
        tg.start_soon(ask)
        await server._stores_opened()
        await anyio.wait_all_tasks_blocked()
        if not fails:
            assert serves == [], "the cold tier went on before its store started"
            answers.set()
    assert serves == [not fails]


@pytest.mark.anyio
async def test_a_cold_store_that_failed_its_start_holds_no_collection(monkeypatch: pytest.MonkeyPatch) -> None:
    """Its uploader never runs, and a drive to the target waited for an upload with no end."""
    monkeypatch.setattr(instance, "STORE_START_BACKOFF", (3600.0, 3600.0))
    cold = _RefusesStart("cold")
    server = Server(
        stores={StoreId("local"): MockStore("local", feature_matrix={"x86_64-linux": set()}), cold.store_id: cold},
        ssh_port=None,
        unix_path=None,
        stall_traceback_seconds=0,
    )
    uploader = ColdUploader(cast("Any", SimpleNamespace(cold=cold)), workers=1, poll=3600)
    with anyio.fail_after(5):
        async with server, anyio.create_task_group() as tg:
            tg.start_soon(uploader.progress)
            await anyio.wait_all_tasks_blocked()
            await server._run_cold_tier(LossWatch(uploader.tier, uploader))
    assert uploader.stopped


@pytest.mark.parametrize("draining", [True, False])
@pytest.mark.anyio
async def test_a_draining_process_starts_no_restart_loop(monkeypatch: pytest.MonkeyPatch, draining: bool) -> None:
    """A drain has cancelled the singleton loops already, so a loop spawned after it ran until the process ended. The
    successor opens its own stores. The control starts the store again. nixidae/nixidae#2377."""
    monkeypatch.setattr(instance, "STORE_START_BACKOFF", (0.01, 0.02))
    _STARTS[:] = [False, True]
    server = Server(
        stores={
            StoreId("local"): MockStore("local", feature_matrix={"x86_64-linux": set()}),
            StoreId("flaky"): _Flaky(),
        },
        ssh_port=None,
        unix_path=None,
        stall_traceback_seconds=0,
    )
    server.draining = draining
    async with server:
        await server._stores_opened()
        assert server.scheduler is not None
        with anyio.move_on_after(1):
            while StoreId("flaky") not in server.scheduler.stores:  # noqa: ASYNC110 -- no event says a store came
                await anyio.sleep(0.01)
        assert (StoreId("flaky") in server.scheduler.stores) is not draining
        assert ([True] if draining else []) == _STARTS


def test_an_engine_store_does_not_dial() -> None:
    """Its start migrates its database: seconds on dynhetz, 31 s for a VACUUM alone, unknown on PostgreSQL. A limit
    would cut it, and each restart would cut it again. nixidae/nixidae#2377."""
    spec = LocalSocketStoreSpec.model_validate({"store_id": "cell", "managed": True})
    assert not store_start.dials(spec.to_store("cell"))
    assert store_start.dials(MockStore("builder"))


@pytest.mark.anyio
async def test_a_start_that_does_not_dial_outlasts_the_limit(monkeypatch: pytest.MonkeyPatch) -> None:
    """A store whose start migrates its database takes as long as the migration does. nixidae/nixidae#2377."""
    monkeypatch.setattr(store_start, "STORE_START_LIMIT", 0.05)
    monkeypatch.setattr(store_start, "dials", lambda store: store.store_id != StoreId("silent"))
    answers = anyio.Event()
    server = Server(
        stores={
            StoreId("local"): MockStore("local", feature_matrix={"x86_64-linux": set()}),
            StoreId("silent"): _Silent(answers),
        },
        ssh_port=None,
        unix_path=None,
        stall_traceback_seconds=0,
    )
    with structlog.testing.capture_logs() as logs:
        async with server:
            await anyio.sleep(0.2)  # four times the limit: the start must still run
            assert StoreId("silent") in server.ctx.starting
            answers.set()
            with anyio.fail_after(5):
                while StoreId("silent") in server.ctx.starting:  # noqa: ASYNC110 -- no event says a start ended
                    await anyio.sleep(0.01)
            assert server.scheduler is not None
            assert StoreId("silent") in server.scheduler.stores
    assert not [entry for entry in logs if entry["event"] == "store_start_failed"]


_SILENT_STARTS: list[bool] = []
"""Whether each start of `_SilentOnce` answers, in order."""


class _SilentOnce(MockStore):
    """Logs in and never answers its command on a start that `_SILENT_STARTS` says so; a fresh one comes from its spec."""

    def __init__(self) -> None:
        super().__init__("silent", feature_matrix={"aarch64-darwin": set()})
        self.spec = _SilentOnceSpec(store_id=StoreId("silent"))

    async def __aenter__(self) -> Self:
        if not _SILENT_STARTS.pop(0):
            await anyio.sleep_forever()
        return await super().__aenter__()


class _SilentOnceSpec(StoreSpecBase):
    def to_store(self, store_id: str) -> _SilentOnce:
        del store_id
        return _SilentOnce()


@pytest.mark.anyio
async def test_a_start_that_never_ends_fails_and_starts_again(monkeypatch: pytest.MonkeyPatch) -> None:
    """A builder that logged in and never answered its command held its start for good, so it never started again.
    nixidae/nixidae#2377."""
    monkeypatch.setattr(store_start, "STORE_START_LIMIT", 0.05)
    monkeypatch.setattr(instance, "STORE_START_BACKOFF", (0.01, 0.02))
    _SILENT_STARTS[:] = [False, True]
    server = Server(
        stores={
            StoreId("local"): MockStore("local", feature_matrix={"x86_64-linux": set()}),
            StoreId("silent"): _SilentOnce(),
        },
        ssh_port=None,
        unix_path=None,
        stall_traceback_seconds=0,
    )
    with structlog.testing.capture_logs() as logs:
        async with server:
            await server._stores_opened()
            assert server.scheduler is not None
            with anyio.fail_after(5):
                while StoreId("silent") not in server.scheduler.stores:  # noqa: ASYNC110 -- no event says a store came
                    await anyio.sleep(0.01)
            assert server.ctx.starting == {}
    failed = [entry["error"] for entry in logs if entry["event"] == "store_start_failed"]
    assert failed == ["its start took longer than 0.05 s"]


@pytest.mark.parametrize("newcomer", [MockStore, _RefusesStart])
@pytest.mark.anyio
async def test_a_store_that_dials_under_a_failed_id_does_not_end_the_restarts(
    monkeypatch: pytest.MonkeyPatch, newcomer: type[MockStore]
) -> None:
    """A reverse builder that dialled under the id of a configured store whose start had failed took the id, and the
    configured store never started again. A builder whose own start failed ended the restarts too.
    nixidae/nixidae#2507."""
    monkeypatch.setattr(instance, "STORE_START_BACKOFF", (30.0, 30.0))
    _STARTS[:] = [False, True]
    flaky = StoreId("flaky")
    server = Server(
        stores={StoreId("local"): MockStore("local", feature_matrix={"x86_64-linux": set()}), flaky: _Flaky()},
        ssh_port=None,
        unix_path=None,
        stall_traceback_seconds=0,
    )
    async with server:
        await server._stores_opened()
        assert server.scheduler is not None
        failure = server.ctx.failed_starts[flaky]
        assert not await server.add_store(newcomer("flaky", feature_matrix={"aarch64-darwin": set()}), True)
        assert server.ctx.failed_starts[flaky] is failure
        assert flaky not in server.scheduler.stores
        failure.again()
        with anyio.fail_after(5):
            while flaky not in server.scheduler.stores:  # noqa: ASYNC110 -- no event says a store came
                await anyio.sleep(0.01)
        assert isinstance(server.ctx.stores[flaky], _Flaky)


@pytest.mark.parametrize("asked", [True, False])
@pytest.mark.anyio
async def test_a_waiting_build_cuts_the_restart_s_sleep_short(monkeypatch: pytest.MonkeyPatch, asked: bool) -> None:
    """At the end of a build's wait for a failed store, placement asks for a start now (``again``).

    The control does not ask, and the store stays out for the backoff. nixidae/nixidae#1901.
    """
    monkeypatch.setattr(instance, "STORE_START_BACKOFF", (30.0, 30.0))
    _STARTS[:] = [False, True]
    server = Server(
        stores={
            StoreId("local"): MockStore("local", feature_matrix={"x86_64-linux": set()}),
            StoreId("flaky"): _Flaky(),
        },
        ssh_port=None,
        unix_path=None,
        stall_traceback_seconds=0,
    )
    async with server:
        await server._stores_opened()
        assert server.scheduler is not None
        failure = server.scheduler.placer.start_failures()[StoreId("flaky")]
        if asked:
            failure.again()
        with anyio.move_on_after(2):
            while StoreId("flaky") not in server.scheduler.stores:  # noqa: ASYNC110 -- no event says a store came
                await anyio.sleep(0.01)
        assert (StoreId("flaky") in server.scheduler.stores) is asked


@pytest.mark.anyio
async def test_a_failed_loop_is_logged_and_stops_the_server() -> None:
    reached_the_end = False
    with structlog.testing.capture_logs() as logs, pytest.raises(ExceptionGroup) as raised:
        async with _server() as server:
            server._spawn(_fails)
            await anyio.sleep(3600)
            reached_the_end = True
    assert raised.group_contains(RuntimeError, match="boom", depth=None)
    assert not reached_the_end
    failed = [entry for entry in logs if entry["event"] == "background_task_failed"]
    assert len(failed) == 1
    assert "_fails" in failed[0]["task"]


@pytest.mark.anyio
async def test_a_loop_cancelled_at_close_is_not_a_failure() -> None:
    with structlog.testing.capture_logs() as logs:
        async with _server() as server:
            server._spawn(_waits)
            await anyio.sleep(0)
    assert not [entry for entry in logs if entry["event"] == "background_task_failed"]


class _Database:
    """What `Server.close` closes: records when, so a test sees what ended before it."""

    def __init__(self, order: list[str]) -> None:
        self.order = order

    async def close(self) -> None:
        self.order.append("database closed")


@pytest.mark.anyio
async def test_close_stops_the_singleton_loops_before_the_database() -> None:
    """GC, the cold tier and liveness read the database. `Server.close` closed it while the cold uploader still
    refilled from it: "Cannot operate on a closed database." nixidae/nixidae#1859."""
    order: list[str] = []
    started = anyio.Event()

    async def reads_the_database() -> None:
        started.set()
        try:
            await anyio.sleep_forever()
        finally:
            order.append("loop ended")

    async with _server() as server:
        server.ctx.db = _Database(order)  # type: ignore[assignment]  # records the close; MockStore has no database
        server._spawn_singleton(reads_the_database)
        with anyio.fail_after(5):
            await started.wait()
    assert order == ["loop ended", "database closed"]


@pytest.mark.anyio
async def test_spawn_outside_async_with_refuses() -> None:
    with pytest.raises(RuntimeError, match="async with"):
        _server()._spawn(_waits)


@pytest.mark.anyio
async def test_a_failed_store_loop_closes_that_store_alone() -> None:
    builder = MockStore("builder", feature_matrix={"x86_64-linux": set()})
    with structlog.testing.capture_logs() as logs:
        async with _server() as server:
            assert await server.add_store(builder)
            host = server._store_hosts[StoreId("builder")]
            builder._background.spawn(_fails)
            with anyio.fail_after(5):
                await host.done.wait()
            assert StoreId("builder") not in server.ctx.stores
            assert StoreId("local") in server.ctx.stores
            server._spawn(_waits)
    assert [entry["store_id"] for entry in logs if entry["event"] == "store_background_failed"] == ["builder"]


@pytest.mark.anyio
async def test_a_local_store_with_its_own_id_opens_once() -> None:
    """The key is "local", the store's own id need not be. Registering it under its id opened it twice."""
    local = MockStore("b-local", feature_matrix={"x86_64-linux": set()})
    server = Server(stores={StoreId("local"): local}, ssh_port=None, unix_path=None, stall_traceback_seconds=0)
    with structlog.testing.capture_logs() as logs:
        async with server:
            assert StoreId("b-local") not in server.ctx.stores
    assert not [entry for entry in logs if entry["event"] == "store_start_failed"]


@pytest.mark.anyio
async def test_remove_store_closes_it() -> None:
    builder = MockStore("builder", feature_matrix={"x86_64-linux": set()})
    async with _server() as server:
        assert await server.add_store(builder)
        builder._background.spawn(_waits)
        await server.remove_store(StoreId("builder"), drain_timeout=0)
        assert StoreId("builder") not in server.ctx.stores
        assert StoreId("builder") not in server._store_hosts
        with pytest.raises(RuntimeError, match="async with"):
            builder._background.spawn(_waits)


@pytest.mark.anyio
@pytest.mark.parametrize(("missing_ok", "warnings"), [(False, 1), (True, 0)])
async def test_a_second_removal_warns_unless_it_may_race(missing_ok: bool, warnings: int) -> None:
    """The provisioner removes a builder's store, which closes its connection; the acceptor then
    removes it again. On dynhetz every idle end logged `remove_store_not_found`."""
    builder = MockStore("builder", feature_matrix={"x86_64-linux": set()})
    with structlog.testing.capture_logs() as logs:
        async with _server() as server:
            assert await server.add_store(builder)
            await server.remove_store(StoreId("builder"), drain_timeout=0)
            await server.remove_store(StoreId("builder"), drain_timeout=0, missing_ok=missing_ok)
    assert len([entry for entry in logs if entry["event"] == "remove_store_not_found"]) == warnings


@pytest.mark.anyio
async def test_a_reconnect_runs_in_the_store_and_stops_with_it() -> None:
    store = MockStore("flaky", feature_matrix={"x86_64-linux": set()})
    store.reconnect_min_delay = 0.0
    reconnected = anyio.Event()

    async def on_reconnect() -> None:
        reconnected.set()

    store._on_reconnect = on_reconnect
    async with store:
        assert store._reconnect_scope is not None
        store.record_failure()
        with anyio.fail_after(5):
            await reconnected.wait()
    assert store._reconnect_scope is None
    store.record_failure()  # a closed store schedules nothing
