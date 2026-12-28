"""Daemon state collection, federation, and metrics readers. Issue #81."""

from __future__ import annotations

import json
import time
import tracemalloc
from dataclasses import dataclass
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import anyio
import pytest
from prometheus_client import REGISTRY

from nix_daemon_protocol.ids import LOCAL_STORE_ID, RequestId, StoreId
from pynixd import metrics, state as state_collector
from pynixd.build_queue import BuildQueue
from pynixd.config import PynixdSettings
from pynixd.context import PynixdContext, StoreStart
from pynixd.daemon_extensions.pynixd_host_health import PynixdHostHealthStreamRequest
from pynixd.daemon_extensions.pynixd_state import PynixdStateRequest
from pynixd.exceptions import OpNotImplementedError
from pynixd.gc_activity import GCActivity, GCPhase, GCRecent
from pynixd.handlers.pynixd_state import PynixdStateHandler, _federated_sections, _query_one
from pynixd.scheduler import Scheduler
from pynixd.serde.auth import Role
from pynixd.serde.context import ReadContext, WriteContext
from pynixd.sessions import ClientSessions
from pynixd.state_models import (
    KNOWN_SECTIONS,
    DeferredOptimiseRow,
    FederatedError,
    LoopRow,
    ProvisionedRow,
    QueueCounts,
    StateReport,
    StoreRow,
    SyncRow,
)
from pynixd.wire import BytesReader, BytesWriter
from pynixd_store.background_sync import BackgroundSync, SyncState
from pynixd_store.deferred_optimise import OptimiseProgress
from pynixd_store.unsynced_tables import UnsyncedTables
from tests.functional.mock_store import MockStore
from tests.unit.test_local_build_slots import (
    _options as _slot_options,
    _request as _slot_request,
)

VERSION = 0x126


def test_metrics_readers_report_recorded_totals() -> None:
    before_bytes = metrics.nar_bytes_received_total()
    before_paths = metrics.nar_paths_received_total()
    metrics.NAR_FORWARD_BYTES.inc(100)
    metrics.NAR_ADD_BYTES.inc(50)
    metrics.NAR_FORWARD_PATHS.inc(3)
    assert metrics.nar_bytes_received_total() - before_bytes == 150
    assert metrics.nar_paths_received_total() - before_paths == 3

    before = metrics.builds_completed_by_status()
    metrics.BUILDS_COMPLETED.labels(status="success").inc(2)
    after = metrics.builds_completed_by_status()
    assert after["success"] - before["success"] == 2
    assert set(after) == {"success", "failure"}

    before_served = metrics.nar_bytes_served_total()
    before_accepted = metrics.sessions_accepted_by_transport()
    metrics.NAR_SERVE_BYTES.inc(7)
    metrics.DAEMON_SESSIONS_TOTAL.labels(transport="unix").inc()
    assert metrics.nar_bytes_served_total() - before_served == 7
    assert metrics.sessions_accepted_by_transport()["unix"] - before_accepted.get("unix", 0) == 1


def _build(done: bool = False, building: bool = False) -> SimpleNamespace:
    pending = not done and not building
    return SimpleNamespace(is_done=done, is_building=building, is_pending=pending)


def _ctx(
    builds: list[SimpleNamespace] | None = None,
    stores: dict[object, object] | None = None,
) -> SimpleNamespace:
    queue = SimpleNamespace(queue=list(builds or []), _queue=list(builds or []))
    queue.counts = lambda: BuildQueue.counts(cast("Any", queue))
    scheduler = SimpleNamespace(queue=queue, placer=SimpleNamespace(local=None))
    return SimpleNamespace(
        scheduler=scheduler,
        stores=stores or {},
        sessions=ClientSessions(),
        provisioner=None,
        gc_activity=GCActivity(),
        settings=SimpleNamespace(gc_high_watermark=0.9),
        loop_lag=None,
        starting={},
        failed_starts={},
    )


def test_benchmark_names_the_largest_allocation_sites() -> None:
    """Tracing on: the section lists sites, the allocating line first."""
    tracemalloc.start(5)
    try:
        held = [bytearray(1 << 20) for _ in range(4)]
        section = state_collector._benchmark_section()
    finally:
        tracemalloc.stop()
    assert section.tracing
    assert held
    top = section.top[0]
    assert top.size >= 4 << 20
    assert top.site.startswith(f"{__file__}:")


def test_benchmark_off_lists_nothing() -> None:
    assert state_collector._benchmark_section().top == []


def test_collect_counts_queue_by_state() -> None:
    ctx = _ctx(builds=[_build(done=True), _build(building=True), _build(), _build()])
    report = state_collector.collect(cast("PynixdContext", ctx), ["queue"])
    assert report == StateReport(queue=QueueCounts(pending=2, building=1, done=1))


def test_collect_without_scheduler_reports_none() -> None:
    ctx = SimpleNamespace(scheduler=None, stores={}, sessions=ClientSessions())
    report = state_collector.collect(cast("PynixdContext", ctx), ["queue"])
    assert report.queue == QueueCounts(scheduler=False)


def test_collect_names_stores_and_sessions() -> None:
    store = SimpleNamespace(
        is_healthy=True,
        managed=None,
        feature_matrix={"x86_64-linux": {"kvm"}},
        daemon_client=None,
        optimise_progress=None,
        sync_state=None,
    )
    ctx = _ctx(stores={StoreId("builder-a"): store})
    report = state_collector.collect(cast("PynixdContext", ctx), ["stores", "sessions", "no-such-section"])
    assert report.stores == {"builder-a": StoreRow(healthy=True, systems=["x86_64-linux"])}
    assert report.sessions == {}
    assert report.queue is None


def test_a_store_row_names_a_start_that_still_runs() -> None:
    """A start that never ended took 15 minutes to find among ten stores. nixidae/nixidae#2377."""
    store = SimpleNamespace(
        is_healthy=False,
        managed=None,
        feature_matrix={"aarch64-darwin": set()},
        daemon_client=None,
        optimise_progress=None,
        sync_state=None,
    )
    ctx = _ctx(stores={StoreId("builder-a"): store})
    ctx.starting = {StoreId("builder-a"): StoreStart(cast("Any", store), time.monotonic() - 42.0, "18:00:00 UTC")}
    report = state_collector.collect(cast("PynixdContext", ctx), ["stores"])
    assert report.stores is not None
    assert report.stores["builder-a"].starting_s == pytest.approx(42.0, abs=1.0)
    assert report.stores["builder-a"].start_error is None


def test_a_store_whose_start_failed_keeps_its_row_with_the_error() -> None:
    """A failed start takes the store out of the stores; its row stays, so ``pynixd state`` says why."""
    store = SimpleNamespace(
        is_healthy=False,
        managed=None,
        feature_matrix={"aarch64-darwin": set()},
        daemon_client=None,
        optimise_progress=None,
        sync_state=None,
    )
    ctx = _ctx()
    ctx.failed_starts = {StoreId("builder-a"): SimpleNamespace(store=store, error="its start took longer than 120 s")}
    report = state_collector.collect(cast("PynixdContext", ctx), ["stores"])
    assert report.stores is not None
    assert report.stores["builder-a"].start_error == "its start took longer than 120 s"


def test_a_store_row_says_whether_pynixd_manages_the_store() -> None:
    rows: dict[object, object] = {
        name: SimpleNamespace(
            is_healthy=True,
            managed=managed,
            feature_matrix={},
            daemon_client=None,
            optimise_progress=None,
            sync_state=None,
        )
        for name, managed in (("local", True), ("relay", False), ("far", None))
    }
    report = state_collector.collect(cast("PynixdContext", _ctx(stores=rows)), ["stores"])
    assert report.stores is not None
    assert {name: row.managed for name, row in report.stores.items()} == {"local": True, "relay": False, "far": None}


def test_a_store_row_shows_its_deferred_optimise_pass() -> None:
    progress = OptimiseProgress(
        busy=True, paths=2, files_linked=30, bytes_freed=4096, link_seconds=1.5, drain_started_at=100.0
    )
    store = SimpleNamespace(
        is_healthy=True,
        managed=None,
        feature_matrix={},
        daemon_client=None,
        optimise_progress=progress,
        sync_state=None,
    )
    report = state_collector.collect(cast("PynixdContext", _ctx(stores={LOCAL_STORE_ID: store})), ["stores"])
    assert report.stores is not None
    assert report.stores[str(LOCAL_STORE_ID)].deferred_optimise == DeferredOptimiseRow(
        busy=True, paths=2, files_linked=30, bytes_freed=4096, link_seconds=1.5, drain_started_at=100.0
    )


def test_a_store_row_shows_how_it_syncs_new_paths(tmp_path: Path) -> None:
    steps = BackgroundSync(cast(UnsyncedTables, SimpleNamespace(usable=True)), tmp_path, background=True)
    steps.waiting, steps.finished, steps.synced, steps.sync_seconds = 42, 200.0, 190.0, 0.12345
    rows: dict[object, object] = {
        name: SimpleNamespace(
            is_healthy=True,
            managed=True,
            feature_matrix={},
            daemon_client=None,
            optimise_progress=None,
            sync_state=state,
        )
        for name, state in (
            ("starting", SyncState(configured="background")),
            ("running", SyncState(configured="background", steps=steps)),
            ("relay", None),
        )
    }
    report = state_collector.collect(cast("PynixdContext", _ctx(stores=rows)), ["stores"])
    assert report.stores is not None
    assert report.stores["starting"].sync == SyncRow(configured="background")
    assert report.stores["running"].sync == SyncRow(
        configured="background", covering=True, unsynced=42, step_at=200.0, synced_at=190.0, sync_seconds=0.123
    )
    assert report.stores["relay"].sync is None


def test_the_loop_section_shows_the_largest_stall_and_when() -> None:
    """A builder's loop lag, read through the controller: nothing else carries it off the machine."""
    ctx = _ctx()
    ctx.loop_lag = SimpleNamespace(window_max=0.25, lifetime_max=3.5, lifetime_max_at=1_700_000_000.0)
    loop = state_collector.collect(cast("PynixdContext", ctx), ["loop"]).loop
    assert loop == LoopRow(window_max_s=0.25, lifetime_max_s=3.5, lifetime_max_at=1_700_000_000.0)
    assert state_collector.collect(cast("PynixdContext", _ctx()), ["loop"]).loop == LoopRow()


def test_collect_empty_wants_answers_everything() -> None:
    report = state_collector.collect(cast("PynixdContext", _ctx()), [])
    answered = {name for name in StateReport.model_fields if getattr(report, name) is not None}
    assert answered == set(KNOWN_SECTIONS)


def test_the_gc_section_shows_a_pass_and_the_marks_it_collects_by() -> None:
    """How full the store is, where the pass is, and how the last one ended (nixidae/nixidae#2016)."""
    local = SimpleNamespace(gc_target_usage=0.7, gc_max_age=60, gc_min_life=30, gc_allow_execute=True)
    ctx = _ctx(stores={LOCAL_STORE_ID: local})
    ctx.local_store = local
    ctx.gc_activity.measured((80, 100))
    ctx.gc_activity.recent = GCRecent(paths=3, bytes=30)
    with ctx.gc_activity.run("execute", deletes=True) as run:
        run.start_batch(4)
        run.deleted(10)
        during = state_collector.collect(cast("PynixdContext", ctx), ["gc"]).gc
    after = state_collector.collect(cast("PynixdContext", ctx), ["gc"]).gc

    assert during is not None
    assert (during.used_percent, during.high_watermark_percent, during.target_percent) == (80, 90, 70)
    assert (during.min_life_s, during.recent_paths, during.recent_bytes) == (30, 3, 30)
    assert during.execute_permitted
    assert during.last is None
    (row,) = during.running
    assert (row.phase, row.batch_paths, row.batch_done, row.deleted_bytes) == (GCPhase.DELETING, 4, 1, 10)
    assert after is not None
    assert after.running == []
    assert after.last is not None
    assert (after.last.paths, after.last.bytes, after.last.error) == (1, 10, None)


@pytest.mark.anyio
async def test_query_one_marks_a_hanging_store_unreachable() -> None:
    async def hang(request: Any) -> Any:
        await anyio.sleep(60.0)
        raise AssertionError("unreachable")

    store = SimpleNamespace(execute=hang, features={"PynixdState"})
    started = time.monotonic()
    answer = await _query_one(cast(Any, store), [], timeout=0.1)
    assert time.monotonic() - started < 10.0
    assert isinstance(answer, FederatedError)
    assert "no answer" in answer.error


@pytest.mark.anyio
async def test_query_one_marks_a_stock_daemon_unimplemented() -> None:
    async def refuse(request: Any) -> Any:
        raise OpNotImplementedError("nope")

    store = SimpleNamespace(execute=refuse, features={"PynixdState"})
    answer = await _query_one(cast(Any, store), [])
    assert answer == FederatedError(error="state op not implemented by this store")


class FakeProxy:
    def __init__(self, body: bytes, ctx: SimpleNamespace, stores: dict[object, object]) -> None:
        self.r = BytesReader(body, identifier="test:state")
        self.version = VERSION
        self.standard_features: frozenset[str] = frozenset()
        self.ctx = ctx
        self.stores = stores
        self.client: Any = None
        self.errors: list[str] = []

    @property
    def read_context(self) -> ReadContext:
        return ReadContext(reader=self.r, version=self.version, features=self.standard_features)

    async def send_error(self, message: str) -> None:
        self.errors.append(message)


@dataclass
class FakeContext:
    proxy: FakeProxy
    role: Role
    version: int = VERSION
    username: str = "test"


async def _body(wants: list[str], federated: bool) -> bytes:
    writer = BytesWriter("test")
    req = PynixdStateRequest(version=1, wants=wants, federated=federated)
    await req.to_writer(WriteContext(writer=writer, version=VERSION))
    return writer.get_bytes()[8:]


@pytest.mark.anyio
async def test_wire_round_trip_carries_wants_and_federated() -> None:
    body = await _body(["queue", "stores"], True)
    req = await PynixdStateRequest.from_reader(
        ReadContext(
            reader=BytesReader(body, identifier="test:state"),
            version=VERSION,
            features=frozenset(),
        )
    )
    assert req.wants == ["queue", "stores"]
    assert req.federated is True
    assert req.op == 111


@pytest.mark.anyio
async def test_handler_refuses_an_untrusted_client() -> None:
    proxy = FakeProxy(await _body([], False), _ctx(), {})
    resp = await PynixdStateHandler().handle(FakeContext(proxy=proxy, role=Role.USER))  # type: ignore[arg-type]  # fakes
    assert resp is None
    assert len(proxy.errors) == 1 and "administrative privileges" in proxy.errors[0]


@pytest.mark.anyio
async def test_handler_collects_local_sections() -> None:
    store = SimpleNamespace(
        is_healthy=False, managed=None, feature_matrix={}, daemon_client=None, optimise_progress=None, sync_state=None
    )
    ctx = _ctx(builds=[_build()], stores={StoreId("builder-a"): store})
    proxy = FakeProxy(await _body(["queue", "stores"], False), ctx, {})
    resp = await PynixdStateHandler().handle(FakeContext(proxy=proxy, role=Role.ADMIN))  # type: ignore[arg-type]  # fakes
    assert resp is not None
    payload = json.loads(cast(Any, resp).payload)
    assert payload["queue"]["pending"] == 1
    assert payload["stores"]["builder-a"] == {"healthy": False, "systems": [], "pools": {}}
    assert "federated" not in payload


@pytest.mark.anyio
async def test_federated_merge_marks_failures() -> None:
    async def answer(request: Any) -> Any:
        return SimpleNamespace(payload=json.dumps({"queue": {"pending": 3}}))

    async def refuse(request: Any) -> Any:
        raise OpNotImplementedError("stock daemon")

    def advertised(execute: Any) -> SimpleNamespace:
        return SimpleNamespace(execute=execute, features={"PynixdState"})

    def silent(execute: Any) -> SimpleNamespace:
        calls: list[Any] = []

        async def tracked(request: Any) -> Any:
            calls.append(request)
            return await execute(request)

        store = SimpleNamespace(execute=tracked, features=set())
        store.calls = calls
        return store

    ctx = _ctx()
    quiet = silent(answer)
    proxy = FakeProxy(
        await _body([], False),
        ctx,
        {
            LOCAL_STORE_ID: SimpleNamespace(),
            StoreId("good"): advertised(answer),
            StoreId("old"): advertised(refuse),
            StoreId("quiet"): quiet,
        },
    )
    merged = await _federated_sections(cast(Any, FakeContext(proxy=proxy, role=Role.ADMIN)), ["queue"])
    assert merged["good"] == StateReport(queue=QueueCounts(pending=3))
    assert merged["old"] == FederatedError(error="state op not implemented by this store")
    assert merged["quiet"] == FederatedError(error="state op not advertised by this store")
    assert quiet.calls == []
    assert LOCAL_STORE_ID not in merged and "local" not in merged


@pytest.mark.anyio
async def test_builds_say_why_a_pending_build_waits() -> None:
    """Issue #92: the counts said "one pending" for the build that held an
    IFD for hours in #89. This section names it and the slot it waits for."""
    ctx = PynixdContext(
        settings=PynixdSettings(),
        _stores={LOCAL_STORE_ID: MockStore("local", feature_matrix={"x86_64-linux": set()})},
    )
    ctx.scheduler = Scheduler(ctx)
    queue = ctx.scheduler.queue
    running_id, _ = await queue.enqueue(
        _slot_request("1"), from_goal_path=True, goal_request_id=RequestId(7), options=_slot_options(1)
    )
    running = queue.by_id[running_id]
    running.assigned_store_id = LOCAL_STORE_ID
    running.worker = anyio.CancelScope()
    await queue.enqueue(_slot_request("2"), from_goal_path=True, goal_request_id=RequestId(7), options=_slot_options(1))

    builds = state_collector.collect(ctx, ["builds"]).builds
    assert builds is not None
    rows = {row.state: row for row in builds}

    assert rows["building"].store == "local"
    assert rows["building"].waits_for is None
    assert rows["pending"].requests == {7: 1}
    assert rows["pending"].waits_for == "local_slot"
    # The same reason, as `pynixd_builds_waiting` scrapes it.
    assert REGISTRY.get_sample_value("pynixd_builds_waiting", {"reason": "local_slot"}) == 1


@dataclass(eq=False)
class _FakeSession:
    transport: str
    username: str
    connected_at: float
    current_op: tuple[str, float] | None
    pid: int | None = None
    request_id: int | None = None
    holds_roots: bool = False


@pytest.mark.anyio
async def test_clients_name_the_operation_each_session_runs() -> None:
    ctx = _ctx()
    now = time.monotonic()
    busy = _FakeSession("unix", "alice", now - 60, ("BuildPaths", now - 30))
    idle = _FakeSession("ssh", "bob", now - 5, None)
    ctx.sessions.track(cast("Any", busy))
    ctx.sessions.track(cast("Any", idle))

    rows = state_collector.collect(cast("PynixdContext", ctx), ["clients"]).clients
    assert rows is not None

    assert [(row.user, row.op) for row in rows] == [("alice", "BuildPaths"), ("bob", None)]
    assert (rows[0].op_s or 0) >= 30


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("op", "watching"),
    [
        (PynixdHostHealthStreamRequest.name, True),
        (PynixdStateRequest.name, True),
        ("BuildDerivation", False),
        ("QueryPathInfo", False),
    ],
)
async def test_an_operation_that_only_watches_the_machine_says_so(op: str, watching: bool) -> None:
    """A controller holds a health stream open for as long as it is connected, so it is no work. nixidae/nixidae#2045."""
    ctx = _ctx()
    now = time.monotonic()
    ctx.sessions.track(cast("Any", _FakeSession("reverse", "reverse-initiator", now - 60, (op, now - 60))))

    [row] = state_collector.collect(cast("PynixdContext", ctx), ["clients"]).clients or []

    assert row.watching is watching


@pytest.mark.anyio
async def test_a_session_that_holds_roots_says_so() -> None:
    """A controller holding a build's outputs on this builder runs no operation. ``docs/design/deferred-outputs.md``."""
    ctx = _ctx()
    now = time.monotonic()
    ctx.sessions.track(cast("Any", _FakeSession("ssh", "root", now - 60, None, holds_roots=True)))
    ctx.sessions.track(cast("Any", _FakeSession("ssh", "root", now - 60, None)))

    rows = state_collector.collect(cast("PynixdContext", ctx), ["clients"]).clients or []

    assert sorted(row.holds_roots for row in rows) == [False, True]


def test_a_provisioned_row_with_no_notice_survives_the_daemons_answer() -> None:
    """The daemon drops each None (`exclude_none`); the client must parse what is left. Found live on dynhetz."""
    row = ProvisionedRow(
        id="aws-x86-1",
        pool="aws-x86",
        state="running",
        store=None,
        provider_id=None,
        age_s=3.0,
        builds=0,
        idle_s=None,
        notice_s=None,
    )
    sent = StateReport(provisioning=[row]).model_dump_json(exclude_none=True)
    assert "notice_s" not in sent
    assert StateReport.model_validate_json(sent).provisioning == [row]
