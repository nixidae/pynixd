"""Each placement decision is a span, with every term behind it; an older pynixd's rows leave the store database.

nixidae/nixidae#1070.
"""

from __future__ import annotations

import json
import time
from dataclasses import replace
from typing import TYPE_CHECKING, cast

import anyio
import anyio.to_thread
import pytest
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

from nix_daemon_protocol.ids import LOCAL_STORE_ID, StoreId
from pynixd.allocator import BuildAllocator, TelemetryStoreRanker, score_store
from pynixd.config import PlacementTraceSettings, PynixdSettings, StoreRankingSettings, TracingSettings
from pynixd.placement_trace import (
    CandidateTrace,
    Outcome,
    PlacementDecision,
    PlacementTrace,
    sweep_once,
    sweep_the_tables,
)
from pynixd.psi import PsiMetric, PsiSnapshot, SystemHealth
from pynixd.tracing_log import LoggedTracing
from pynixd.tracing_otel import OtelTracing
from pynixd_store import developer
from pynixd_store.build_stats import BuildEstimateSource, BuildObservation, DerivationIdentity, StoreEstimate, StoreLink
from pynixd_store.db_migrations import PLACEMENT_CANDIDATE_TABLE, PLACEMENT_DECISION_TABLE
from pynixd_store.instance_state import InstanceState
from pynixd_store.local_store_db import LocalStoreDB
from tests._conftest.placement import FakeBuild, FakeMonitor, FakeStore, FixedRanking, Spawned, cpu, fake_placer
from tests.unit.test_build_trace import FULL, Asker, Traced, _id, _one, _parent, _request
from tests.unit.test_store_choice import REMOTE

if TYPE_CHECKING:
    from collections.abc import AsyncIterator
    from typing import Any

    from pynixd.connection import ClientConn
    from pynixd_store.database import Row

MB = 1_000_000
HELLO = DerivationIdentity(name="hello", system="x86_64-linux", shape="0" * 16, keys=("name",), features=())


def _monitored(store_id: StoreId, *, utilization: float, cpu_psi: float = 0.0, io_psi: float = 0.0) -> FakeStore:
    store = FakeStore(store_id)
    store.cpu_util = cpu(utilization)
    psi = PsiSnapshot(cpu=PsiMetric(some_avg10=cpu_psi), io=PsiMetric(some_avg10=io_psi))
    store.monitor = FakeMonitor(SystemHealth(psi=psi))
    return store


class TestTheScore:
    def test_the_terms_add_up_to_the_final_score(self) -> None:
        store = _monitored(REMOTE, utilization=40.0, cpu_psi=1.0, io_psi=2.0)
        store.score_penalty = 5
        store.priority = 2.0

        terms = score_store(store, StoreRankingSettings(min_schedule_score=0.0), 1, 1, 3.0)

        assert terms.cpu_idle_points == pytest.approx(60.0)
        # PSI is a percent: 1 % and 2 % of a 50-point penalty.
        assert terms.cpu_psi_points == pytest.approx(-0.5)
        assert terms.io_psi_points == pytest.approx(-1.0)
        assert terms.concurrency_points == pytest.approx(-50.0)
        assert terms.herd_points == pytest.approx(-100.0)
        assert terms.load_score == pytest.approx(60 - 0.5 - 1.0 - 50 - 100 - 5)
        assert terms.transfer_points == pytest.approx(-30.0)
        # Under zero a priority of 2 halves the score, so the store ranks higher (nixidae/nixidae#2107).
        assert terms.final_score == pytest.approx((terms.load_score - 30.0) / 2.0)
        assert not terms.passed

    @pytest.mark.parametrize("utilization", [10.0, None], ids=["over zero", "under zero"])
    def test_a_higher_priority_ranks_first(self, utilization: float | None) -> None:
        """Two equal stores, idle or with no figures: 2 before 1, before 0.5, before 0. nixidae/nixidae#2107."""
        stores = []
        for priority in (0.5, 0.0, 2.0, 1.0):
            store = FakeStore(StoreId(f"priority-{priority}"))
            store.cpu_util = None if utilization is None else cpu(utilization)
            store.priority = priority
            stores.append(store)

        ranked = TelemetryStoreRanker(StoreRankingSettings()).rank_stores(FakeBuild(), stores, {})

        assert [candidate.store.priority for candidate in ranked] == [2.0, 1.0, 0.5, 0.0]

    def test_an_unmonitored_store_passes_with_its_penalty(self) -> None:
        terms = score_store(FakeStore(REMOTE), StoreRankingSettings(), 0, 0, None)

        assert terms.unmonitored_points == -1000.0
        assert terms.passed

    def test_a_store_under_the_threshold_is_left_out_with_its_terms(self) -> None:
        busy = _monitored(REMOTE, utilization=100.0, cpu_psi=50.0)
        ranker = TelemetryStoreRanker(StoreRankingSettings(min_schedule_score=0.0))

        ranked = ranker.rank_stores(FakeBuild(), [busy], {})

        assert list(ranked) == []
        assert [(e.store_id, e.reason) for e in ranked.excluded] == [(REMOTE, "score under min_schedule_score")]
        assert ranked.excluded[0].breakdown is not None

    def test_the_allocator_names_why_a_store_is_no_candidate(self) -> None:
        local = FakeStore(LOCAL_STORE_ID)
        sick = FakeStore(StoreId("sick"))
        sick.is_healthy = False
        draining = FakeStore(StoreId("draining"))
        draining.draining = True
        stores = {LOCAL_STORE_ID: local, sick.store_id: sick, draining.store_id: draining}
        ranker = TelemetryStoreRanker(StoreRankingSettings())
        allocator = BuildAllocator(stores, local, ranker)

        ranked = allocator.rank_stores(FakeBuild(), {})

        assert [c.store_id for c in ranked] == [LOCAL_STORE_ID]
        assert {e.store_id: e.reason for e in ranked.excluded} == {"sick": "unhealthy", "draining": "draining"}


class TestTheEstimate:
    def test_each_phase_and_the_total(self) -> None:
        estimate = StoreEstimate(
            inputs_bytes=100 * MB,
            pull_bytes=40 * MB,
            link=StoreLink(send_bytes_per_s=10 * MB, receive_bytes_per_s=20 * MB, dispatch_ms=500),
            build_ms=30_000,
        )

        assert estimate.ship_seconds == pytest.approx(10.0)
        assert estimate.pull_seconds == pytest.approx(2.0)
        assert estimate.total_seconds(wait_seconds=4.0) == pytest.approx(4 + 10 + 0.5 + 30 + 2)

    def test_nothing_to_send_costs_nothing_on_an_unmeasured_link(self) -> None:
        assert StoreEstimate(inputs_bytes=0).ship_seconds == 0.0
        assert StoreEstimate(inputs_bytes=MB).ship_seconds is None


@pytest.fixture
def db(store_db: LocalStoreDB) -> LocalStoreDB:
    """The tables on each engine."""
    return store_db


def _decision(outcome: Outcome = Outcome.ASSIGNED) -> PlacementDecision:
    return PlacementDecision(
        pass_id=7,
        build_id="1",
        attempt=0,
        drv_path="/nix/store/x-hello.drv",
        name="hello",
        system="x86_64-linux",
        shape="0" * 16,
        queued_ms=12,
        expected_build_ms=30_000,
        outcome=outcome,
        chosen_store_id=str(REMOTE) if outcome is Outcome.ASSIGNED else None,
        candidates=[
            CandidateTrace(
                store_id=str(REMOTE),
                rank=0,
                chosen=outcome is Outcome.ASSIGNED,
                roomy=True,
                breakdown=score_store(FakeStore(REMOTE), StoreRankingSettings(), 0, 0, 2.0),
                estimate=StoreEstimate(
                    inputs_bytes=100 * MB,
                    link=StoreLink(send_bytes_per_s=10 * MB),
                    build_ms=30_000,
                    build_source=BuildEstimateSource.SHAPE_ON_STORE,
                ),
                slot_wait_seconds=0.0,
            ),
            CandidateTrace(store_id=str(LOCAL_STORE_ID), reason="short of disk"),
        ],
    )


async def _rows(db: LocalStoreDB, query: str) -> list[Row]:
    return await db.fetchall(query)


async def test_a_local_build_is_no_pull_history(db: LocalStoreDB) -> None:
    """A local build records 0 pull bytes; a remote's pull prices the output. nixidae/nixidae#1259."""
    for _ in range(3):
        await InstanceState(db).record_build_observation(
            HELLO, BuildObservation(store_id=str(LOCAL_STORE_ID), status=0, pull_bytes=0)
        )
    await InstanceState(db).record_build_observation(
        HELLO, BuildObservation(store_id=str(REMOTE), status=0, pull_bytes=8 * MB)
    )

    expected = await InstanceState(db).expected_bytes(HELLO, str(REMOTE), local_id=str(LOCAL_STORE_ID))

    assert expected.pull == 8 * MB


def _collected(settings: PlacementTraceSettings | None = None) -> PlacementTrace:
    trace = PlacementTrace(settings or PlacementTraceSettings(enabled=True))
    trace.collected = True
    return trace


def _no_nan(text: str) -> float:
    raise AssertionError(f"{text} is not JSON")


def _candidates(attributes: dict[str, Any]) -> list[dict[str, Any]]:  # Any: a span's attributes, and JSON
    found: list[dict[str, Any]] = json.loads(attributes["pynixd.candidates"], parse_constant=_no_nan)
    return found


@pytest.fixture
async def traced() -> AsyncIterator[Traced]:
    exporter = InMemorySpanExporter()
    tracing = await anyio.to_thread.run_sync(lambda: OtelTracing.start(TracingSettings(), exporter))
    yield Traced(tracing, exporter)
    await anyio.to_thread.run_sync(tracing.close)


class TestTheSpan:
    async def test_a_decision_is_a_span_with_each_store_and_its_terms(self, traced: Traced) -> None:
        build = await traced.enqueue()
        decision = _decision()
        terms = score_store(FakeStore(LOCAL_STORE_ID), StoreRankingSettings(), 0, 0, None)
        decision.candidates[1].breakdown = replace(terms, final_score=float("-inf"))

        _collected().record(decision, build.trace)
        await traced.queue.fail(build.build_id, "x")

        spans = await traced.spans()
        span, root = _one(spans, "placement"), _one(spans, "build 1")
        assert _parent(span) == _id(root)
        assert span.start_time == span.end_time == decision.decided_at_ms * 1_000_000
        attributes = dict(span.attributes or {})
        [chosen, left_out] = _candidates(attributes)
        del attributes["pynixd.candidates"]
        assert attributes == {
            "pynixd.build.id": int(build.build_id),
            "pynixd.drv_path": str(build.request.drv_path),
            "pynixd.name": "hello",
            "pynixd.system": "x86_64-linux",
            "pynixd.shape": "0" * 16,
            "pynixd.attempt": 0,
            "pynixd.pass": 7,
            "pynixd.outcome": "assigned",
            "pynixd.store": str(REMOTE),
            "pynixd.queued_ms": 12,
            "pynixd.expected_build_ms": 30_000,
            "pynixd.prefer_local": False,
            "pynixd.local_can_build": False,
            "pynixd.weights": "{}",
        }
        # The names of the columns that an older pynixd wrote.
        assert chosen == {
            "storeId": str(REMOTE),
            "rank": 0,
            "chosen": True,
            "roomy": True,
            "failedHere": 0,
            "slotWaitMs": 0,
            "inputsBytes": 100 * MB,
            "buildMs": 30_000,
            "buildSource": "shape-on-store",
            "shipMs": 10_000,
            "totalMs": 40_000,
            "sendBytesPerS": 10 * MB,
            "cpuIdlePoints": 0.0,
            "cpuPsiPoints": 0.0,
            "ioPsiPoints": 0.0,
            "unmonitoredPoints": -1000.0,
            "inFlight": 0,
            "concurrencyPoints": 0.0,
            "assignedThisPass": 0,
            "herdPoints": 0.0,
            "scorePenalty": 0,
            "loadScore": -1000.0,
            "passed": True,
            "transferSeconds": 2.0,
            "transferPoints": -20.0,
            "priority": 1.0,
            "finalScore": -1020.0,
        }
        assert (left_out["reason"], left_out["finalScore"]) == ("short of disk", None)
        assert "rank" not in left_out

    async def test_placement_sends_each_decision_once(self, traced: Traced) -> None:
        build = await traced.enqueue()
        local = FakeStore(LOCAL_STORE_ID)
        placer = fake_placer(traced.queue, FixedRanking.of(local), Spawned(), local=local)
        placer.trace = _collected()

        await placer.assign([build], FULL)
        await placer.assign([build], FULL)
        await placer.assign([build], {})
        await traced.queue.fail(build.build_id, "x")

        found = [dict(span.attributes or {}) for span in (await traced.spans())["placement"]]
        assert [span["pynixd.outcome"] for span in found] == ["waiting", "assigned"], (
            "a repeat within 30 s says nothing"
        )
        assert found[0]["pynixd.reason"] == "every candidate is at its build limit"
        assert [c["storeId"] for c in _candidates(found[1])] == [str(LOCAL_STORE_ID)]

    async def test_a_decision_after_the_builds_end_is_sent(self, traced: Traced) -> None:
        """A build that no store can take fails first, and then its decision is told."""
        build = await traced.enqueue()
        await traced.queue.fail(build.build_id, "x")
        _collected().record(_decision(Outcome.FAILED), build.trace)

        spans = await traced.spans()
        assert _parent(_one(spans, "placement")) == _id(_one(spans, "build 1"))

    async def test_a_client_that_wants_no_trace_gets_none(
        self, traced: Traced, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        def encoded(_: object) -> dict[str, object]:
            raise AssertionError("the list of stores was made for nobody")

        monkeypatch.setattr("pynixd.tracing_otel.span_attributes", encoded)
        asker = Asker()
        monkeypatch.setattr(Asker, "traceparent", "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-00")
        build_id, _ = await traced.queue.enqueue(_request("1"), askers=[cast("ClientConn", asker)])
        _collected().record(_decision(), traced.queue.by_id[build_id].trace)
        await traced.queue.fail(build_id, "x")

        assert await traced.spans() == {}

    async def test_developer_trace_keeps_the_spans(self, traced: Traced) -> None:
        developer.trace([developer.Subsystem.BUILDS])
        traced.queue.tracing = LoggedTracing(traced.tracing)
        build = await traced.enqueue()
        _collected().record(_decision(), build.trace)
        build.trace.assigned(str(REMOTE), attempt=0, cores=8, expected_peak_bytes=None, reason=None)
        build.trace.observed(BuildObservation(store_id=str(REMOTE), status=0), 41)
        await traced.queue.fail(build.build_id, "x")

        spans = await traced.spans()
        assert "placement" in spans
        assert (_one(spans, "attempt").attributes or {})["pynixd.observation"] == 41

    @pytest.mark.parametrize(("enabled", "collected"), [(False, True), (True, False)])
    async def test_off_or_with_no_collector_it_costs_nothing(
        self, traced: Traced, *, enabled: bool, collected: bool
    ) -> None:
        trace = PlacementTrace(PlacementTraceSettings(enabled=enabled))
        trace.collected = collected
        build = await traced.enqueue()
        placer = fake_placer(traced.queue, FixedRanking.of(FakeStore(LOCAL_STORE_ID)), Spawned())
        placer.trace = trace

        assert not trace.enabled, "the scheduler prices the stores for a trace that is enabled"
        trace.record(_decision(), build.trace)
        assert "placement" not in await traced.spans()


async def _old_rows(db: LocalStoreDB, *ages_ms: int) -> None:
    """Decisions of an older pynixd, with one candidate each."""
    now_ms = int(time.time() * 1000)
    for age in ages_ms:
        async with db.backend.transaction("test") as session:
            await session.execute(
                f"INSERT INTO {PLACEMENT_DECISION_TABLE} (decidedAtMs, passId, buildId, attempt, drvPath, name, system,"
                " shape, outcome, queuedMs, preferLocal, localCanBuild, weights)"
                f" VALUES ({now_ms - age}, 1, 'b{age}', 0, 'd', 'n', 's', 'h', 'assigned', 0, false,"
                f" false, '{{}}')"
            )
            await session.execute(
                f"INSERT INTO {PLACEMENT_CANDIDATE_TABLE} (decisionId, storeId, chosen, failedHere)"
                f" SELECT max(id), 'local', false, 0 FROM {PLACEMENT_DECISION_TABLE}"
            )


async def _left(db: LocalStoreDB) -> list[Row]:
    return await db.fetchall(
        f"SELECT d.buildId, c.storeId FROM {PLACEMENT_CANDIDATE_TABLE} c"
        f" LEFT JOIN {PLACEMENT_DECISION_TABLE} d ON d.id = c.decisionId ORDER BY d.id"
    )


class TestTheSweep:
    async def test_it_takes_old_rows_in_chunks_and_keeps_young_ones(self, db: LocalStoreDB) -> None:
        hour = 3600_000
        await _old_rows(db, *(2 * hour + index for index in range(7)), 1, 0)

        assert await sweep_once(InstanceState(db), PlacementTraceSettings(max_age=3600.0, sweep_chunk=3)) == 7

        assert [tuple(row) for row in await _left(db)] == [("b1", "local"), ("b0", "local")]

    async def test_it_goes_on_when_older_rows_come_back(self, db: LocalStoreDB) -> None:
        """The trace is off here, and the first sweep finds empty tables."""
        settings = PlacementTraceSettings(enabled=False, max_age=1.0, sweep_interval=0.01)
        async with anyio.create_task_group() as tg:
            tg.start_soon(sweep_the_tables, InstanceState(db), settings)
            for _ in range(2):
                await anyio.sleep(0.05)
                await _old_rows(db, 3600_000)
                with anyio.fail_after(10):
                    while await _left(db):  # Polled: the sweep tells nobody.
                        await anyio.sleep(0.01)
            tg.cancel_scope.cancel()

    async def test_a_sweep_of_young_rows_takes_no_write_lock(
        self, db: LocalStoreDB, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        await _old_rows(db, 0)

        async def refused(*_: object, **__: object) -> None:
            raise AssertionError("a write transaction for nothing")

        monkeypatch.setattr(db, "run_write", refused)
        assert await sweep_once(InstanceState(db), PlacementTraceSettings()) == 0


class TestARepeat:
    def test_a_waiting_build_repeats_only_after_the_interval(self) -> None:
        trace = PlacementTrace(PlacementTraceSettings(repeat_interval=30.0))
        waiting = _decision(Outcome.WAITING)
        waiting.reason = "every candidate is at its build limit"

        assert trace.due(None, waiting)
        assert not trace.due((waiting.key, time.monotonic()), waiting)
        assert trace.due((waiting.key, time.monotonic() - 31), waiting)

    def test_a_new_reason_is_due_at_once(self) -> None:
        trace = PlacementTrace(PlacementTraceSettings())
        before = _decision(Outcome.WAITING)
        after = _decision(Outcome.WAITING)
        after.reason = "no store is a candidate now"

        assert trace.due((before.key, time.monotonic()), after)


class TestTheSetting:
    def test_off_by_default(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.delenv("PYNIXD_PLACEMENT_TRACE", raising=False)

        assert not PynixdSettings().placement_trace.enabled

    def test_the_environment_turns_it_on(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("PYNIXD_PLACEMENT_TRACE", '{"enabled": true}')

        assert PynixdSettings().placement_trace.enabled
