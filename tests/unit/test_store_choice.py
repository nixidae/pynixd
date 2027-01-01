"""Where a build goes: the local store ranks with the others, and delegation has a measured cost.

nixidae/nixidae#1001, and `preferLocalBuild` from nixidae/nixidae#947.
"""

from __future__ import annotations

import random
import time
from typing import TYPE_CHECKING, Any, cast, overload

import anyio
import pytest

from nix_daemon_protocol.ids import LOCAL_STORE_ID, BuildId, RequestId, StoreId
from nix_daemon_protocol.query_substitutable_paths import (
    QuerySubstitutablePathsRequest,
    QuerySubstitutablePathsResponse,
)
from nix_daemon_protocol.query_valid_paths import QueryValidPathsRequest, QueryValidPathsResponse
from pynixd.allocator import (
    SHORT_OF_DISK,
    UNSEEN_ROOM,
    BuildAllocator,
    CoreChoice,
    ExcludedStore,
    PreferLocal,
    RankedStore,
    RankedStores,
    TelemetryStoreRanker,
    choose_cores,
    explore_store,
    fit_memory,
    pick_store,
    prefer_room,
    score_store,
)
from pynixd.build_queue import BuildQueue
from pynixd.config import PlacementTraceSettings, StoreRankingSettings
from pynixd.connection import ClientConn
from pynixd.placement import MissingInputs, Placer, TransferEstimator, missing_inputs
from pynixd.placement_trace import PlacementTrace
from pynixd.psi import MemInfo, SystemHealth
from pynixd.scheduler import Scheduler
from pynixd.serde import BasicDerivation, BuildDerivationRequest, BuildMode, StorePath
from pynixd.substitutes import Substitutes
from pynixd.system_features import with_terms
from pynixd.terms import Terms
from pynixd_store.build_stats import (
    SPEED_TRANSFERS,
    BuildEstimate,
    BuildEstimateSource,
    ExpectedBytes,
    StoreEstimate,
    StoreLink,
    link_speed,
    measured_speed,
    slot_wait_seconds,
    transfer_seconds,
)
from pynixd_store.memory_model import MemoryModel
from tests._conftest.placement import (
    FakeBuild,
    FakeMonitor,
    FakeStore,
    FixedRanking,
    FixedRng,
    NoEstimates,
    Spawned,
    cpu,
    fake_placer,
    options,
)

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable, Mapping

    from pynixd.build_queue import QueuedBuild
    from pynixd.placement import Estimates
    from pynixd.wire import NixWriter
    from pynixd_store.build_stats import DerivationIdentity

REMOTE = StoreId("sg1-n1")
OTHER = StoreId("sg1-n2")
MB = 1_000_000


def _ranked(*store_ids: StoreId) -> list[RankedStore[FakeStore]]:
    return [RankedStore(store_id, 0.0, FakeStore(store_id)) for store_id in store_ids]


def _rank(transfer: dict[StoreId, float] | None = None) -> list[StoreId]:
    local = FakeStore(LOCAL_STORE_ID)
    stores = {LOCAL_STORE_ID: local, REMOTE: FakeStore(REMOTE)}
    ranker = TelemetryStoreRanker(StoreRankingSettings())
    allocator = BuildAllocator(stores, local, ranker)
    ranked = allocator.rank_stores(FakeBuild(), {}, transfer_seconds=transfer)
    return [candidate.store_id for candidate in ranked]


class TestTheTransferCost:
    def test_adds_both_directions_and_the_round_trip(self) -> None:
        link = StoreLink(send_bytes_per_s=10 * MB, receive_bytes_per_s=20 * MB, dispatch_ms=500)

        assert transfer_seconds(ExpectedBytes(inputs=100 * MB, pull=40 * MB), link) == pytest.approx(12.5)

    def test_an_unmeasured_store_has_no_cost(self) -> None:
        assert transfer_seconds(ExpectedBytes(inputs=100 * MB), StoreLink()) is None

    def test_a_known_round_trip_alone_is_a_cost(self) -> None:
        """A tiny build whose bytes were never measured still pays the dispatch."""
        assert transfer_seconds(ExpectedBytes(), StoreLink(dispatch_ms=300)) == pytest.approx(0.3)

    def test_the_setup_adds_to_every_delegation(self) -> None:
        link = StoreLink(send_bytes_per_s=10 * MB)

        assert transfer_seconds(ExpectedBytes(inputs=10 * MB), link, 1.0) == pytest.approx(2.0)
        assert transfer_seconds(ExpectedBytes(), StoreLink(), 1.0) == pytest.approx(1.0)
        assert StoreEstimate(build_ms=230, setup_seconds=1.0).total_seconds() == pytest.approx(1.23)


class TestTheSpeedOfALink:
    """Rows whose bytes had a clock, and older ones whose time has downloads in it. nixidae/nixidae#2492."""

    OLD = ((27 * MB, 62_000), (1000, 60_000))
    """0.43 MB/s, and a small one that looks like a start of a minute."""

    def test_a_download_before_the_send_does_not_slow_the_link(self) -> None:
        _, rate = link_speed(timed=[(27 * MB, 1000)], whole=self.OLD)
        assert rate == pytest.approx(27 * MB)

    def test_old_rows_alone_give_their_floor(self) -> None:
        """Never unknown: that ranks as free, and once sent 9.3 GB for a build of 0.3 s."""
        start_ms, rate = link_speed(timed=[], whole=self.OLD)
        assert start_ms is None
        assert rate == pytest.approx(27 * MB / 62)

    def test_one_small_row_does_not_slow_a_link_that_old_rows_know(self) -> None:
        _, rate = link_speed(timed=[(MB, 1000)], whole=[(300 * MB, 30_000)])
        assert rate == pytest.approx(10 * MB)

    def test_enough_timed_rows_leave_the_old_ones_out(self) -> None:
        whole = [(300 * MB, 30_000)]
        _, few = link_speed(timed=[(MB, 1000)] * (SPEED_TRANSFERS - 1), whole=whole)
        _, enough = link_speed(timed=[(MB, 1000)] * SPEED_TRANSFERS, whole=whole)
        assert few == pytest.approx(10 * MB)
        assert enough == pytest.approx(MB)

    def test_small_timed_rows_are_not_enough(self) -> None:
        _, rate = link_speed(timed=[(1000, 5)] * 100, whole=[(300 * MB, 30_000)])
        assert rate == pytest.approx(10 * MB)

    def test_no_row_leaves_it_unknown(self) -> None:
        assert link_speed(timed=[], whole=[]) == (None, None)


class TestTheSpeedOfTransfers:
    """A transfer waits about 2 s before its bytes flow, so a small one says nothing about the rate. #2337."""

    def test_small_transfers_give_the_start_and_large_ones_the_rate(self) -> None:
        transfers = [(1000, 2000)] * 60 + [(1000 * MB, 12_000)]

        start_ms, rate = measured_speed(transfers)
        assert start_ms == 2000
        assert rate == pytest.approx(100 * MB)

    def test_only_small_transfers_leave_the_rate_unknown(self) -> None:
        assert measured_speed([(1000, 2000), (3000, 4000)]) == (3000, None)

    def test_only_large_transfers_leave_the_start_unknown(self) -> None:
        start_ms, rate = measured_speed([(100 * MB, 1000)])
        assert start_ms is None
        assert rate == pytest.approx(100 * MB)

    def test_the_largest_transfers_decide(self) -> None:
        transfers = [(100 * MB, 1000)] * SPEED_TRANSFERS + [(2 * MB, 60_000)] * 30

        start_ms, rate = measured_speed(transfers)
        assert start_ms is None
        assert rate == pytest.approx(100 * MB)

    def test_large_transfers_quicker_than_a_start_give_a_rate_of_their_whole_time(self) -> None:
        start_ms, rate = measured_speed([(1000, 2000), (3 * MB, 1500)])
        assert start_ms == 2000
        assert rate == pytest.approx(2 * MB)

    def test_one_large_transfer_near_the_start_does_not_make_the_rate_absurd(self) -> None:
        """19 beat the start and one took 1 ms longer: 100 MB in 1 ms was 100 GB/s."""
        _, rate = measured_speed([(1000, 2000), *[(5 * MB, 1500)] * 19, (5 * MB, 2001)])

        assert rate == pytest.approx(100 * MB / 28.501)

    def test_no_transfer_leaves_both_unknown(self) -> None:
        assert measured_speed([]) == (None, None)

    def test_the_estimate_and_the_ranking_price_a_transfer_the_same(self) -> None:
        link = StoreLink(
            send_start_ms=1000, send_bytes_per_s=10 * MB, receive_start_ms=2000, receive_bytes_per_s=20 * MB
        )
        estimate = StoreEstimate(inputs_bytes=100 * MB, pull_bytes=40 * MB, link=link)

        assert estimate.ship_seconds == pytest.approx(11.0)
        assert estimate.pull_seconds == pytest.approx(4.0)
        assert transfer_seconds(ExpectedBytes(inputs=100 * MB, pull=40 * MB), link) == pytest.approx(15.0)

    def test_no_bytes_need_no_transfer_and_no_start(self) -> None:
        link = StoreLink(send_start_ms=1000, send_bytes_per_s=10 * MB)

        assert transfer_seconds(ExpectedBytes(inputs=0), link) == 0.0
        assert StoreEstimate(inputs_bytes=0, link=link).ship_seconds == 0.0

    def test_a_start_alone_prices_a_small_transfer_and_no_large_one(self) -> None:
        """Sends of 1 MB and more with none before them took 10 s in the median, and the start said 0.6 s."""
        link = StoreLink(send_start_ms=2000, receive_start_ms=2000)

        assert link.receive_seconds(1000) == pytest.approx(2.0)
        assert link.receive_seconds(MB) is None
        assert StoreEstimate(inputs_bytes=100 * MB, link=link).ship_seconds is None

    def test_a_rate_alone_prices_every_transfer(self) -> None:
        assert StoreLink(send_bytes_per_s=10 * MB).send_seconds(5 * MB) == pytest.approx(0.5)


@pytest.mark.parametrize(("setup", "expected"), [(1.0, [LOCAL_STORE_ID, REMOTE]), (0.0, [REMOTE, LOCAL_STORE_ID])])
def test_the_setup_keeps_a_trivial_build_local(setup: float, expected: list[StoreId]) -> None:
    """dynhetz, 2026-10-29: a trivial `runCommand` took 318 ms here and was
    expected at 230 ms on sg1, whose measured phases priced no round trip.
    All 20 of 20 went to sg1. nixidae/nixidae#1125."""
    local = FakeStore(LOCAL_STORE_ID)
    local.cpu_util = cpu(14.0)
    remote = FakeStore(REMOTE)
    remote.cpu_util = cpu(1.0)
    settings = StoreRankingSettings(time_penalty_per_second=50.0, cpu_reference_seconds=5.0)
    ranker = TelemetryStoreRanker(settings)
    allocator = BuildAllocator({LOCAL_STORE_ID: local, REMOTE: remote}, local, ranker)
    estimates = {
        LOCAL_STORE_ID: StoreEstimate(inputs_bytes=0, pull_bytes=0, build_ms=318),
        REMOTE: StoreEstimate(inputs_bytes=0, pull_bytes=0, build_ms=230, setup_seconds=setup),
    }

    ranked = allocator.rank_stores(FakeBuild(), {}, estimates=estimates, expected_build_seconds=0.318)

    assert [candidate.store_id for candidate in ranked] == expected


class TestTheLocalSlotWait:
    def test_is_the_soonest_end(self) -> None:
        assert slot_wait_seconds([(10_000, 100.0), (60_000, 100.0)], now=104.0) == pytest.approx(6.0)

    def test_a_build_past_its_estimate_ends_now(self) -> None:
        assert slot_wait_seconds([(1_000, 100.0)], now=200.0) == 0.0

    def test_no_estimate_is_no_answer(self) -> None:
        assert slot_wait_seconds([(None, 100.0)], now=101.0) is None


class TestTheRanking:
    def test_the_local_store_is_a_candidate(self) -> None:
        assert LOCAL_STORE_ID in _rank()

    def test_a_remote_wins_a_tie(self) -> None:
        """The local store was only a fallback, and an unmeasured world ranks as it did."""
        assert _rank() == [REMOTE, LOCAL_STORE_ID]

    def test_a_measured_transfer_puts_the_local_store_first(self) -> None:
        assert _rank({REMOTE: 5.0}) == [LOCAL_STORE_ID, REMOTE]


class TestTheMinimumScore:
    """With a minimum, load decides who is full, and a transfer cost only orders the stores.

    dynhetz, 2026-10-22: a runCommand over a 366 MB source waited 20 minutes
    in "scheduling". Its transfer cost put every idle sg1 builder below 0,
    and load put the local store there."""

    @staticmethod
    def _rank(*, utilization: float, busy: int = 0, transfer: dict[StoreId, float] | None = None) -> list[StoreId]:
        local = FakeStore(LOCAL_STORE_ID)
        local.no_schedule = True
        remote = FakeStore(REMOTE)
        remote.cpu_util = cpu(utilization)
        stores = {LOCAL_STORE_ID: local, REMOTE: remote}
        ranker = TelemetryStoreRanker(StoreRankingSettings(min_schedule_score=0.0))
        ranked = BuildAllocator(stores, local, ranker).rank_stores(
            FakeBuild(), {}, running_builds={REMOTE: busy}, transfer_seconds=transfer
        )
        return [candidate.store_id for candidate in ranked]

    def test_a_large_transfer_keeps_an_idle_store(self) -> None:
        assert self._rank(utilization=0.0, transfer={REMOTE: 50.0}) == [REMOTE]

    def test_load_still_drops_a_store(self) -> None:
        """Busy at 100 %: no CPU points, and a running build costs 50. Full is full."""
        assert self._rank(utilization=100.0, busy=1) == []

    def test_connections_without_builds_cost_nothing(self) -> None:
        """Client queries hold the local store's connections; they are no load. nixidae/nixidae#1125."""
        local = FakeStore(LOCAL_STORE_ID)
        local.cpu_util = cpu(0.0)
        local.in_flight = 9
        ranker = TelemetryStoreRanker(StoreRankingSettings())
        ranked = BuildAllocator({LOCAL_STORE_ID: local}, local, ranker).rank_stores(
            FakeBuild(), {}, running_builds={LOCAL_STORE_ID: 0}
        )
        assert [(candidate.store_id, candidate.score) for candidate in ranked] == [(LOCAL_STORE_ID, 100.0)]


class TestAStoreNobodyCanMonitor:
    """A builder that refuses SFTP and exec still builds, after every store
    pynixd can see. nixidae/nixidae#1016."""

    @staticmethod
    def _rank(*, busy: int, min_score: float = -10_000.0) -> list[StoreId]:
        local = FakeStore(LOCAL_STORE_ID)
        local.no_schedule = True
        seen = FakeStore(OTHER)
        seen.cpu_util = cpu(100.0)
        stores = {LOCAL_STORE_ID: local, REMOTE: FakeStore(REMOTE), OTHER: seen}
        ranker = TelemetryStoreRanker(StoreRankingSettings(min_schedule_score=min_score))
        ranked = BuildAllocator(stores, local, ranker).rank_stores(FakeBuild(), {}, running_builds={OTHER: busy})
        return [candidate.store_id for candidate in ranked]

    def test_ranks_under_a_fully_busy_monitored_store(self) -> None:
        assert self._rank(busy=3) == [OTHER, REMOTE]

    def test_still_gets_builds_under_the_minimum_score(self) -> None:
        """The monitored store falls under the minimum; the blind one stays."""
        assert self._rank(busy=3, min_score=-100.0) == [REMOTE]


class TestTheExpectedTime:
    """The whole build's expected seconds on each store, and the CPU points
    scaled by how long the build runs. nixidae/nixidae#1125: a 200 ms build on
    an idle local store went to sg1, where it took 600 ms."""

    @staticmethod
    def _rank(
        *,
        local_cpu: float,
        expected_build_seconds: float,
        time_penalty: float | None = 50.0,
        cpu_reference: float | None = 5.0,
    ) -> list[StoreId]:
        local = FakeStore(LOCAL_STORE_ID)
        local.cpu_util = cpu(local_cpu)
        remote = FakeStore(REMOTE)
        remote.cpu_util = cpu(0.0)
        settings = StoreRankingSettings(time_penalty_per_second=time_penalty, cpu_reference_seconds=cpu_reference)
        ranker = TelemetryStoreRanker(settings)
        ranked = BuildAllocator({LOCAL_STORE_ID: local, REMOTE: remote}, local, ranker)
        estimates = {
            LOCAL_STORE_ID: StoreEstimate(inputs_bytes=0, pull_bytes=0, build_ms=200),
            REMOTE: StoreEstimate(inputs_bytes=0, pull_bytes=0, build_ms=600),
        }
        return [
            candidate.store_id
            for candidate in ranked.rank_stores(
                FakeBuild(),
                {},
                estimates=estimates,
                expected_build_seconds=expected_build_seconds,
            )
        ]

    def test_a_short_build_stays_on_a_busier_local_store(self) -> None:
        assert self._rank(local_cpu=60.0, expected_build_seconds=0.2) == [LOCAL_STORE_ID, REMOTE]

    def test_a_long_build_goes_to_the_idle_store(self) -> None:
        assert self._rank(local_cpu=60.0, expected_build_seconds=30.0) == [REMOTE, LOCAL_STORE_ID]

    def test_without_the_cpu_scale_the_idle_cpu_wins(self) -> None:
        assert self._rank(local_cpu=60.0, expected_build_seconds=0.2, cpu_reference=None) == [REMOTE, LOCAL_STORE_ID]

    def test_without_the_time_cost_the_tie_goes_remote(self) -> None:
        assert self._rank(local_cpu=0.0, expected_build_seconds=0.2, time_penalty=None) == [REMOTE, LOCAL_STORE_ID]

    def test_the_threshold_reads_the_unscaled_load(self) -> None:
        """A full store stays full, however short the build."""
        busy = FakeStore(REMOTE)
        busy.cpu_util = cpu(100.0)
        settings = StoreRankingSettings(cpu_reference_seconds=5.0, min_schedule_score=0.0)

        terms = score_store(busy, settings, 1, 0, None, expected_build_seconds=0.1)

        assert terms.cpu_scale == pytest.approx(0.02)
        assert terms.load_score == pytest.approx(-50.0)
        assert not terms.passed

    def test_a_short_build_barely_feels_the_herd(self) -> None:
        """A burst of 20 trivial probes spread to sg1 once eight sat locally. nixidae/nixidae#1125."""
        store = FakeStore(REMOTE)
        store.cpu_util = cpu(0.0)
        settings = StoreRankingSettings(cpu_reference_seconds=5.0)

        alone = score_store(store, settings, 0, 0, None, expected_build_seconds=0.1)
        herded = score_store(store, settings, 0, 1, None, expected_build_seconds=0.1)

        assert herded.herd_points == pytest.approx(-100.0)
        assert herded.final_score - alone.final_score == pytest.approx(-2.0)


class TestPerCoreLoad:
    """A build costs one core's share of the CPU points. nixidae/nixidae#1125:
    at 50 and 100 points a build, a 16-core store took one build per pass."""

    @staticmethod
    def _store(cores: float | None) -> FakeStore:
        store = FakeStore(REMOTE)
        store.cpu_util = cpu(0.0)
        store.monitor = FakeMonitor(SystemHealth(cores=cores))
        return store

    def test_a_large_store_takes_a_build_per_core(self) -> None:
        settings = StoreRankingSettings(per_core_load=True, min_schedule_score=0.0)

        terms = score_store(self._store(16.0), settings, 8, 4, None)

        assert terms.concurrency_points == pytest.approx(-50.0)
        assert terms.herd_points == pytest.approx(-25.0)
        assert terms.passed

    def test_a_store_of_unknown_cores_keeps_the_fixed_prices(self) -> None:
        settings = StoreRankingSettings(per_core_load=True)

        terms = score_store(self._store(None), settings, 1, 1, None)

        assert terms.concurrency_points == pytest.approx(-settings.concurrency_penalty)
        assert terms.herd_points == pytest.approx(-settings.thundering_herd_penalty)


class TestLocalWinsTies:
    @staticmethod
    def _rank(*, local_wins_ties: bool) -> list[StoreId]:
        local = FakeStore(LOCAL_STORE_ID)
        stores = {LOCAL_STORE_ID: local, REMOTE: FakeStore(REMOTE)}
        settings = StoreRankingSettings(local_wins_ties=local_wins_ties)
        ranker = TelemetryStoreRanker(settings)
        allocator = BuildAllocator(stores, local, ranker)
        return [candidate.store_id for candidate in allocator.rank_stores(FakeBuild(), {})]

    def test_a_remote_wins_a_tie_by_default(self) -> None:
        assert self._rank(local_wins_ties=False) == [REMOTE, LOCAL_STORE_ID]

    def test_the_local_store_wins_a_tie_when_set(self) -> None:
        assert self._rank(local_wins_ties=True) == [LOCAL_STORE_ID, REMOTE]


class TestThePick:
    def test_takes_the_best_ranked(self) -> None:
        picked = pick_store(_ranked(REMOTE, LOCAL_STORE_ID), LOCAL_STORE_ID, local_slot_full=False)

        assert picked is not None
        assert picked.store_id == REMOTE

    def test_a_full_local_slot_passes_to_the_next_store(self) -> None:
        picked = pick_store(_ranked(LOCAL_STORE_ID, REMOTE), LOCAL_STORE_ID, local_slot_full=True)

        assert picked is not None
        assert picked.store_id == REMOTE


class TestExploration:
    """A store's estimate for a shape changes only when it builds that shape.
    dynhetz, 2026-10-29: the local `trace-probe` median stayed at 1.1 s after
    a fix made it 0.45 s, so 20 of 20 probes went to sg1. nixidae/nixidae#1125."""

    @staticmethod
    def _explore(*, draw: float, pick: float = 0.0, local_slot_full: bool = False) -> StoreId | None:
        ranked = _ranked(REMOTE, LOCAL_STORE_ID, OTHER)
        explored = explore_store(
            ranked, ranked[0], LOCAL_STORE_ID, local_slot_full=local_slot_full, share=0.1, draw=draw, pick=pick
        )
        return None if explored is None else explored.store_id

    def test_a_draw_over_the_share_keeps_the_best(self) -> None:
        assert self._explore(draw=0.1) is None

    def test_a_draw_under_the_share_takes_another_candidate(self) -> None:
        assert self._explore(draw=0.05, pick=0.0) == LOCAL_STORE_ID
        assert self._explore(draw=0.05, pick=0.99) == OTHER

    def test_never_a_full_local_slot(self) -> None:
        assert self._explore(draw=0.0, pick=0.0, local_slot_full=True) == OTHER

    def test_no_other_candidate_keeps_the_best(self) -> None:
        ranked = _ranked(REMOTE)
        assert (
            explore_store(ranked, ranked[0], LOCAL_STORE_ID, local_slot_full=False, share=1.0, draw=0.0, pick=0.0)
            is None
        )


class TestPreferLocalBuild:
    @staticmethod
    def _pick(*, wait: float | None, remote_seconds: float | None) -> StoreId | None:
        transfer = {} if remote_seconds is None else {REMOTE: remote_seconds}
        picked = pick_store(
            _ranked(REMOTE, OTHER),
            LOCAL_STORE_ID,
            local_slot_full=True,
            prefer_local=PreferLocal(wait_seconds=wait, transfer_seconds=transfer, weight=10.0),
        )
        return None if picked is None else picked.store_id

    def test_a_free_local_slot_wins_over_a_better_ranked_remote(self) -> None:
        picked = pick_store(
            _ranked(REMOTE, LOCAL_STORE_ID),
            LOCAL_STORE_ID,
            local_slot_full=False,
            prefer_local=PreferLocal(wait_seconds=None, transfer_seconds={}, weight=10.0),
        )

        assert picked is not None
        assert picked.store_id == LOCAL_STORE_ID

    def test_waits_while_the_wait_is_cheaper_than_the_weighted_delegation(self) -> None:
        assert self._pick(wait=19.0, remote_seconds=2.0) is None

    def test_delegates_once_the_wait_passes_the_weighted_delegation(self) -> None:
        assert self._pick(wait=21.0, remote_seconds=2.0) == REMOTE

    def test_waits_when_the_wait_is_unknown(self) -> None:
        """Nix waits for a local slot however long; with no estimate, so does pynixd."""
        assert self._pick(wait=None, remote_seconds=2.0) is None

    def test_waits_when_the_delegation_is_unmeasured(self) -> None:
        assert self._pick(wait=500.0, remote_seconds=None) is None

    def test_a_client_on_this_machine_waits_however_long(self) -> None:
        """`derivation-building-goal.cc:606`: Nix waits for the local slot. nixidae/nixidae#1259."""
        picked = pick_store(
            _ranked(REMOTE, OTHER),
            LOCAL_STORE_ID,
            local_slot_full=True,
            prefer_local=PreferLocal(
                wait_seconds=3600.0, transfer_seconds={REMOTE: 1.0}, weight=10.0, wait_for_local=True
            ),
        )

        assert picked is None


def _request(number: int, env: dict[str, str] | None = None) -> BuildDerivationRequest:
    return BuildDerivationRequest(
        drv_path=StorePath(path=f"/nix/store/{number:032d}-trivial.drv"),
        derivation=BasicDerivation(platform="x86_64-linux", builder="/bin/sh", env=env or {}),
        build_mode=BuildMode.NORMAL,
    )


def _remote_alone() -> FixedRanking:
    """The ranking when the local store is under pressure: the remote alone."""
    return FixedRanking.of(FakeStore(REMOTE))


async def _assign(env: dict[str, str]) -> Spawned:
    queue = BuildQueue()
    build_id, _ = await queue.enqueue(_request(1, env))
    spawned = Spawned()
    await fake_placer(queue, _remote_alone(), spawned).assign([queue.by_id[build_id]], {})
    return spawned


class TestALocalStoreUnderPressure:
    """Measured on dynhetz, 2026-10-21: PSI cpu some at 71 % put the local
    store under `min_schedule_score`. A `preferLocalBuild` derivation then
    waited for a local slot that no running build would free, and the
    deployed pynixd hung every `writeText`."""

    @pytest.mark.anyio
    async def test_still_takes_a_prefer_local_build(self) -> None:
        """Nix ignores load for `preferLocalBuild`: a free slot is enough."""
        spawned = await _assign({"preferLocalBuild": "1"})

        assert spawned.stores == [LOCAL_STORE_ID]

    @pytest.mark.anyio
    async def test_leaves_other_builds_to_the_ranking(self) -> None:
        spawned = await _assign({})

        assert spawned.stores == [REMOTE]


class BrokenEstimate(NoEstimates):
    """The estimate raises for one build, as a database or a bad derivation can."""

    def __init__(self, broken: BuildId) -> None:
        self.broken = broken

    async def transfer_seconds(self, build: QueuedBuild) -> dict[StoreId, float]:
        if build.build_id == self.broken:
            raise RuntimeError("an estimate that raises")
        return {}


class TestOneBrokenBuild:
    """`Scheduler.start` caught a failure of the whole pass, and the next
    pass met the same build first. So one such build held every other
    build pending for good. nixidae/nixidae#1003."""

    @pytest.mark.anyio
    async def test_fails_alone_and_the_pass_goes_on(self) -> None:
        queue = BuildQueue()
        broken, broken_future = await queue.enqueue(_request(1))
        healthy, _ = await queue.enqueue(_request(2))
        spawned = Spawned()
        placer = fake_placer(queue, _remote_alone(), spawned, estimator=BrokenEstimate(broken))

        await placer.assign([queue.by_id[broken], queue.by_id[healthy]], {})

        assert spawned.stores == [REMOTE]
        assert queue.by_id[healthy].is_building
        assert "an estimate that raises" in str(broken_future.result().result.error_msg)


def _blocked_alone(blocked: BuildId) -> FixedRanking:
    """The first build's builders are all under `min_schedule_score`; the second's are not."""
    remote = RankedStore(REMOTE, 0.0, FakeStore(REMOTE))
    return FixedRanking(lambda build: [] if build.build_id == blocked else [remote])


@pytest.mark.anyio
async def test_a_build_whose_builders_are_full_does_not_hold_back_the_next() -> None:
    """Full is full: the first build waits, and the queue is not FIFO behind it.
    User's design, 2026-10-22."""
    queue = BuildQueue()
    blocked, _ = await queue.enqueue(_request(1))
    other, _ = await queue.enqueue(_request(2))
    spawned = Spawned()

    waiting = await fake_placer(queue, _blocked_alone(blocked), spawned).assign(
        [queue.by_id[blocked], queue.by_id[other]], {}
    )

    assert spawned.stores == [REMOTE]
    assert queue.by_id[other].is_building
    assert [build.build_id for build in waiting] == [blocked]


class WakingScheduler:
    """Enough of `Scheduler` for `schedule` and `on_sample`: the loop around the placer, not placement."""

    def __init__(self, queue: BuildQueue, blocked: BuildId) -> None:
        self.queue = queue
        self.placer = fake_placer(queue, _blocked_alone(blocked), Spawned())
        self.stores: dict[StoreId, FakeStore] = {}
        self.builds_waiting = False
        self.triggered = 0

    def _filter_schedulable(self, pending: list[QueuedBuild]) -> tuple[list[QueuedBuild], dict[StoreId, int]]:
        return pending, {}

    def _update_store_metrics(self) -> None:
        return

    def _passed(self) -> None:
        return

    def trigger(self) -> None:
        self.triggered += 1


@pytest.mark.anyio
async def test_a_sample_wakes_a_build_that_waits_for_a_store() -> None:
    """A store that comes back by its figures alone triggered no pass, so
    the build waited for an unrelated event. Found by the handover test,
    2026-10-22. nixidae/nixidae#1016."""
    queue = BuildQueue()
    blocked, _ = await queue.enqueue(_request(1))
    scheduler = WakingScheduler(queue, blocked)

    await Scheduler.schedule(cast("Any", scheduler))
    Scheduler.on_sample(cast("Any", scheduler), SystemHealth())

    assert scheduler.builds_waiting
    assert scheduler.triggered == 1

    await queue.fail(blocked, "gone")
    await Scheduler.schedule(cast("Any", scheduler))
    Scheduler.on_sample(cast("Any", scheduler), SystemHealth())

    assert not scheduler.builds_waiting
    assert scheduler.triggered == 1, "with nothing waiting a sample costs no pass"


def _two_remotes() -> FixedRanking:
    """REMOTE first and OTHER second."""
    return FixedRanking.of(FakeStore(REMOTE), FakeStore(OTHER))


@pytest.mark.anyio
async def test_a_retry_goes_to_a_store_the_build_has_not_failed_on() -> None:
    """sg1-n1 failed one missing input three times running. nixidae/nixidae#1015."""
    queue = BuildQueue()
    build_id, _ = await queue.enqueue(_request(1))
    queue.by_id[build_id].reset_for_retry(REMOTE, "getting status of ...: No such file or directory")
    spawned = Spawned()

    await fake_placer(queue, _two_remotes(), spawned).assign([queue.by_id[build_id]], {})

    assert spawned.stores == [OTHER]


GIB = 1024 * 1024 * 1024
MIB = 1024 * 1024


def _with_memory(store_id: StoreId, available: int | None) -> RankedStore[FakeStore]:
    """A candidate whose monitor reports *available* bytes, or no monitor at all."""
    store = FakeStore(store_id)
    if available is not None:
        meminfo = MemInfo(mem_total=64 * GIB // 1024, mem_available=available // 1024)
        store.monitor = FakeMonitor(SystemHealth(meminfo=meminfo))
    return RankedStore(store_id, 0.0, store)


class TestTheMemoryFit:
    """A build's expected peak against each store's room. User's design, nixidae/nixidae#1187."""

    def test_leaves_out_a_store_short_of_memory(self) -> None:
        fit = fit_memory([_with_memory(REMOTE, 1 * GIB), _with_memory(OTHER, 8 * GIB)], 2 * GIB, {})

        assert [c.store_id for c in fit.stores] == [OTHER]
        assert fit.short == {REMOTE: "1024 MiB free for an expected peak of 2048 MiB"}
        assert fit.reason is None

    def test_counts_what_running_builds_reserve(self) -> None:
        fit = fit_memory([_with_memory(REMOTE, 4 * GIB), _with_memory(OTHER, 8 * GIB)], 2 * GIB, {REMOTE: 3 * GIB})

        assert [c.store_id for c in fit.stores] == [OTHER]

    def test_an_unmeasured_store_fits(self) -> None:
        fit = fit_memory([_with_memory(REMOTE, None), _with_memory(OTHER, 1 * GIB)], 2 * GIB, {})

        assert [c.store_id for c in fit.stores] == [REMOTE]

    def test_no_estimate_keeps_every_candidate(self) -> None:
        ranked = [_with_memory(REMOTE, 1 * GIB), _with_memory(OTHER, 8 * GIB)]

        assert fit_memory(ranked, None, {}).stores == ranked

    def test_a_small_build_needs_only_the_free_memory(self) -> None:
        """What running builds reserve is what they may still grow by; a build under the headroom is within it."""
        fit = fit_memory(
            [_with_memory(REMOTE, 4 * GIB), _with_memory(OTHER, 2 * GIB)],
            104 * MIB,
            {REMOTE: 20 * GIB},
            small_bytes=GIB,
        )

        assert [c.store_id for c in fit.stores] == [REMOTE, OTHER]
        assert fit.short == {}

    def test_a_small_build_still_needs_its_peak_free(self) -> None:
        fit = fit_memory([_with_memory(REMOTE, 64 * MIB), _with_memory(OTHER, 4 * GIB)], 104 * MIB, {}, small_bytes=GIB)

        assert [c.store_id for c in fit.stores] == [OTHER]

    def test_a_large_build_counts_the_reservations(self) -> None:
        fit = fit_memory(
            [_with_memory(REMOTE, 4 * GIB), _with_memory(OTHER, 8 * GIB)], 2 * GIB, {REMOTE: 3 * GIB}, small_bytes=GIB
        )

        assert [c.store_id for c in fit.stores] == [OTHER]

    def test_with_no_fit_the_most_room_goes_first(self) -> None:
        """A build never waits on an estimate."""
        fit = fit_memory([_with_memory(REMOTE, 1 * GIB), _with_memory(OTHER, 3 * GIB)], 4 * GIB, {})

        assert [c.store_id for c in fit.stores] == [OTHER, REMOTE]
        assert fit.short == {}
        assert fit.reason == "no candidate has memory for an expected peak of 4096 MiB; the most room goes first"

    @pytest.mark.parametrize(
        ("rooms", "seconds", "kept"),
        [
            pytest.param((3, 9, 10), (0, 0, 0), [1, 2], id="a store known to have little"),
            pytest.param((9, 3, 10), (0, 0, 0), [0, 2], id="also behind the first, for the draw to explore"),
            pytest.param((2, 7, 3), (0, 0, 0), [0, 1, 2], id="nobody has enough, so the ranking stays"),
            pytest.param((3, None, 2), (0, 0, 0), [0, 1, 2], id="a store with no figure takes no place"),
            pytest.param((None, 3, 8), (0, 0, 0), [0, 2], id="and keeps its own"),
            pytest.param((3, 9), (0, None), [0, 1], id="nor does one that may not take the build"),
            pytest.param((3, 9), (0, 61), [0, 1], id="nor one that costs a minute more"),
            pytest.param((3, 9), (100, 160), [1], id="the price counts against that of the first"),
            pytest.param((3, 9, 9), (0, 61, 60), [2, 1], id="the one that is cheap enough comes first"),
            pytest.param((3, None, 9), (0, 0, 40), [2, 1], id="before one with no figure"),
        ],
    )
    def test_a_build_with_no_history_leaves_the_stores_with_little_room(
        self, rooms: tuple[int | None, ...], seconds: tuple[float | None, ...], kept: list[int]
    ) -> None:
        ranked = [_with_memory(StoreId(f"s{n}"), None) for n in range(len(rooms))]
        room = {StoreId(f"s{n}"): None if free is None else free * GIB for n, free in enumerate(rooms)}
        price = {StoreId(f"s{n}"): one for n, one in enumerate(seconds) if one is not None}

        fit = prefer_room(ranked, room, price, price, UNSEEN_ROOM)

        assert fit.stores == [ranked[n] for n in kept]
        assert fit.short.keys() == {c.store_id for c in ranked} - {c.store_id for c in fit.stores}


class AllPriced(NoEstimates):
    """The inputs of each build cost 1 s on OTHER."""

    async def transfer_seconds(self, build: QueuedBuild) -> dict[StoreId, float]:
        build.inputs_measured.add(OTHER)
        return {OTHER: 1.0}


async def _first_of_its_name(
    change: Callable[[QueuedBuild], None] = lambda _build: None,
    *,
    request: BuildDerivationRequest | None = None,
    seconds: int | None = None,
    low: StoreId = REMOTE,
    high: StoreId = OTHER,
    explore: bool = False,
    estimator: Estimates | None = None,
) -> Spawned:
    """One build, where *low* ranks first with 3 GiB of room, before *high* with 63."""
    queue = BuildQueue()
    build_id, _ = await queue.enqueue(request or _request(1), expected_duration=seconds)
    change(queue.by_id[build_id])
    ranked = [_with_memory(low, 3 * GIB), _with_memory(high, 63 * GIB)]
    spawned = Spawned()
    placer = fake_placer(
        queue,
        FixedRanking(lambda _build: list(ranked)),
        spawned,
        settings=StoreRankingSettings(explore_share=1.0 if explore else 0.0),
        rng=FixedRng(0.0),
        estimator=estimator or AllPriced(),
    )
    await placer.assign([queue.by_id[build_id]], {})
    return spawned


@pytest.mark.anyio
@pytest.mark.parametrize("explore", [False, True])
async def test_a_build_with_no_history_goes_where_memory_is(explore: bool) -> None:
    assert (await _first_of_its_name(explore=explore)).stores == [OTHER]


@pytest.mark.anyio
async def test_a_build_with_no_history_leaves_for_the_local_store_too() -> None:
    assert (await _first_of_its_name(high=LOCAL_STORE_ID)).stores == [LOCAL_STORE_ID]


@pytest.mark.anyio
@pytest.mark.parametrize("seconds", [0, 200_000])
async def test_a_build_with_a_time_and_no_peak_keeps_its_ranking(seconds: int) -> None:
    """Most of these are too short for a sample of their memory."""
    assert (await _first_of_its_name(seconds=seconds)).stores == [REMOTE]


@pytest.mark.anyio
async def test_a_limit_from_a_rule_is_all_the_room_that_a_build_with_no_history_needs() -> None:
    limited = with_terms(_request(1), Terms(memory=2 * GIB))
    assert (await _first_of_its_name(request=limited)).stores == [REMOTE]


@pytest.mark.anyio
async def test_a_prefer_local_build_with_no_history_does_not_wait_for_room() -> None:
    request = _request(1, {"preferLocalBuild": "1"})
    assert (await _first_of_its_name(request=request, low=LOCAL_STORE_ID)).stores == [LOCAL_STORE_ID]


@pytest.mark.anyio
async def test_a_store_that_failed_the_build_pushes_no_untried_one_out() -> None:
    assert (await _first_of_its_name(lambda build: build.store_failures.update({OTHER: 1}))).stores == [REMOTE]


@pytest.mark.anyio
async def test_a_store_that_did_not_answer_for_its_price_pushes_nobody_out() -> None:
    assert (await _first_of_its_name(lambda build: build.unanswered.add(OTHER))).stores == [REMOTE]


@pytest.mark.anyio
async def test_a_store_whose_price_is_not_known_pushes_nobody_out() -> None:
    assert (await _first_of_its_name(estimator=NoEstimates())).stores == [REMOTE]


@pytest.mark.anyio
async def test_a_full_local_slot_of_the_client_pushes_nobody_out() -> None:
    """The local store has the room, and this client may build nothing more there: the build would wait."""
    queue = BuildQueue()
    request = RequestId(1)
    running_id, _ = await queue.enqueue(_request(2), from_goal_path=True, goal_request_id=request, options=options(1))
    running = queue.by_id[running_id]
    running.assigned_store_id = LOCAL_STORE_ID
    running.worker = anyio.CancelScope()
    build_id, _ = await queue.enqueue(_request(1), from_goal_path=True, goal_request_id=request, options=options(1))
    ranked = [_with_memory(REMOTE, 3 * GIB), _with_memory(LOCAL_STORE_ID, 63 * GIB)]
    spawned = Spawned()

    await fake_placer(queue, FixedRanking(lambda _build: list(ranked)), spawned).assign([queue.by_id[build_id]], {})

    assert spawned.stores == [REMOTE]


@pytest.mark.anyio
async def test_a_burst_with_no_history_does_not_fill_the_one_store_with_room() -> None:
    """Each build counts as 8 GiB there until the store has had a minute to show what it holds, one with a limit as
    that."""
    queue = BuildQueue()
    builds = [queue.by_id[(await queue.enqueue(_request(n)))[0]] for n in range(6)]
    ranked = [_with_memory(REMOTE, 3 * GIB), _with_memory(OTHER, 30 * GIB)]
    spawned = Spawned()
    placer = fake_placer(queue, FixedRanking(lambda _build: list(ranked)), spawned, estimator=AllPriced())
    for build in builds[:4]:
        await placer.assign([build], {})
    assert spawned.stores == [OTHER, OTHER, OTHER, REMOTE]

    for build in builds[:3]:
        build.started_at = time.monotonic() - 30
    await placer.assign([builds[4]], {})
    assert spawned.stores[4:] == [REMOTE]

    builds[0].started_at = time.monotonic() - 61
    await placer.assign([builds[5]], {})
    assert spawned.stores[5:] == [OTHER]


@pytest.mark.anyio
async def test_a_running_build_with_a_limit_counts_as_its_limit() -> None:
    queue = BuildQueue()
    limited = [queue.by_id[(await queue.enqueue(with_terms(_request(n), Terms(memory=GIB))))[0]] for n in range(4)]
    last = queue.by_id[(await queue.enqueue(_request(4)))[0]]
    for build in limited:
        build.assigned_store_id, build.worker = OTHER, anyio.CancelScope()
    ranked = [_with_memory(REMOTE, 3 * GIB), _with_memory(OTHER, 12 * GIB)]
    spawned = Spawned()

    placer = fake_placer(queue, FixedRanking(lambda _build: list(ranked)), spawned, estimator=AllPriced())
    await placer.assign([last], {})

    assert spawned.stores == [OTHER]


@pytest.mark.anyio
async def test_a_second_large_build_goes_where_memory_is_left() -> None:
    """The first 3 GiB build reserves its peak on REMOTE, so the second leaves for OTHER."""
    queue = BuildQueue()
    first, _ = await queue.enqueue(_request(1))
    second, _ = await queue.enqueue(_request(2))
    for build_id in (first, second):
        queue.by_id[build_id].memory_model = MemoryModel(3.0 * GIB, 0.0)
    # REMOTE first; each remote has 4 GiB available.
    ranked = [_with_memory(REMOTE, 4 * GIB), _with_memory(OTHER, 4 * GIB)]
    spawned = Spawned()

    await fake_placer(queue, FixedRanking(lambda _build: list(ranked)), spawned).assign(
        [queue.by_id[first], queue.by_id[second]], {}
    )

    assert spawned.stores == [REMOTE, OTHER]


@pytest.mark.anyio
async def test_each_store_gets_the_cores_its_memory_holds() -> None:
    """The same derivation gets 30 cores where 62 GiB are free and 7 where 16 GiB are. nixidae/nixidae#1558.

    The first build's reservation leaves REMOTE too little for the second even at 1 core, so it goes to OTHER.
    """
    queue = BuildQueue()
    builds = [(await queue.enqueue(_request(n)))[0] for n in (1, 2)]
    for build_id in builds:
        queue.by_id[build_id].memory_model = MemoryModel(2.0 * GIB, 2.0 * GIB)
    roomy, starved = _with_memory(REMOTE, 63 * GIB), _with_memory(OTHER, 17 * GIB)
    for candidate in (roomy, starved):
        candidate.store.cores = 64
    spawned = Spawned()
    placer = fake_placer(queue, FixedRanking(lambda _build: [roomy, starved]), spawned)

    await placer.assign([queue.by_id[build_id] for build_id in builds], {})

    assert spawned.stores == [REMOTE, OTHER]
    assert [queue.by_id[b].cores_cap for b in builds] == [30, 7]
    assert [queue.by_id[b].expected_peak_bytes for b in builds] == [62 * GIB, 16 * GIB]


@pytest.mark.anyio
@pytest.mark.parametrize(("limit", "store", "peak"), [(None, OTHER, 42 * GIB), (10 * GIB, REMOTE, 10 * GIB)])
async def test_a_build_needs_no_more_room_than_its_own_limit(limit: int | None, store: StoreId, peak: int) -> None:
    queue = BuildQueue()
    build_id, _ = await queue.enqueue(with_terms(_request(1), Terms(memory=limit)))
    build = queue.by_id[build_id]
    build.memory_model = MemoryModel(40.0 * GIB, 2.0 * GIB)
    small, large = _with_memory(REMOTE, 17 * GIB), _with_memory(OTHER, 63 * GIB)
    for candidate in (small, large):
        candidate.store.cores = 1
    spawned = Spawned()

    await fake_placer(queue, FixedRanking(lambda _build: [small, large]), spawned).assign([build], {})

    assert spawned.stores == [store]
    assert build.expected_peak_bytes == peak


@pytest.mark.anyio
@pytest.mark.parametrize("model", [None, MemoryModel(2.0 * GIB, 0.0)], ids=["unmodelled", "modelled"])
async def test_a_store_s_declared_cores_are_sent(model: MemoryModel | None) -> None:
    """A builder whose Nix says `cores = 8` gets a cap of 8, though the client's `cores = 0` would override it.

    sg1's nodes declare 8 cores on 48 CPUs and cap the daemon's memory for that. nixidae/nixidae#1568.
    """
    queue = BuildQueue()
    build_id, _ = await queue.enqueue(_request(1))
    queue.by_id[build_id].memory_model = model
    node = _with_memory(REMOTE, 63 * GIB)
    node.store.cores = 8
    node.store.build_cores = 8
    spawned = Spawned()

    await fake_placer(queue, FixedRanking(lambda _build: [node]), spawned).assign([queue.by_id[build_id]], {})

    assert queue.by_id[build_id].cores_cap == 8


@pytest.mark.parametrize(
    ("model", "room", "client", "killed", "choice"),
    [
        pytest.param(MemoryModel(2.0 * GIB, 2.0 * GIB), 18 * GIB, None, None, CoreChoice(8, 18 * GIB), id="fits-8"),
        pytest.param(MemoryModel(2.0 * GIB, 2.0 * GIB), 999 * GIB, None, None, CoreChoice(None, 130 * GIB), id="all"),
        pytest.param(MemoryModel(2.0 * GIB, 2.0 * GIB), 999 * GIB, 4, None, CoreChoice(None, 10 * GIB), id="client"),
        pytest.param(MemoryModel(2.0 * GIB, 2.0 * GIB), 999 * GIB, None, 16, CoreChoice(16, 34 * GIB), id="killed"),
        pytest.param(MemoryModel(2.0 * GIB, 2.0 * GIB), 1 * GIB, None, None, CoreChoice(1, 4 * GIB), id="no-fit"),
        pytest.param(MemoryModel(2.0 * GIB, 2.0 * GIB), None, None, None, CoreChoice(None, 130 * GIB), id="unmeasured"),
        pytest.param(None, 18 * GIB, None, 16, CoreChoice(16, None), id="no-model"),
        pytest.param(MemoryModel(2.0 * GIB, 2.0 * GIB), 999 * GIB, 96, None, CoreChoice(64, 130 * GIB), id="too-many"),
        pytest.param(MemoryModel(2.0 * GIB, 2.0 * GIB), None, 96, None, CoreChoice(64, 130 * GIB), id="too-many-here"),
    ],
)
def test_the_cores_a_store_gets(
    model: MemoryModel | None, room: int | None, client: int | None, killed: int | None, choice: CoreChoice
) -> None:
    assert choose_cores(model, room, 64, client, killed) == choice


@pytest.mark.parametrize(("draw", "expected"), [(0.0, OTHER), (0.5, REMOTE)])
@pytest.mark.anyio
async def test_an_exploration_draw_sends_the_build_past_the_best(draw: float, expected: StoreId) -> None:
    queue = BuildQueue()
    build_id, _ = await queue.enqueue(_request(1))
    spawned = Spawned()
    placer = fake_placer(
        queue, _two_remotes(), spawned, settings=StoreRankingSettings(explore_share=0.1), rng=FixedRng(draw)
    )

    await placer.assign([queue.by_id[build_id]], {})

    assert spawned.stores == [expected]


HOUR = 3600


class Measured(NoEstimates):
    """The local store's rows end at *ages* before now, in seconds; a store with none was never measured."""

    def __init__(self, ages: Mapping[StoreId, float]) -> None:
        self.ages = ages

    async def transfer_seconds(self, build: QueuedBuild) -> dict[StoreId, float]:
        now = time.time()
        for store_id, age in self.ages.items():
            build.estimates[store_id] = StoreEstimate(build_ms=1000, measured_at=int(now - age))
        return {}


async def _explore(
    ages: Mapping[StoreId, float],
    *,
    builds: int = 1,
    env: Mapping[int, dict[str, str]] | None = None,
    ranking: FixedRanking | None = None,
    rng: random.Random | None = None,
    share: float = 1.0,
    estimator: NoEstimates | None = None,
) -> list[StoreId]:
    """Where *builds* of one shape go in one pass, each drawn for exploration."""
    queue = BuildQueue()
    ids = [(await queue.enqueue(_request(n, (env or {}).get(n))))[0] for n in range(1, builds + 1)]
    spawned = Spawned()
    placer = fake_placer(
        queue,
        ranking or _two_remotes(),
        spawned,
        settings=StoreRankingSettings(explore_share=share),
        estimator=estimator or Measured(ages),
        rng=rng or FixedRng(0.0),
    )
    await placer.assign([queue.by_id[build_id] for build_id in ids], {})
    return spawned.stores


@pytest.mark.parametrize(
    ("ages", "expected"),
    [
        pytest.param({OTHER: 23 * HOUR}, REMOTE, id="new"),
        pytest.param({OTHER: 25 * HOUR}, OTHER, id="old"),
        pytest.param({REMOTE: HOUR}, OTHER, id="never-measured"),
        pytest.param({OTHER: -30 * 24 * HOUR}, OTHER, id="in-the-future"),
    ],
)
@pytest.mark.anyio
async def test_exploration_goes_only_where_the_estimate_is_old(
    ages: Mapping[StoreId, float], expected: StoreId
) -> None:
    """Half of dynhetz's explored builds went where the shape was built under 6 minutes before. nixidae/nixidae#2337."""
    assert await _explore(ages) == [expected]


class Priced(NoEstimates):
    """Each store has the estimate given for it."""

    def __init__(self, estimates: Mapping[StoreId, StoreEstimate]) -> None:
        self.estimates = estimates

    async def transfer_seconds(self, build: QueuedBuild) -> dict[StoreId, float]:
        build.estimates.update(self.estimates)
        return {}


LINK = StoreLink(send_bytes_per_s=1_000_000, receive_bytes_per_s=1_000_000)
A_SECOND = StoreEstimate(inputs_bytes=0, pull_bytes=0, build_ms=1000)
AN_HOUR_MS = 3_600_000


@pytest.mark.parametrize(
    ("chosen", "other", "expected"),
    [
        pytest.param(A_SECOND, StoreEstimate(setup_seconds=1.0), REMOTE, id="as-long"),
        pytest.param(A_SECOND, StoreEstimate(setup_seconds=0.9), OTHER, id="just-below"),
        pytest.param(A_SECOND, StoreEstimate(setup_seconds=0.9, build_ms=AN_HOUR_MS), OTHER, id="slow-build"),
        pytest.param(A_SECOND, StoreEstimate(inputs_bytes=2_000_000, link=LINK), REMOTE, id="inputs"),
        pytest.param(A_SECOND, StoreEstimate(pull_bytes=2_000_000, link=LINK), REMOTE, id="outputs"),
        pytest.param(A_SECOND, StoreEstimate(inputs_bytes=2_000_000), OTHER, id="unknown-speed"),
        pytest.param(A_SECOND, StoreEstimate(link=StoreLink(dispatch_ms=AN_HOUR_MS)), OTHER, id="dispatch"),
        pytest.param(
            StoreEstimate(inputs_bytes=0, pull_bytes=0),
            StoreEstimate(setup_seconds=1.0),
            OTHER,
            id="chosen-never-built",
        ),
        pytest.param(
            StoreEstimate(pull_bytes=0, build_ms=1000),
            StoreEstimate(setup_seconds=60),
            OTHER,
            id="chosen-inputs-unknown",
        ),
        pytest.param(
            StoreEstimate(inputs_bytes=0, build_ms=1000),
            StoreEstimate(setup_seconds=60),
            OTHER,
            id="chosen-pull-unknown",
        ),
    ],
)
@pytest.mark.anyio
async def test_a_store_that_loses_with_no_build_time_is_not_explored(
    chosen: StoreEstimate, other: StoreEstimate, expected: StoreId
) -> None:
    """Inputs of 169 s went to a store to measure a build of 1.3 s. nixidae/nixidae#2433."""
    assert await _explore({}, estimator=Priced({REMOTE: chosen, OTHER: other})) == [expected]


@pytest.mark.anyio
async def test_exploration_keeps_its_share_when_one_store_is_old() -> None:
    third = StoreId("third")
    ranking = FixedRanking.of(FakeStore(REMOTE), FakeStore(OTHER), FakeStore(third))
    rng = random.Random(1)  # noqa: S311 -- a fixed sequence, no secret

    placed = [
        (await _explore({OTHER: HOUR, third: 25 * HOUR}, ranking=ranking, rng=rng, share=0.1))[0] for _ in range(1000)
    ]

    assert OTHER not in placed
    assert 70 <= placed.count(third) <= 130


@pytest.mark.anyio
async def test_a_burst_of_one_shape_explores_once_at_a_time() -> None:
    assert await _explore({}, builds=3) == [OTHER, REMOTE, REMOTE]


@pytest.mark.anyio
async def test_another_shape_explores_beside_it() -> None:
    assert await _explore({}, builds=2, env={2: {"pname": "another"}}) == [OTHER, OTHER]


@pytest.mark.anyio
async def test_a_machine_of_a_pool_is_not_explored() -> None:
    """Its id is new each time, so it always looks unmeasured, and what the build teaches ends with it."""
    ranking = FixedRanking.of(FakeStore(REMOTE), FakeStore(OTHER, pool="big"))

    assert await _explore({}, ranking=ranking) == [REMOTE]


@pytest.mark.anyio
async def test_a_store_that_failed_the_build_is_not_explored() -> None:
    queue = BuildQueue()
    build_id, _ = await queue.enqueue(_request(1))
    queue.by_id[build_id].reset_for_retry(OTHER, "getting status of ...: No such file or directory")
    spawned = Spawned()
    placer = fake_placer(
        queue, _two_remotes(), spawned, settings=StoreRankingSettings(explore_share=1.0), rng=FixedRng(0.0)
    )

    await placer.assign([queue.by_id[build_id]], {})

    assert spawned.stores == [REMOTE]


class Records:
    """A history where each store's own estimate has the age that *measured_at* names."""

    reads_at_once = 6

    def __init__(self, measured_at: Mapping[str, int]) -> None:
        self.measured_at = measured_at

    async def expected_build_ms_on(self, identity: DerivationIdentity, store_id: str) -> BuildEstimate:
        del identity
        return BuildEstimate(1000, BuildEstimateSource.SHAPE_ON_STORE, self.measured_at[store_id])

    async def expected_bytes(self, identity: DerivationIdentity, store_id: str, *, local_id: str) -> ExpectedBytes:
        del identity, store_id, local_id
        return ExpectedBytes()

    async def store_link(self, store_id: str, *, pool: str | None = None) -> StoreLink:
        del pool
        del store_id
        return StoreLink()


@pytest.mark.anyio
async def test_each_store_s_estimate_carries_its_age() -> None:
    queue = BuildQueue()
    build_id, _ = await queue.enqueue(_request(1))
    build = queue.by_id[build_id]
    remote = cast("Any", FakeStore(REMOTE))
    remote.store = remote.builds_into = remote
    remote.setup_seconds = None
    estimator = TransferEstimator(
        cast("Any", FakeStore(LOCAL_STORE_ID)),
        lambda: cast("Any", Records({LOCAL_STORE_ID: 5, REMOTE: 7})),
        lambda: {REMOTE: remote},
        StoreRankingSettings(time_penalty_per_second=1.0),
        PlacementTrace(PlacementTraceSettings()),
    )

    await estimator.transfer_seconds(build)

    assert {store_id: e.measured_at for store_id, e in build.estimates.items()} == {LOCAL_STORE_ID: 5, REMOTE: 7}


@pytest.mark.anyio
async def test_a_prefer_local_build_is_never_explored() -> None:
    queue = BuildQueue()
    build_id, _ = await queue.enqueue(_request(1, {"preferLocalBuild": "1"}))
    spawned = Spawned()
    placer = fake_placer(
        queue, _remote_alone(), spawned, settings=StoreRankingSettings(explore_share=1.0), rng=FixedRng(0.0)
    )

    await placer.assign([queue.by_id[build_id]], {})

    assert spawned.stores == [LOCAL_STORE_ID]


class RoundTripOnly(NoEstimates):
    """A delegation's round trip is 0.3 s; the inputs' cost is measured when *measured*."""

    def __init__(self, *, measured: bool) -> None:
        self.measured = measured

    async def transfer_seconds(self, build: QueuedBuild) -> dict[StoreId, float]:
        if self.measured:
            build.inputs_measured.add(REMOTE)
        return {REMOTE: 0.3}


async def _assign_prefer_local(*, measured: bool, from_this_machine: bool = False) -> Spawned:
    """The local slot of the client's `-j1` is held by its own build, expected to end in 100 s."""
    queue = BuildQueue()
    request = RequestId(1)
    running_id, _ = await queue.enqueue(_request(2), from_goal_path=True, goal_request_id=request, options=options(1))
    running = queue.by_id[running_id]
    running.assigned_store_id = LOCAL_STORE_ID
    running.worker = anyio.CancelScope()
    running.started_at = time.monotonic()
    running.expected_duration = 100_000
    client = ClientConn(w=cast("NixWriter", None))
    client.on_this_machine = from_this_machine
    build_id, _ = await queue.enqueue(
        _request(1, {"preferLocalBuild": "1"}),
        from_goal_path=True,
        goal_request_id=request,
        options=options(1),
        askers=[client],
    )
    spawned = Spawned()
    placer = fake_placer(queue, _remote_alone(), spawned, estimator=RoundTripOnly(measured=measured))

    await placer.assign([queue.by_id[build_id]], {LOCAL_STORE_ID: 1})

    return spawned


class TestAPreferLocalBuildNeverSentToTheStore:
    """dynhetz, 2026-10-22: home-manager's `man-paths` had built locally 11
    times and never on sg1-n3. Its input bytes there were unknown, and a
    round trip alone priced the delegation under a second. It went, and
    sent 9.3 GB in 648 s for a 0.3 s build."""

    @pytest.mark.anyio
    async def test_waits_while_its_inputs_there_are_unmeasured(self) -> None:
        spawned = await _assign_prefer_local(measured=False)

        assert spawned.stores == []

    @pytest.mark.anyio
    async def test_goes_once_they_are_measured_and_the_wait_is_dearer(self) -> None:
        spawned = await _assign_prefer_local(measured=True)

        assert spawned.stores == [REMOTE]

    @pytest.mark.anyio
    async def test_a_client_on_this_machine_keeps_it_waiting_for_the_local_slot(self) -> None:
        spawned = await _assign_prefer_local(measured=True, from_this_machine=True)

        assert spawned.stores == []


async def _beside_a_reservation(peak_bytes: int) -> tuple[Placer[FakeStore], Spawned, BuildId]:
    """A `preferLocalBuild` build for a client on this machine, while a guest test that reserved 20 GiB runs on a
    local store with 15 GiB free, beside a remote with no memory figure: dynhetz on 2026-12-27."""
    queue = BuildQueue()
    running_id, _ = await queue.enqueue(_request(2))
    running = queue.by_id[running_id]
    running.assigned_store_id = LOCAL_STORE_ID
    running.worker = anyio.CancelScope()
    running.started_at = time.monotonic()
    running.expected_peak_bytes = 20 * GIB
    client = ClientConn(w=cast("NixWriter", None))
    client.on_this_machine = True
    build_id, _ = await queue.enqueue(_request(1, {"preferLocalBuild": "1"}), askers=[client])
    queue.by_id[build_id].memory_model = MemoryModel(float(peak_bytes), 0.0)
    local, remote = _with_memory(LOCAL_STORE_ID, 15 * GIB), _with_memory(REMOTE, None)
    spawned = Spawned()
    placer = fake_placer(queue, FixedRanking(lambda _build: [local, remote]), spawned, local=local.store)

    await placer.assign([queue.by_id[build_id]], {LOCAL_STORE_ID: 1})

    return placer, spawned, build_id


class TestAPreferLocalBuildBesideAReservation:
    """13 builds expected at 0 to 104 MiB waited 6 minutes and more for a guest test. nixidae/nixidae#2335."""

    @pytest.mark.anyio
    async def test_a_small_build_starts_on_the_local_store(self) -> None:
        placer, spawned, _ = await _beside_a_reservation(104 * MIB)

        assert spawned.stores == [LOCAL_STORE_ID]
        assert placer.short_of_memory == set()

    @pytest.mark.anyio
    async def test_a_large_build_waits_for_memory_and_says_so(self) -> None:
        """A vivarium guest run is `preferLocalBuild` too, and needs GiB: two must not start on too little memory."""
        placer, spawned, build_id = await _beside_a_reservation(4 * GIB)

        assert spawned.stores == []
        assert placer.short_of_memory == {build_id}


@pytest.mark.anyio
async def test_small_builds_of_one_pass_count_each_other() -> None:
    """The free memory shows none of the builds a pass places: three of 600 MiB in 1.5 GiB, and the third waits."""
    queue = BuildQueue()
    client = ClientConn(w=cast("NixWriter", None))
    client.on_this_machine = True
    builds = []
    for n in (1, 2, 3):
        build_id, _ = await queue.enqueue(_request(n, {"preferLocalBuild": "1"}), askers=[client])
        queue.by_id[build_id].memory_model = MemoryModel(600.0 * MIB, 0.0)
        builds.append(queue.by_id[build_id])
    local, remote = _with_memory(LOCAL_STORE_ID, 1536 * MIB), _with_memory(REMOTE, None)
    spawned = Spawned()
    placer = fake_placer(queue, FixedRanking(lambda _build: [local, remote]), spawned, local=local.store)

    await placer.assign(builds, {})

    assert spawned.stores == [LOCAL_STORE_ID, LOCAL_STORE_ID]
    assert placer.short_of_memory == {builds[2].build_id}


class LocalShortOfDisk(FixedRanking):
    """The remote alone, and the local store excluded for disk."""

    def rank_stores(self, build: QueuedBuild, *args: Any, **kwargs: Any) -> RankedStores[FakeStore]:
        ranked = super().rank_stores(build, *args, **kwargs)
        return RankedStores(list(ranked), [ExcludedStore(LOCAL_STORE_ID, SHORT_OF_DISK)])


@pytest.mark.anyio
async def test_a_prefer_local_build_leaves_a_local_store_short_of_disk() -> None:
    queue = BuildQueue()
    client = ClientConn(w=cast("NixWriter", None))
    client.on_this_machine = True
    build_id, _ = await queue.enqueue(_request(1, {"preferLocalBuild": "1"}), askers=[client])
    spawned = Spawned()
    ranking = LocalShortOfDisk.of(FakeStore(REMOTE))

    await fake_placer(queue, ranking, spawned).assign([queue.by_id[build_id]], {})

    assert spawned.stores == [REMOTE]


@pytest.mark.anyio
async def test_a_prefer_local_build_leaves_a_local_store_that_takes_no_builds() -> None:
    """sg1 sets `no_schedule` on pynixd-0's store, and each `preferLocalBuild` derivation still went there.

    Its sandbox could not mount `/proc`, so each failed and moved to a builder pod.
    """
    queue = BuildQueue()
    build_id, _ = await queue.enqueue(_request(1, {"preferLocalBuild": "1"}))
    spawned = Spawned()
    local = FakeStore(LOCAL_STORE_ID)
    local.no_schedule = True

    await fake_placer(queue, _remote_alone(), spawned, local=local).assign([queue.by_id[build_id]], {})

    assert spawned.stores == [REMOTE]


class ValidityStore:
    """A remote that holds *held*, whose substituters hold *substitutable*, or that does not answer."""

    def __init__(
        self,
        held: set[str],
        *,
        broken: bool = False,
        substitutable: set[str] | None = None,
        substitutes_broken: bool = False,
    ) -> None:
        self.store_id = REMOTE
        self.held = held
        self.broken = broken
        self.substitutable = substitutable or set()
        self.substitutes_broken = substitutes_broken
        self.substitute_asks: list[set[StorePath]] = []

    @overload
    async def execute(self, request: QueryValidPathsRequest) -> QueryValidPathsResponse: ...
    @overload
    async def execute(self, request: QuerySubstitutablePathsRequest) -> QuerySubstitutablePathsResponse: ...
    async def execute(
        self, request: QueryValidPathsRequest | QuerySubstitutablePathsRequest
    ) -> QueryValidPathsResponse | QuerySubstitutablePathsResponse:
        if self.broken:
            raise ConnectionResetError("builder went away")
        if isinstance(request, QuerySubstitutablePathsRequest):
            self.substitute_asks.append(set(request.paths))
            if self.substitutes_broken:
                raise ConnectionResetError("builder went away")
            return QuerySubstitutablePathsResponse(
                paths={path for path in request.paths if str(path) in self.substitutable}
            )
        return QueryValidPathsResponse(paths={path for path in request.paths if str(path) in self.held})

    async def query_valid_paths(self, paths: Iterable[StorePath], /) -> set[StorePath]:
        if self.broken:
            raise ConnectionResetError("builder went away")
        return {path for path in paths if str(path) in self.held}


SIZES = {StorePath("/nix/store/00000000000000000000000000000001-a"): 10 * MB}
SIZES[StorePath("/nix/store/00000000000000000000000000000002-b")] = 30 * MB


async def _missing(
    store: ValidityStore, sizes: dict[StorePath, int], substitutes: Substitutes | None = None
) -> MissingInputs:
    valid = await store.query_valid_paths(sizes)
    return missing_inputs(REMOTE, REMOTE, store, sizes, valid, substitutes or Substitutes())


class TestTheMissingInputBytes:
    """The bytes a delegation sends are the input closure the remote lacks,
    as `QueryValidPaths` answers it."""

    @pytest.mark.anyio
    async def test_are_what_the_store_lacks(self) -> None:
        store = ValidityStore({"/nix/store/00000000000000000000000000000001-a"})

        assert (await _missing(store, SIZES)).sent_bytes == 30 * MB


A_PATH = "/nix/store/00000000000000000000000000000001-a"


async def _learn(substitutes: Substitutes, store: ValidityStore, sizes: dict[StorePath, int]) -> MissingInputs:
    """Price once, let the background ask finish, and price again."""
    learned = anyio.Event()
    substitutes.on_learned = learned.set
    first = await _missing(store, sizes, substitutes)
    assert first == MissingInputs(40 * MB, settled=False), "a path not yet asked about counts as sent"
    with anyio.fail_after(5):
        await learned.wait()
    return await _missing(store, sizes, substitutes)


class TestAPathTheBuilderSubstitutes:
    """The transfer asks the builder to substitute first, so such a path is not sent.

    sg1's estimates summed 183 GB of inputs over three days; the transfers sent 21 GB. nixidae/nixidae#1808.
    """

    @pytest.mark.anyio
    async def test_is_not_sent(self) -> None:
        store = ValidityStore(set(), substitutable={A_PATH})
        substitutes = Substitutes()
        async with anyio.create_task_group() as tg:
            substitutes.task_group = tg
            again = await _learn(substitutes, store, SIZES)

        assert again == MissingInputs(30 * MB, settled=True)

    @pytest.mark.anyio
    async def test_is_asked_about_once_across_builds(self) -> None:
        store = ValidityStore(set(), substitutable={A_PATH})
        substitutes = Substitutes()
        async with anyio.create_task_group() as tg:
            substitutes.task_group = tg
            await _learn(substitutes, store, SIZES)
            other_build = await _missing(store, SIZES, substitutes)

        assert other_build == MissingInputs(30 * MB, settled=True)
        assert len(store.substitute_asks) == 1

    @pytest.mark.anyio
    async def test_counts_as_sent_when_the_builder_does_not_answer(self) -> None:
        store = ValidityStore(set(), substitutable={A_PATH}, substitutes_broken=True)
        substitutes = Substitutes()
        async with anyio.create_task_group() as tg:
            substitutes.task_group = tg
            first = await _missing(store, SIZES, substitutes)
        again = await _missing(store, SIZES, substitutes)

        assert (first, again) == (MissingInputs(40 * MB, settled=False), MissingInputs(40 * MB, settled=False))
        assert len(store.substitute_asks) == 1, "a store that failed an ask is not asked again at once"

    @pytest.mark.anyio
    async def test_is_not_asked_about_outside_the_scheduler(self) -> None:
        store = ValidityStore(set(), substitutable={A_PATH})

        missing = await _missing(store, SIZES)

        assert missing == MissingInputs(40 * MB, settled=False)
        assert store.substitute_asks == []


def test_an_absent_path_is_asked_about_again_later() -> None:
    """A cache can receive a path after its builder said no substituter held it."""
    substitutes = Substitutes()
    path = StorePath(A_PATH)
    substitutes.record(REMOTE, {path}, set(), now=0.0)

    assert substitutes.split(REMOTE, {path}, now=1.0) == (set(), set(), set())
    assert substitutes.split(REMOTE, {path}, now=601.0) == (set(), {path}, {path})


def test_a_held_path_is_asked_about_again_after_a_day_and_counts_until_then() -> None:
    """A pool lives as long as pynixd, and a cache can drop a path."""
    substitutes = Substitutes()
    path = StorePath(A_PATH)
    substitutes.record("pool:arm", {path}, {path}, now=0.0)

    assert substitutes.split("pool:arm", {path}, now=80_000.0) == ({path}, set(), set())
    assert substitutes.split("pool:arm", {path}, now=90_000.0) == ({path}, set(), {path})
    substitutes.record("pool:arm", {path}, set(), now=90_000.0)
    assert substitutes.split("pool:arm", {path}, now=90_001.0) == (set(), set(), set())
