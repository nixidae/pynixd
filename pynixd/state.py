"""Daemon state collection for ``pynixd state`` (issue #81).

One function per section, each a pure read over the context, each answering
a model of :mod:`state_models`. Point-in-time state reads its own sources: queue
depth is a walk, sessions come from the session registry, health from the
stores. Lifetime totals come from the metrics readers, which is the only
place they exist. Unknown section names are ignored, so an old daemon answers
a new client's ``wants`` with what it knows instead of failing the whole
request.
"""

from __future__ import annotations

import gc
import time
import tracemalloc
from collections import Counter
from typing import TYPE_CHECKING, Final

from nix_daemon_protocol.ids import LOCAL_STORE_ID

from . import metrics
from .daemon_extensions.pynixd_host_health import PynixdHostHealthStreamRequest
from .daemon_extensions.pynixd_state import PynixdStateRequest
from .daemon_extensions.pynixd_take_spans import PynixdTakeSpansRequest
from .small_lane import in_the_lane, is_small
from .state_models import (
    KNOWN_SECTIONS,
    Allocation,
    Benchmark,
    BuildRow,
    ClientRow,
    DatabaseRow,
    DeferredOptimiseRow,
    ExperimentRow,
    GCLastRow,
    GCRunRow,
    GCSection,
    HolderRow,
    LimitRow,
    LoopRow,
    PoolRow,
    ProvisionedRow,
    QueueCounts,
    StateReport,
    StoreRow,
    StoreTransfer,
    SyncRow,
    Totals,
    Transfers,
    UpstreamRow,
    WaitReason,
)
from .system_features import terms_of
from .terms import NO_TERMS

if TYPE_CHECKING:
    from nix_daemon_protocol.ids import RequestId
    from pynixd_store.background_sync import SyncState
    from pynixd_store.deferred_optimise import OptimiseProgress

    from .build_queue import QueuedBuild
    from .context import PynixdContext
    from .scheduler import Scheduler
    from .store.base import Store
    from .store.pool import ConnectionPool
    from .store.scheduled import ScheduledStore


def collect(ctx: PynixdContext, wants: list[str] | None = None) -> StateReport:
    """Collect the wanted sections, or every known section when empty."""
    wanted = set(wants or []) or set(KNOWN_SECTIONS)
    return StateReport(
        queue=_queue_section(ctx) if "queue" in wanted else None,
        builds=_builds_section(ctx) if "builds" in wanted else None,
        stores=_stores_section(ctx) if "stores" in wanted else None,
        experiments=_experiments_section(ctx) if "experiments" in wanted else None,
        sessions=ctx.sessions.by_transport() if "sessions" in wanted else None,
        clients=_clients_section(ctx) if "clients" in wanted else None,
        upstream=upstream_in_flight(ctx) if "upstream" in wanted else None,
        transfers=_transfers_section(ctx) if "transfers" in wanted else None,
        totals=_totals_section() if "totals" in wanted else None,
        benchmark=_benchmark_section() if "benchmark" in wanted else None,
        provisioning=_provisioning_section(ctx) if "provisioning" in wanted else None,
        gc=_gc_section(ctx) if "gc" in wanted else None,
        loop=_loop_section(ctx) if "loop" in wanted else None,
        database=_database_section(ctx) if "database" in wanted else None,
    )


def _gc_section(ctx: PynixdContext) -> GCSection:
    """What the collector does, how full the store is, and the marks it collects by (nixidae/nixidae#2016)."""
    now = time.monotonic()
    activity = ctx.gc_activity
    usage, last = activity.usage, activity.last
    local = ctx.local_store if LOCAL_STORE_ID in ctx.stores else None
    target = None if local is None else local.gc_target_usage
    watermark = ctx.settings.gc_high_watermark
    return GCSection(
        used_bytes=None if usage is None else usage.used,
        capacity_bytes=None if usage is None else usage.total,
        usage_age_s=None if usage is None else round(now - usage.at, 1),
        used_percent=None if usage is None or usage.total <= 0 else round(100 * usage.used / usage.total, 1),
        high_watermark_percent=None if watermark is None else round(100 * watermark, 1),
        target_percent=None if target is None else round(100 * target, 1),
        max_age_s=None if local is None else local.gc_max_age,
        min_life_s=None if local is None else local.gc_min_life,
        recent_paths=None if activity.recent is None else activity.recent.paths,
        recent_bytes=None if activity.recent is None else activity.recent.bytes,
        execute_permitted=local is not None and local.gc_allow_execute,
        running=[
            GCRunRow(
                action=run.action,
                phase=run.phase,
                phase_s=round(now - run.phase_since, 1),
                age_s=round(now - run.started, 1),
                droppable_paths=run.droppable,
                batch_paths=run.batch,
                batch_done=run.batch_done,
                deleted_paths=run.paths,
                deleted_bytes=run.bytes,
            )
            for run in activity.running
        ],
        last=None
        if last is None
        else GCLastRow(
            ended_s=round(now - last.ended, 1),
            took_s=round(last.seconds, 1),
            paths=last.paths,
            bytes=last.bytes,
            error=last.error,
        ),
    )


def _provisioning_section(ctx: PynixdContext) -> list[ProvisionedRow]:
    return [] if ctx.provisioner is None else ctx.provisioner.report()


def _queue_section(ctx: PynixdContext) -> QueueCounts:
    """Builds by queue state. A walk, not the gauge: it cannot drift."""
    scheduler = ctx.scheduler
    if scheduler is None:
        return QueueCounts(scheduler=False)
    return scheduler.queue.counts()


def _builds_section(ctx: PynixdContext) -> list[BuildRow]:
    """Every unfinished build, and why each pending one waits. Issue #92.

    The counts above said "one pending" for the build that held an IFD for
    hours in #89. This says which build, who wants it, and what holds it.
    """
    scheduler = ctx.scheduler
    if scheduler is None:
        return []
    queue = scheduler.queue
    here = scheduler.placer.local
    cores = None if here is None else here.cores
    now = time.monotonic()
    rows: list[BuildRow] = []
    for build in queue.queue:
        if build.is_done:
            continue
        wanters = queue.live_wanters(build)
        rows.append(
            BuildRow(
                id=int(build.build_id),
                drv=str(build.request.drv_path),
                state="building" if build.is_building else "pending",
                age_s=round(now - build.enqueued_at, 1),
                store=None if build.assigned_store_id is None else str(build.assigned_store_id),
                requests={int(r): queue.max_jobs_of(r) for r in sorted(wanters)},
                goal_holders=len(build.holders),
                subscribers=len(build.subscribers),
                retries=build.retries,
                store_failures={str(store_id): count for store_id, count in build.store_failures.items()},
                building_s=None if build.started_at is None else round(now - build.started_at, 1),
                small=is_small(build, cores),
                lane=build.is_building
                and build.assigned_store_id is not None
                and in_the_lane([build], build.assigned_store_id) == 1,
                not_here=build.not_here,
                pools=list(build.pools),
                builders=None if build.builders is None else sorted(build.builders),
                rule=build.rule,
                terms=None if (terms := terms_of(build.request)) == NO_TERMS else terms.words(),
                guest=build.is_building and build.guest,
                leaves_in_s={int(r): round(left, 1) for r, left in sorted(build.patience(now).items())},
                blocked_by={}
                if build.is_building
                else {str(store_id): why.value for store_id, why in build.blocked_by.items()},
                no_candidate_s=None
                if build.is_building or build.no_candidate_since is None
                else round(now - build.no_candidate_since, 1),
                waits_for=None if build.is_building else pending_reason(scheduler, build, wanters),
            )
        )
    return rows


def pending_reason(scheduler: Scheduler, build: QueuedBuild, wanters: set[RequestId]) -> WaitReason:
    """What a pending build waits for."""
    if scheduler.queue.nobody_wants(build):
        return "unwanted"
    if wanters and not any(scheduler.request_has_a_local_slot(r) for r in wanters):
        return "local_slot"
    if any(
        build.build_id in held
        for held in (scheduler.held_by_pressure, scheduler.waits_after_kill, scheduler.placer.wants_lane)
    ):
        return "pressure"
    if build.build_id in scheduler.short_of_memory:
        return "memory"
    if build.build_id in scheduler.no_candidate:
        return "no_store"
    return "scheduling"


def pending_reasons(scheduler: Scheduler) -> Counter[WaitReason]:
    """Pending builds counted by :func:`pending_reason`, for ``pynixd_builds_waiting``."""
    queue = scheduler.queue
    return Counter(
        pending_reason(scheduler, build, queue.live_wanters(build)) for build in queue.queue if build.is_pending
    )


WATCHING_OPS: Final = frozenset(
    {PynixdHostHealthStreamRequest.name, PynixdStateRequest.name, PynixdTakeSpansRequest.name}
)
""":attr:`ClientRow.watching` operations: they read this machine and change nothing."""


def _clients_section(ctx: PynixdContext) -> list[ClientRow]:
    """Every live session, and the operation it runs now. Issue #92."""
    now = time.monotonic()
    rows = [
        ClientRow(
            transport=proxy.transport,
            user=proxy.username,
            pid=proxy.pid,
            request=None if proxy.request_id is None else int(proxy.request_id),
            connected_s=round(now - proxy.connected_at, 1),
            op=None if proxy.current_op is None else proxy.current_op[0],
            op_s=None if proxy.current_op is None else round(now - proxy.current_op[1], 1),
            watching=proxy.current_op is not None and proxy.current_op[0] in WATCHING_OPS,
            holds_roots=proxy.holds_roots,
        )
        for proxy in ctx.sessions.proxies()
    ]
    return sorted(rows, key=lambda row: -(row.op_s or 0))


def upstream_in_flight(ctx: PynixdContext) -> list[UpstreamRow]:
    """Every operation waiting on a store, and how long that store is silent.

    A GC or a build can be silent for a long time and be right, so pynixd
    cuts none of them off; this is where a stalled one shows (#93).
    """
    now = time.monotonic()
    rows: list[UpstreamRow] = []
    for store_id, store in ctx.stores.items():
        for conn in (conn for pool in _pools_of(store) for conn in pool.waiting_on_upstream()):
            op = conn.current_op
            if op is None:
                continue
            rows.append(
                UpstreamRow(
                    store=str(store_id),
                    conn=conn.id,
                    op=op[0],
                    op_s=round(now - op[1], 1),
                    silent_s=round(now - max(op[1], conn.r.last_read_at), 1),
                )
            )
    return sorted(rows, key=lambda row: -row.silent_s)


def _pools_of(store: Store) -> tuple[ConnectionPool, ...]:
    """A store's build and transfer pools; an HTTP cache has none."""
    client = store.daemon_client
    return () if client is None else client.pools


def _stores_section(ctx: PynixdContext) -> dict[str, StoreRow]:
    """Configured stores by id: health, the systems each one serves, and its pools. A store whose start failed is out of
    the stores, and keeps a row here with its error."""
    now = time.monotonic()
    stores = {store_id: failure.store for store_id, failure in ctx.failed_starts.items()} | dict(ctx.stores)
    return {
        str(store_id): StoreRow(
            healthy=bool(store.is_healthy),
            managed=store.managed,
            systems=sorted((store.feature_matrix or {}).keys()),
            pools={
                pool.lane: PoolRow(
                    slots=pool.max_connections,
                    in_use=pool.active_connections,
                    waiting=len(pool.slot_waiters),
                    longest_wait_s=round(max([0.0, *(now - since for since in pool.slot_waiters)]), 1),
                )
                for pool in _pools_of(store)
            },
            limit=_limit_of(store.daemon_client, now),
            deferred_optimise=_deferred_optimise_of(store.optimise_progress),
            sync=_sync_of(store.sync_state),
            starting_s=round(now - start.since, 1) if (start := ctx.starting.get(store_id)) is not None else None,
            start_error=failure.error if (failure := ctx.failed_starts.get(store_id)) is not None else None,
        )
        for store_id, store in stores.items()
    }


def _deferred_optimise_of(progress: OptimiseProgress | None) -> DeferredOptimiseRow | None:
    if progress is None:
        return None
    return DeferredOptimiseRow(
        busy=progress.busy,
        paths=progress.paths,
        files_linked=progress.files_linked,
        bytes_freed=progress.bytes_freed,
        link_seconds=round(progress.link_seconds, 3),
        waiting=progress.waiting,
        wait_seconds=round(progress.wait_seconds, 3),
        drain_started_at=progress.drain_started_at,
        drain_finished_at=progress.drain_finished_at,
    )


def _sync_of(state: SyncState | None) -> SyncRow | None:
    if state is None:
        return None
    steps = state.steps
    if steps is None:
        return SyncRow(configured=state.configured)
    return SyncRow(
        configured=state.configured,
        covering=steps.covers,
        failed=steps.failed,
        unsynced=steps.waiting,
        step_at=steps.finished,
        synced_at=steps.synced,
        sync_seconds=None if steps.sync_seconds is None else round(steps.sync_seconds, 3),
    )


def _loop_section(ctx: PynixdContext) -> LoopRow:
    monitor = ctx.loop_lag
    if monitor is None:
        return LoopRow()
    return LoopRow(
        window_max_s=round(monitor.window_max, 3),
        lifetime_max_s=round(monitor.lifetime_max, 3),
        lifetime_max_at=monitor.lifetime_max_at,
    )


def _database_section(ctx: PynixdContext) -> list[DatabaseRow]:
    """Who has the connections of each store's database, and the turn to write. It asks the database nothing."""
    return [
        DatabaseRow(
            store=str(store_id),
            kind=kind,
            slots=slots.size,
            in_use=slots.in_use,
            waiting=slots.waiting,
            longest_wait_s=round(slots.longest_wait_s(), 1),
            holders=[HolderRow(who=who, held_s=round(held_s, 1)) for who, held_s in slots.holders()],
        )
        for store_id, store in ctx.stores.items()
        for kind, slots in store.database_queues.items()
    ]


def _experiments_section(ctx: PynixdContext) -> list[ExperimentRow]:
    """The experiments each store has turned on (``pynixd/experiments.py``)."""
    return [row for store in ctx.stores.values() for row in store.experiments]


def _limit_of(store: ScheduledStore | None, now: float) -> LimitRow | None:
    """A daemon store's build limit and its last sample; an HTTP cache has none."""
    if store is None:
        return None
    limit = store.build_limit
    monitor = store.monitor
    health = monitor.health if monitor is not None and limit.sampled_at is not None else None
    psi = health.psi if health else None
    mem = health.room if health else None
    return LimitRow(
        limit=store.build_slots,
        ceiling=limit.ceiling if store.most_builds is None else min(limit.ceiling, store.most_builds),
        reason=str(limit.reason),
        sample_age_s=None if limit.sampled_at is None else round(now - limit.sampled_at, 1),
        cpu_some=psi.cpu.some_avg10 if psi else None,
        memory_full=health.memory_full if health else None,
        io_full=psi.io.full_avg10 if psi else None,
        available_mb=mem.available_mb if mem else None,
        load1=health.load1 if health else None,
        disk_free_mb=health.disk.free_bytes // 2**20 if health and health.disk else None,
        disk_total_mb=health.disk.total_bytes // 2**20 if health and health.disk else None,
        disk_floor_mb=health.disk.floor_bytes // 2**20 if health and health.disk else None,
        disk_room_mb=(
            health.disk.room_bytes // 2**20 if health and health.disk and health.disk.room_bytes is not None else None
        ),
        disk_room_age_s=health.disk.room_age_s if health and health.disk else None,
    )


def _transfers_section(ctx: PynixdContext) -> Transfers:
    """NAR movement totals. Follows :attr:`metrics_enabled`: zeros when off.

    The per-store map does not: its sums are one ``.inc()`` per path from
    infos the transfer already walks, recorded unconditionally.
    """
    store_ids = [str(store_id) for store_id in ctx.stores]
    nar = metrics.store_transfers(store_ids)
    wire = metrics.store_wire_bytes(store_ids)
    return Transfers(
        bytes_received=metrics.nar_bytes_received_total(),
        paths_received=metrics.nar_paths_received_total(),
        bytes_served=metrics.nar_bytes_served_total(),
        paths_served=metrics.nar_paths_served_total(),
        stores={store_id: StoreTransfer(**nar[store_id], **wire[store_id]) for store_id in store_ids},
    )


def _totals_section() -> Totals:
    """Lifetime totals. Follows :attr:`metrics_enabled`: zeros when off."""
    return Totals(
        builds_completed=metrics.builds_completed_by_status(),
        sessions_accepted=metrics.sessions_accepted_by_transport(),
    )


TOP_ALLOCATIONS = 25
"""Allocation sites the benchmark section lists, largest first."""


def _benchmark_section() -> Benchmark:
    """Allocator census for the growth benchmark. Cheap when tracing is off.

    Production answers one boolean and runs no census. With ``PYNIXD_BENCH=1``
    the daemon traces every allocation, and the harness reads current and
    peak bytes plus the live object count around each build.
    """
    if not tracemalloc.is_tracing():
        return Benchmark(tracing=False)
    current, peak = tracemalloc.get_traced_memory()
    # Totals say that memory is held; the sites say by what. Frames come
    # oldest first, so the allocating line is the last one.
    stats = tracemalloc.take_snapshot().statistics("traceback")[:TOP_ALLOCATIONS]
    return Benchmark(
        tracing=True,
        tracemalloc_current=current,
        tracemalloc_peak=peak,
        gc_objects=len(gc.get_objects()),
        top=[
            Allocation(
                site=" <- ".join(f"{frame.filename}:{frame.lineno}" for frame in reversed(stat.traceback)),
                size=stat.size,
                count=stat.count,
            )
            for stat in stats
        ],
    )
