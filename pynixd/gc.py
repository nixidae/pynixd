"""The collector behind ``PynixdCollectGarbage`` (op 101).

One rule today: a path may leave the local store when a substituter that
:attr:`gc_defer` names already holds it, and when Nix agrees that it is not alive.

**The rule is not liveness alone.** The store pynixd serves is a cache, and
almost nothing in it is rooted, so :attr:`GCAction.DELETE_DEAD` would empty it. This
collector names every path that it deletes.

Age is the second rule, and it is here: :attr:`gc_max_age` on the local store
plans the dead paths nothing referenced for that many seconds, with no
substituter needed. Age yields to pressure: over :attr:`gc_target_usage`, every
dead path is planned, the way ``nix store gc --max-freed`` plans. Every
pass deletes in a :class:`DeleteOrder`, by default bytes times idle seconds
(:data:`SPACE_TIME`). :attr:`gc_target_usage` bounds a pass by pressure instead of
emptying the plan at once: pressure decides how much goes, never the order.
:attr:`gc_min_life` keeps the paths used most recently, unless the disk is over :attr:`gc_full_usage`.

After the paths, the same rules delete the derivation plugins' state
(:meth:`_reclaim_plugin_state`, nixidae/nixidae#1946).
"""

from __future__ import annotations

import math
import time
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Final

import structlog
from anyio.to_thread import run_sync

from nix_daemon_protocol import (
    CollectGarbageRequest,
    GCAction,
    LogNext,
    StorePath,
)
from nix_daemon_protocol.query_path_infos import QueryPathInfosRequest
from pynixd_store.collect import GCSettings
from pynixd_store.db_migrations import HELD_BY_TABLE
from pynixd_store.errors import CollectionsWait
from pynixd_store.gc import (
    SPACE_TIME,
    DeleteOrder,
    GarbagePlanner,
    by_weight,
    over_target,
    plan_plugin_state,
    take_until_below_target,
)
from pynixd_store.gc_sql import Bound, SqlPlan, behind_referrers, referrer_first
from pynixd_store.local_store_db import DatabaseError
from pynixd_store.optimise import render_size

from . import _optional, metrics
from .daemon_extensions import (
    PynixdCollectGarbageResponse,
    PynixdGCAction,
)
from .exceptions import CacheFault, GCNotPermittedError, NoDaemonError, PynixdError
from .gc_activity import GCPhase, GCRecent
from .psi import ReclaimSample
from .session import current
from .store.abilities import IndexedStore, PolicyGcStore, require
from .store.base import unmarked

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

    from pynixd_store.builder.plugin import Reclaimable, ReclaimingPlugin

    from .cold_tier import ColdTier
    from .context import PynixdContext
    from .gc_activity import GCRun
    from .store.base import Store

log = structlog.get_logger(__name__)

_MAX_FREED = 2**63 - 1

PROGRESS_SECONDS = 10.0
"""How often a pass that deletes says how far it is, to its client and to the journal."""

MEASURE_SECONDS: Final = 60.0
"""How long a pass counts blocks before it deletes what it has counted.

The run plans and counts again while the disk is over its target. On dynhetz's busy disk, the count for 33 GB in 39,641
paths took 9 minutes, and the full disk got nothing back meanwhile (nixidae/nixidae#2353)."""

_FRUITLESS_PASSES: Final = 2
"""How many times over a run deletes the bytes it needs, in as many passes or more, with no fall in disk usage.

One is too few: on dynhetz other programs wrote 8 GB while a pass deleted as much, and the store stayed over its target
for an hour. More would empty the plan for nothing where a snapshot holds the blocks. The reading is the same in both.
"""


def cold_tier_of(ctx: PynixdContext) -> ColdTier | None:
    """:meth:`ColdTier.of`, without loading :mod:`botocore` and :mod:`aiohttp` for settings that hold no ``s3://`` store."""
    if ctx.cold_store is None:
        return None
    return _optional.cold_tier.ColdTier.of(ctx)


@dataclass(frozen=True, slots=True)
class ColdWindow:
    """What a pressed pass would delete first: the paths still to upload, and how many the tier already holds."""

    uncovered: list[str]
    covered: int


def _request(action: GCAction, paths: set[StorePath]) -> CollectGarbageRequest:
    return CollectGarbageRequest(
        action=action,
        paths_to_delete=paths,
        ignore_liveness=False,
        max_freed=_MAX_FREED,
        obsolete1=0,
        obsolete2=0,
        obsolete3=0,
    )


class _MemoryPlan:
    """A plan held as Python sets: the substituter rule, and stores without pynixd's tables.

    The same questions :class:`SqlPlan` answers, through the collector's own
    helpers; the age rule on a store with pynixd's tables plans in SQLite.
    """

    def __init__(self, collector: Collector, planned: set[str], vetoed: set[str]) -> None:
        self._collector = collector
        self._planned = planned
        self._vetoed = vetoed
        self._weights: dict[str, tuple[int, int]] = {}
        self.size = len(planned)
        self.spared = len(planned & vetoed)
        # Its rules count neither: the planners answer the final set alone.
        self.dead_bytes = 0
        self.uncovered = 0
        self.young: tuple[int, int] = (0, 0)

    async def weighed(
        self, *, order: DeleteOrder, now: int, bound: Bound | None, limit: int | None
    ) -> list[tuple[str, int, int]] | None:
        weights = await self._collector.planner().weigh(self._planned - self._vetoed)
        if weights is None:
            return None
        self._weights = weights
        ordered = by_weight(weights, order)
        if bound is not None:
            ordered = take_until_below_target(
                [(path, weights[path][0]) for path in ordered], bound.used, bound.total, bound.target
            )
        if limit is not None:
            ordered = ordered[:limit]
        return [(path, *weights[path]) for path in ordered]

    def whole(self, batch: list[str]) -> bool:
        return set(batch) == self._planned

    async def weights_of(self, paths: list[str], now: int) -> dict[str, tuple[int, int]]:
        return {path: self._weights[path] for path in paths if path in self._weights}

    async def close_batch(self, batch: list[str]) -> list[str]:
        # A veto that fell back to its seeds is not closed under references, so a vetoed path can refer to one
        # here: that one stays.
        return await self._collector.planner().close_batch(batch, self._planned - self._vetoed)

    async def order_batch(self, batch: list[str]) -> list[str]:
        return await self._collector._order_batch(self._collector.ctx.local_store, batch)

    async def references_in(self, batch: list[str]) -> dict[str, set[str]]:
        return await self._collector._references(self._collector.ctx.local_store, batch) or {}


@dataclass(eq=False, slots=True)
class _Job:
    """One run of the collector: where ``pynixd state`` sees it, and what it says."""

    run: GCRun
    lines: list[LogNext] = field(default_factory=list)
    """What it said with no client to hear it: the response carries these."""
    said: float = field(default_factory=time.monotonic)
    """When :meth:`deleted` last said something."""
    spared: int = 0
    """Paths the last plan left out: a process, a build or a client uses them."""
    keeps_recent: bool = True
    """Whether ``gc_min_life`` protects: not in the passes that bring a full disk below ``gc_full_usage``."""
    recent: GCRecent | None = None
    """What it protected in the last plan."""

    async def say(self, text: str) -> None:
        """One line: to the session's client as it happens, or into the response when no client listens."""
        line = LogNext(text=text)
        client = current().client
        if client is None:
            self.lines.append(line)
        else:
            await client.send(line)

    async def deleted(self, path: str, freed: int) -> None:
        """Count a deleted path; every :data:`PROGRESS_SECONDS`, say how far the pass is."""
        run = self.run
        run.deleted(freed)
        now = time.monotonic()
        if now - self.said < PROGRESS_SECONDS:
            return
        self.said = now
        log.info("gc_deleting", done=run.batch_done, batch=run.batch, bytes=run.bytes, path=path)
        await self.say(f"deleted {run.batch_done} of {run.batch} paths so far, {render_size(run.bytes)}")


class Collector:
    """Chooses what leaves the local store, and asks Nix to delete it."""

    def __init__(self, ctx: PynixdContext, order: DeleteOrder = SPACE_TIME) -> None:
        self.ctx = ctx
        self.order = order

    def planner(self) -> GarbagePlanner:
        """The reads of the local store's roots, database and disk."""
        return _planner_of(self.ctx.local_store)

    async def run(
        self,
        action: PynixdGCAction,
        limit: int | None = None,
        target_usage: float | None = None,
    ) -> PynixdCollectGarbageResponse:
        """Plan a pass, and run it when *action* says to.

        A plan refreshes Python liveness before selecting paths.
        Only an unavailable Python resolver falls back to a daemon trace.

        Before planning, the pass re-walks the volatile roots fresh -- the
        living half no watch covers -- and vetoes them and their reference
        closure from the plan. A process that started after the last check
        must not lose its libraries to this pass. The veto is fail-closed:
        a closure the daemon cannot answer falls back to the seeds.

        The pass deletes in :attr:`self.order`, and a dry-run lists what goes
        first. The pressure bound narrows execute passes only: a dry-run
        answers the whole plan, so an under-target disk does not read as
        clean (#73), and says beside it what an execute would take now
        (nixidae/nixidae#2017). *limit* takes the head of
        that order, and *target_usage* overrides the store's bound for one
        pass; both narrow only, and neither is plannable below zero.

        EXECUTE stays refused until the operator permits it, because a delete
        is irreversible: :attr:`gc_allow_execute` on the local store is the
        permit, off by default, and EXECUTE without it raises
        :exc:`GCNotPermittedError`. While the store's roots are not all known, EXECUTE raises :exc:`CollectionsWait`.

        A session's client gets each line as it happens: the plan, how far
        the deletes are, the outcome. With no client, the response carries
        them. :attr:`PynixdContext.gc_activity` shows the run meanwhile.

        A pass without *limit* then deletes the derivation plugins' state,
        and its bytes count in the response's.
        """
        if limit is not None and limit < 0:
            raise ValueError(f"limit deletes at most N paths, and {limit} is not a count")
        if target_usage is not None and target_usage <= 0:
            raise ValueError(f"target_usage bounds by a fraction, and {target_usage} is not one")
        if action == PynixdGCAction.EXECUTE and not getattr(self.ctx.local_store, "gc_allow_execute", False):
            log.warning("gc_execute_refused")
            raise GCNotPermittedError(
                "this store does not permit pynixd to delete its garbage: set gc_allow_execute on the local store. "
                "pynixd then also deletes by itself, each gc_interval and over gc_high_watermark"
            )
        execute = action == PynixdGCAction.EXECUTE
        # Here too: the engine's refusal comes after the plan, as a failed delete of a pass that then counts as a success.
        if execute and (waits_for := self.ctx.local_store.gc_waits_for) is not None:
            raise CollectionsWait(str(self.ctx.local_store.store_id), waits_for)
        with self.ctx.gc_activity.run(action.name.lower(), deletes=execute) as run:
            job = _Job(run)
            response = await self._run(action, limit, target_usage, job)
            # The engine counts file sizes per delete; the response has the blocks they held.
            run.paths, run.bytes = len(response.store_paths), response.bytes
        for line in job.lines:
            response.logs.add(line)
        return response

    async def _run(
        self, action: PynixdGCAction, limit: int | None, target_usage: float | None, job: _Job
    ) -> PynixdCollectGarbageResponse:
        """:meth:`run`, once its arguments and the permit are checked."""
        local = self.ctx.local_store
        usage = await self._usage(local)
        target = target_usage if target_usage is not None else local.gc_target_usage
        if action == PynixdGCAction.EXECUTE and target is not None and usage is None:
            # Without a reading nothing says when to stop, and a pass would take its whole plan.
            log.warning("gc_no_disk_usage", target=target)
            await job.say(f"the usage cannot be read, so the target {target} has no bound: nothing to delete")
            empty = PynixdCollectGarbageResponse(store_paths=set(), bytes=0)
            return empty if limit is not None else await self._reclaim_plugin_state(action, empty, target, job)
        if (
            action == PynixdGCAction.EXECUTE
            and target is not None
            and usage is not None
            and not over_target(usage, target)
        ):
            # The bound takes nothing from a disk already at its target, so
            # planning first is all cost: on dynhetz, a 150k-path plan every
            # hour for no delete (#1133).
            log.info("gc_under_target", target=target, used=usage[0], total=usage[1])
            self.ctx.gc_activity.recent = None
            await job.say(f"usage {usage[0] / usage[1]:.3f} is at or under the target {target}: nothing to delete")
            # Plugin state on another file system ages out even when this disk is under its target.
            empty = PynixdCollectGarbageResponse(store_paths=set(), bytes=0)
            return empty if limit is not None else await self._reclaim_plugin_state(action, empty, target, job)
        tier = cold_tier_of(self.ctx)
        response, before = await self._pass(action, limit, target, usage, job, tier)
        exhausted = not response.store_paths
        if action != PynixdGCAction.EXECUTE:
            if job.recent is not None:
                await job.say(
                    f"{job.recent.paths} dead paths, up to {render_size(job.recent.bytes)}, stay: something used them in "
                    f"the last {local.gc_min_life} s. They go only while the usage is over {local.gc_full_usage}"
                )
            response.may_execute = local.gc_allow_execute
            if usage is not None:
                response.used, response.capacity = usage
                response.has_target = target is not None
                response.target_used = int(usage[1] * (target or 0.0))
        if action == PynixdGCAction.EXECUTE and target is not None and before is not None and limit is None:
            response, exhausted = await self._until_under_target(response, before, target, job, tier)
        if action == PynixdGCAction.EXECUTE and target is not None and limit is None and job.recent is not None:
            response, exhausted = await self._relieve_a_full_disk(response, target, exhausted, job, tier)
        if limit is None:
            # After the store paths and before the cold tier's verdict: what is left over target goes from the
            # plugins' state, which no build needs to substitute back.
            response = await self._reclaim_plugin_state(action, response, target, job)
        if action == PynixdGCAction.EXECUTE and target is not None and limit is None:
            self.ctx.gc_activity.recent = None
            if exhausted and job.recent is not None and over_target(usage := await self._usage(local), target):
                await self._out_of_reach(target, usage, job.recent, job)
                return response
        if tier is None or action != PynixdGCAction.EXECUTE or target is None or local.gc_max_age is None:
            return response
        if not exhausted:
            # The run ended with paths left to take, so the tier is not why.
            return response
        usage = await self._usage(local)
        if usage is None or not over_target(usage, target):
            return response
        # Over target with every covered path gone: stop short. Deleting a path the tier does not
        # hold is the rebuild the tier exists to prevent (#1417); the upload-ahead loop covers more
        # each round, and the next pass takes what it covered.
        metrics.GC_STOPPED_SHORT.inc()
        log.warning("gc_stopped_short", target=target, used=usage[0], total=usage[1], in_use=job.spared)
        in_use = f"{job.spared} unrooted paths are in use, and " if job.spared else ""
        await job.say(
            f"usage {usage[0] / usage[1]:.3f} is over the target {target}, "
            f"but {in_use}the cold tier holds no more of the dead paths: stopping short"
        )
        return response

    async def _relieve_a_full_disk(
        self,
        response: PynixdCollectGarbageResponse,
        target: float,
        exhausted: bool,  # noqa: FBT001 -- handed on
        job: _Job,
        tier: ColdTier | None,
    ) -> tuple[PynixdCollectGarbageResponse, bool]:
        """Over ``gc_full_usage`` after the passes to *target*: pass on to that mark, with the recent paths too."""
        full = max(target, self.ctx.local_store.gc_full_usage)
        usage = await self.planner().settled_usage()
        if usage is None or not over_target(usage, full):
            return response, exhausted
        log.warning("gc_full_disk_takes_recent", used=usage[0], total=usage[1], full=full)
        await job.say(f"usage {usage[0] / usage[1]:.3f} is over {full}: the paths used a short time ago go too")
        job.keeps_recent, job.recent = False, None
        more, before = await self._pass(PynixdGCAction.EXECUTE, None, full, usage, job, tier)
        exhausted = not more.store_paths
        if before is not None:
            more, exhausted = await self._until_under_target(more, before, full, job, tier)
        return (
            PynixdCollectGarbageResponse(
                store_paths=response.store_paths | more.store_paths, bytes=response.bytes + more.bytes
            ),
            exhausted,
        )

    async def _out_of_reach(self, target: float, usage: tuple[int, int] | None, recent: GCRecent, job: _Job) -> None:
        self.ctx.gc_activity.recent = recent
        metrics.GC_STOPPED_SHORT.inc()
        min_life = self.ctx.local_store.gc_min_life
        log.warning(
            "gc_target_out_of_reach",
            target=target,
            used=None if usage is None else usage[0],
            total=None if usage is None else usage[1],
            recent_paths=recent.paths,
            recent_bytes=recent.bytes,
            min_life=min_life,
        )
        await job.say(
            f"the target {target} is out of reach: {recent.paths} dead paths, up to {render_size(recent.bytes)}, "
            f"stay because something used them in the last {min_life} s"
        )

    async def _until_under_target(
        self,
        response: PynixdCollectGarbageResponse,
        before: tuple[int, int],
        target: float,
        job: _Job,
        tier: ColdTier | None,
    ) -> tuple[PynixdCollectGarbageResponse, bool]:
        """Pass again while a settled reading of the disk stays over *target*; also whether the last pass found no path.

        A pass counts the blocks its deletes free, but a compressing file
        system stores fewer, and a writer fills the disk meanwhile. So once
        a pass ends where its count expects the target, the file system
        commits (``syncfs``) and ``statvfs`` says where the disk is. Still over:
        the next pass counts again from that reading. *before* is the reading
        just ahead of the last pass's deletes.

        A run whose usage does not fall ends (:data:`_FRUITLESS_PASSES`), and the next run tries again: a snapshot
        may hold the blocks. The passes alone do not say so: one that stopped counting early deletes little, and
        other programs write as much meanwhile.
        """
        deleted = {str(path) for path in response.store_paths}
        freed_bytes = response.bytes
        last = response
        fruitless = fruitless_bytes = enough = 0
        while last.store_paths:
            settled = await self.planner().settled_usage()
            if settled is None:
                break
            log.info(
                "gc_settled",
                freed=before[0] - settled[0],
                usage=settled[0] / settled[1],
                target=target,
                used=settled[0],
                total=settled[1],
            )
            if not over_target(settled, target):
                break
            if settled[0] < before[0]:
                fruitless = fruitless_bytes = 0
            else:
                if not fruitless:
                    enough = _FRUITLESS_PASSES * (before[0] - int(target * before[1]))
                fruitless += 1
                fruitless_bytes += last.bytes
            if fruitless >= _FRUITLESS_PASSES and fruitless_bytes >= enough:
                log.warning(
                    "gc_freed_nothing",
                    before=before[0],
                    used=settled[0],
                    total=settled[1],
                    passes=fruitless,
                    deleted_bytes=last.bytes,
                )
                await job.say(
                    f"usage {settled[0] / settled[1]:.3f} did not fall in the last {fruitless} passes: "
                    "a snapshot holds the deleted files, or other programs write as much"
                )
                break
            last, again = await self._pass(PynixdGCAction.EXECUTE, None, target, settled, job, tier)
            deleted |= {str(path) for path in last.store_paths}
            freed_bytes += last.bytes
            if again is None:
                break
            before = again
        whole = PynixdCollectGarbageResponse(store_paths={StorePath(path) for path in deleted}, bytes=freed_bytes)
        return whole, not last.store_paths

    async def _reclaim_plugin_state(
        self,
        action: PynixdGCAction,
        response: PynixdCollectGarbageResponse,
        target: float | None,
        job: _Job,
    ) -> PynixdCollectGarbageResponse:
        """Delete the derivation plugins' state by the store paths' rules (:func:`plan_plugin_state`).

        Store paths go first: plugin state is what a build rebuilds on its own, a path is what a client asks
        for. A dry run lists what the whole plan takes, as it does for paths. A plugin that fails costs its own
        state's turn, never the paths the pass already deleted. nixidae/nixidae#1946.
        """
        local = self.ctx.local_store
        builder = local.sandbox_builder
        pieces: list[tuple[ReclaimingPlugin, Reclaimable]] = []
        for plugin in () if builder is None else builder.plugins.reclaiming:
            try:
                pieces.extend((plugin, piece) for piece in await plugin.reclaimable())
            except Exception:  # noqa: BLE001 -- plugin code: its failure is logged and the pass goes on
                log.warning("gc_plugin_list_failed", plugin=plugin.name, exc_info=True)
                await job.say(f"failed to list {plugin.name} state")
        if pieces:
            job.run.enter(GCPhase.PLUGIN_STATE)
        now = time.time()
        plan = plan_plugin_state(
            pieces,
            now=now,
            max_age=local.gc_max_age,
            target=target,
            store_device=await run_sync(self.planner().device) if pieces else None,
        )
        freed = 0
        for plugin, piece in plan.aged:
            freed += await self._reclaim(action, plugin, piece, None, now, job)
        last: tuple[int, int] | None = None
        for plugin, piece in plan.pressed:
            if action != PynixdGCAction.EXECUTE:
                await job.say(f"over the target, would delete {self._piece(plugin, piece, now)}")
                continue
            # Settled only once something here freed blocks: `syncfs` before the first reading buys nothing.
            usage = await (self.planner().settled_usage() if freed else self._usage(local))
            if target is None or usage is None or not over_target(usage, target):
                break
            if last is not None and usage[0] >= last[0]:
                # A snapshot holds the blocks, or a writer outran the delete: more deletes would empty every cache
                # for nothing, as `_until_under_target` stops for paths.
                log.warning("gc_plugin_freed_nothing", before=last[0], used=usage[0], total=usage[1])
                await job.say(f"usage {usage[0] / usage[1]:.3f}: deleting plugin state freed nothing on disk")
                break
            got = await self._reclaim(action, plugin, piece, usage[0] - int(usage[1] * target), now, job)
            last = usage if got else None
            freed += got
        response.bytes += freed
        return response

    @staticmethod
    def _piece(plugin: ReclaimingPlugin, piece: Reclaimable, now: float) -> str:
        """*piece* in the words of a pass's lines."""
        why = "left by an interrupted delete" if piece.garbage else f"idle {int(now - piece.last_used)} s"
        return f"{plugin.name} state '{piece.name}', {why}"

    async def _reclaim(
        self,
        action: PynixdGCAction,
        plugin: ReclaimingPlugin,
        piece: Reclaimable,
        need: int | None,
        now: float,
        job: _Job,
    ) -> int:
        """Delete one piece of plugin state, or say a dry run would; the bytes freed."""
        what = self._piece(plugin, piece, now)
        if action != PynixdGCAction.EXECUTE:
            await job.say(f"would delete {what}")
            return 0
        try:
            freed = await plugin.reclaim(piece, need)
        except Exception:  # noqa: BLE001 -- plugin code: its failure is logged and the pass goes on
            log.warning("gc_plugin_reclaim_failed", plugin=plugin.name, piece=piece.name, exc_info=True)
            await job.say(f"failed to delete {plugin.name} state '{piece.name}'")
            return 0
        if freed is None:
            log.info("gc_plugin_state_busy", plugin=plugin.name, piece=piece.name)
            await job.say(f"kept {plugin.name} state '{piece.name}': a build uses it")
            return 0
        log.info(
            "gc_plugin_state_deleted",
            plugin=plugin.name,
            piece=piece.name,
            idle=int(now - piece.last_used),
            bytes=freed,
        )
        await job.say(f"deleted {what}: {freed} bytes freed")
        return freed

    async def _pass(
        self,
        action: PynixdGCAction,
        limit: int | None,
        target: float | None,
        usage: tuple[int, int] | None,
        job: _Job,
        tier: ColdTier | None,
    ) -> tuple[PynixdCollectGarbageResponse, tuple[int, int] | None]:
        """One plan and its deletes, and the disk reading just ahead of the deletes (``None`` when none ran).

        With *tier*, a planned path goes only when the tier covers its closure.
        A bounded pass takes the head of the order whose deletes free the
        bound on disk (:func:`take_until_freed`); NAR sizes only when the store has
        no directory to count in.
        """
        job.run.enter(GCPhase.PLANNING)
        await job.say("planning: reading the roots and the store database")
        volatile = await run_sync(self.planner().volatile_roots)
        # The asked paths too, not only at the delete: a pass that plans them frees too little, and stops over its target.
        vetoed = await self._veto_closure(volatile | self.planner().asked_paths())
        if usage is None and target is not None:
            log.warning("gc_no_disk_usage")
        bound = (
            Bound(used=usage[0], total=usage[1], target=target)
            if target is not None and usage is not None and over_target(usage, target)
            else None
        )
        empty = PynixdCollectGarbageResponse(store_paths=set(), bytes=0)
        try:
            async with self._open_plan(
                pressed=over_target(usage, target), vetoed=vetoed, tier=tier, keeps_recent=job.keeps_recent
            ) as plan:
                job.recent = GCRecent(*plan.young) if plan.young[0] else None
                await job.say(
                    f"volatile veto: rechecked {len(volatile)} living roots, spared {plan.spared} planned paths"
                )
                log.info("gc_volatile_veto", fresh=len(volatile), spared=plan.spared)
                job.spared = plan.spared
                now = int(time.time())
                rows = await plan.weighed(order=self.order, now=now, bound=None, limit=limit)
                if rows is None:
                    return empty, None
                droppable = plan.size - plan.spared
                job.run.droppable = droppable
                await job.say(
                    f"plan: {droppable} droppable paths; the first {len(rows)} hold up to "
                    f"{render_size(sum(size for _, size, _ in rows))}"
                )
                head, freeing = rows, sum(size for _, size, _ in rows)
                counted: int | None = None
                if bound is not None:
                    # Only a run that passes again may stop its count early.
                    again = action == PynixdGCAction.EXECUTE and limit is None
                    head, counted = await self._head(
                        plan, rows, bound, now, job, MEASURE_SECONDS if again else math.inf
                    )
                    freeing = sum(size for _, size, _ in head) if counted is None else counted
                if action != PynixdGCAction.EXECUTE:
                    # A dry-run answers the plan, not the pressure: under its target, a store with
                    # droppable paths must not read as clean. Issue #73. With no reading an execute takes nothing.
                    under = target is not None and bound is None
                    return await self._planned(plan, rows, now, [] if under else head, 0 if under else freeing), None
                rows = head
                if not rows:
                    return empty, None
                batch = await self._closed(plan, [path for path, _, _ in rows])
                batch = await plan.order_batch(batch)
        except DatabaseError:
            # Fail closed: a plan the database could not finish deletes nothing.
            log.warning("gc_plan_failed", exc_info=True)
            return empty, None
        # The plan's connection is closed by here: the deletes below must not
        # run under its read transaction.
        if tier is not None and not await self._cold_still_holds(tier, batch, job):
            return empty, None
        before = await self._usage(self.ctx.local_store)
        if not self.planner().on_disk or set(batch) != {path for path, _, _ in rows}:
            counted = None
        return await self._delete(batch, job, counted), before

    async def _head(
        self,
        plan: SqlPlan | _MemoryPlan,
        rows: list[tuple[str, int, int]],
        bound: Bound,
        now: int,
        job: _Job,
        seconds: float,
    ) -> tuple[list[tuple[str, int, int]], int | None]:
        """The first of *rows*, with their referrers, whose deletes bring the usage to *bound*, and the bytes.

        ``None`` for the bytes when only NAR sizes could say. After *seconds* of counting it answers fewer paths.
        A path takes its referrers along, and they free bytes too: uncounted, they take the store below its
        target. They only add, so the paths that suffice without them are enough to look at.
        """
        job.run.enter(GCPhase.MEASURING)
        need = bound.used - int(bound.target * bound.total)
        head, counted = await self._take(rows, bound, need, seconds)
        closed = await self._closed(plan, [path for path, _, _ in head])
        if set(closed) != {path for path, _, _ in head}:
            weights = {path: (size, age) for path, size, age in head}
            weights |= await plan.weights_of([path for path in closed if path not in weights], now)
            ordered = await run_sync(behind_referrers, closed, await plan.references_in(closed))
            head, counted = await self._take([(path, *weights[path]) for path in ordered], bound, need, seconds)
        nar_bytes = sum(size for _, size, _ in head)
        log.info(
            "gc_bounded_pass",
            target=bound.target,
            usage=bound.used / bound.total,
            need=need,
            freed_on_disk=counted,
            nar_bytes=nar_bytes,
            batch=len(head),
            planned=len(rows),
            youngest_s=min((age for _, _, age in head), default=None),
            seconds=job.run.seconds(),
        )
        freeing = nar_bytes if counted is None else counted
        if freeing >= need:
            text = (
                f"target: the first {len(head)} paths free about {render_size(freeing)}, "
                f"and usage goes from {bound.used / bound.total:.1%} to {bound.target:.1%}"
            )
        elif len(head) < len(rows):
            text = (
                f"target: {bound.target:.1%} takes {render_size(need)}. The first {len(head)} paths free about "
                f"{render_size(freeing)} of it, and the next pass counts on"
            )
        else:
            text = (
                f"target: the whole plan frees about {render_size(freeing)}, "
                f"and {bound.target:.1%} takes {render_size(need)}"
            )
        await job.say(text)
        return head, counted

    async def _take(
        self, rows: list[tuple[str, int, int]], bound: Bound, need: int, seconds: float
    ) -> tuple[list[tuple[str, int, int]], int | None]:
        """The first of *rows* that free *need* bytes, and the bytes; ``None`` when only NAR sizes could say."""
        taken = await self.planner().take_to_free([path for path, _, _ in rows], need, seconds)
        if taken is not None:
            return rows[: len(taken[0])], taken[1]
        sized = [(path, size) for path, size, _ in rows]
        return rows[: len(take_until_below_target(sized, bound.used, bound.total, bound.target))], None

    @staticmethod
    async def _closed(plan: SqlPlan | _MemoryPlan, batch: list[str]) -> list[str]:
        """*batch* closed under referrers again.

        Slicing breaks the referrer closure the planners promise, and gc.cc
        refuses a batch whose referrer rides below the slice. Referrers in the
        plan join, seeds that escape it drop. Issues #69 and #70.
        """
        return batch if not batch or plan.whole(batch) else await plan.close_batch(batch)

    async def _planned(
        self,
        plan: SqlPlan | _MemoryPlan,
        rows: list[tuple[str, int, int]],
        now: int,
        head: list[tuple[str, int, int]],
        freeing: int,
    ) -> PynixdCollectGarbageResponse:
        """A dry-run's answer: *rows* closed under referrers, and *head*, which an execute takes, counted the same way."""
        weights = {path: (size, age) for path, size, age in rows}
        batch = await self._closed(plan, [path for path, _, _ in rows])
        weights |= await plan.weights_of([path for path in batch if path not in weights], now)
        self._log_top(batch, weights)
        takes = len(batch) if head == rows else len(await self._closed(plan, [path for path, _, _ in head]))
        return PynixdCollectGarbageResponse(
            store_paths={StorePath(path) for path in batch},
            bytes=sum(weights[path][0] for path in batch),
            would_take=takes,
            would_free=freeing,
            dead_bytes=plan.dead_bytes,
            held_back=plan.uncovered,
        )

    async def _cold_still_holds(self, tier: ColdTier, batch: list[str], job: _Job) -> bool:
        """Whether the bucket still holds every path of *batch* its record covers.

        One missing path stops the whole pass: dropping it from the batch would leave its referrers in the
        batch, and the next plan, without its row, keeps it and them.
        """
        job.run.enter(GCPhase.VERIFYING)
        # Started is not enough: a cold store that failed or stopped is out of the stores, and its bucket answers nothing.
        serves = self.ctx.started(tier.cold) and self.ctx.stores.get(tier.cold.store_id) is tier.cold
        if tier.cold.gc_cold_verify and not serves:
            log.warning("gc_cold_not_serving", store_id=tier.cold.store_id)
            await job.say("the cold tier does not serve and cannot answer for its paths: this pass deletes nothing")
            return False
        try:
            gone = await tier.missing(batch)
        except CacheFault:
            log.warning("gc_cold_verify_failed", store_id=tier.cold.store_id, exc_info=True)
            text = "the cold tier could not answer for its paths: this pass deletes nothing"
        else:
            if not gone:
                return True
            log.warning("gc_cold_lost_paths", store_id=tier.cold.store_id, paths=len(gone), first=sorted(gone)[:3])
            text = f"the cold tier no longer holds {len(gone)} recorded paths: this pass deletes nothing"
        await job.say(text)
        return False

    async def cold_window(self, tier: ColdTier, budget: int) -> ColdWindow:
        """The uncovered paths a pressed pass would delete first, up to *budget* bytes: what to upload first.

        The plan is the pressed one, every dead path in :attr:`self.order`: the pass the
        watermark starts. Covered paths count toward the budget and cost nothing. The window then
        takes its planned referrers, whatever their weight: a pass keeps a covered path while an
        uncovered referrer stays.
        """
        local = self.ctx.local_store
        db = self.planner().plan_database()
        if db is None:
            return ColdWindow(uncovered=[], covered=0)
        volatile = await run_sync(self.planner().volatile_roots)
        vetoed = await self._veto_closure(volatile)
        live = await self._live_paths(local)
        async with SqlPlan.open(db) as plan:
            await plan.plan(live=live, vetoed=vetoed, cutoff=None)
            await self._protect_recent(plan, keep=not over_target(await self._usage(local), local.gc_full_usage))
            rows = await plan.weighed(order=self.order, now=int(time.time()), bound=None, limit=None)
            window: list[str] = []
            total = 0
            for path, size, _ in rows:
                if total >= budget:
                    break
                total += size
                window.append(path)
            closed = await plan.close_batch(window) if window else []
        covered = await tier.covered(closed)
        head = [path for path in closed if path not in covered]
        log.info(
            "gc_cold_ahead",
            uncovered=len(head),
            budget=budget,
            planned=len(rows),
            window=len(window),
            closed=len(closed),
            covered=len(covered),
        )
        return ColdWindow(uncovered=head, covered=len(covered))

    async def store_state(self) -> tuple[int, ...] | None:
        """What a pressed plan reads that one cheap query sees change: the newest valid row, the valid count,
        and the record's size. ``None`` without pynixd's tables.

        A root that goes away changes none of them: the scheduled pass takes what it frees. ``None`` too when the
        database does not answer: the watch calls this, and an error there would end the daemon.
        """
        db = self.planner().plan_database()
        if db is None:
            return None
        try:
            row = await db.fetchone(f"SELECT max(id), count(*), (SELECT count(*) FROM {HELD_BY_TABLE}) FROM ValidPaths")
        except DatabaseError:
            log.warning("gc_store_state_unread", exc_info=True)
            return None
        return None if row is None else tuple(int(value or 0) for value in row)

    @asynccontextmanager
    async def _open_plan(
        self, *, pressed: bool, vetoed: set[str], tier: ColdTier | None = None, keeps_recent: bool = True
    ) -> AsyncIterator[SqlPlan | _MemoryPlan]:
        """The pass's plan: in SQLite for the age rule on a store with pynixd's tables, else in memory.

        The substituter rule asks the caches about every path, which is not
        a database question, and a store without pynixd's tables has no
        access dates to plan by.
        """
        local = self.ctx.local_store
        max_age = local.gc_max_age
        db = self.planner().plan_database()
        if max_age is None or db is None:
            yield _MemoryPlan(self, {str(path) for path in await self.plan(pressed=pressed, tier=tier)}, vetoed)
            return
        live = await self._live_paths(local)
        async with SqlPlan.open(db) as plan:
            counts = await plan.plan(live=live, vetoed=vetoed, cutoff=None if pressed else int(time.time()) - max_age)
            usage = await self._usage(local)
            if usage is not None and self.planner().on_disk:
                used, total = usage
                local.daemon_client.disk_reclaim = ReclaimSample(
                    free_bytes=total - used, reclaimable_bytes=counts.reclaimable_bytes, at=time.monotonic()
                )
            log.info(
                "gc_plan_lru",
                valid=counts.valid,
                live=counts.live,
                stale=counts.stale,
                pressed=pressed,
                droppable=counts.planned,
                reclaimable_bytes=counts.reclaimable_bytes,
                planner="sqlite",
            )
            if tier is not None:
                kept = await plan.cover(tier.keys)
                log.info("gc_plan_cold", store_id=tier.cold.store_id, kept_uncovered=kept, droppable=plan.size)
            await self._protect_recent(plan, keep=keeps_recent)
            yield plan

    async def _protect_recent(self, plan: SqlPlan, *, keep: bool) -> None:
        """``gc_min_life`` on *plan*: it keeps the paths used within that time, or takes them last."""
        min_life = self.ctx.local_store.gc_min_life
        if not min_life:
            return
        now = int(time.time())
        if not keep:
            await plan.favour_young(min_life, now)
            return
        await plan.keep_young(min_life, now)
        log.info("gc_plan_recent", kept=plan.young[0], bytes=plan.young[1], min_life=min_life, droppable=plan.size)

    async def _mirror_live(self) -> set[str] | None:
        """The mirror's live set over the edges the store's ``keep-outputs`` and ``keep-derivations`` keep, or ``None``.

        A whole-store collection keeps those edges (``gc.cc:598``), and the
        :attr:`~GCAction.DELETE_SPECIFIC` or named :attr:`~GCAction.DELETE_DEAD` a pass sends does not: the
        mirror and the veto are the only places they hold.
        """
        return await self.planner().live(await self._gc_settings())

    async def _gc_settings(self) -> GCSettings:
        """The store's ``keep-outputs`` and ``keep-derivations``; a config that cannot be read keeps both, the safe side."""
        try:
            return GCSettings.from_nix_config(await self.ctx.local_store.read_nix_config(), {})
        except Exception:
            log.warning("gc_settings_unreadable", exc_info=True)
            return GCSettings(keep_outputs=True, keep_derivations=True)

    async def _live_paths(self, local: Store) -> set[str]:
        """The mirror's live set, refreshed just now, or Nix's when there is no mirror.

        A store with no daemon has only the mirror: when it fails (a lost lease refuses its writes), the pass fails.
        """
        mirror = await self._mirror_live()
        if mirror is not None:
            return mirror
        try:
            answer = await local.call(_request(GCAction.RETURN_LIVE, set()))
        except NoDaemonError as exc:
            raise PynixdError(
                f"store {local.store_id}: the liveness mirror did not answer (gc_mirror_refresh_failed), and no Nix"
                " daemon runs to trace the roots: the pass deletes nothing"
            ) from exc
        return {str(path) for path in answer.paths_deleted}

    async def _veto_closure(self, volatile: set[str]) -> set[str]:
        """*volatile* and what it keeps alive: the paths no pass may name.

        With the store's database, the closure follows the edges
        ``keep-derivations`` and ``keep-outputs`` add, as a whole-store
        collection does (``gc.cc:598``). The named :attr:`~GCAction.DELETE_DEAD` a pass sends
        follows references only, so without them a session that holds an
        output loses its ``.drv``, which a Nix client reads from disk
        (``readInvalidDerivation``). nixidae/nixidae#1837. It also follows
        a live derivation to each ``.drv`` it produced, which a Nix client
        reads to resolve a dynamic input (:attr:`LivenessSql.produced_edge`).

        Without the database the daemon answers, over references only. A
        path the veto spares keeps whatever still names it, which is what
        keeps the delete set closed under referrers (``gc.cc:653``). A
        closure nothing can answer falls back to the seeds alone: sparing
        less than the full closure, but never nothing.
        """
        local = self.ctx.local_store
        if not volatile:
            return set()
        db = self.planner().plan_database()
        if db is not None:
            settings = await self._gc_settings()
            try:
                kept = await db.query_closure(
                    volatile,
                    keep_derivations=settings.keep_derivations,
                    keep_outputs=settings.keep_outputs,
                    keep_produced=True,
                )
            except Exception:
                log.warning("gc_veto_closure_failed", exc_info=True)
            else:
                return kept | volatile
        try:
            closed = {str(path) for path in (await local.query_closure(StorePath(path) for path in volatile))}
        except Exception:
            log.warning("gc_veto_closure_failed", exc_info=True)
            return volatile
        # A seed missing from the answer is not valid yet -- an in-flight
        # build's output under a temp root -- and has no closure to add. The
        # rest of the answer still holds, so the seeds join it rather than
        # replace it: on sg1 every pass had such a seed, and the fallback to
        # the seeds alone dropped 404 of 705 paths from the veto. #1098.
        return closed | volatile

    def _log_top(self, ordered: list[str], weights: dict[str, tuple[int, int]], count: int = 10) -> None:
        """The first planned paths, for the dry-run to show first.

        The response carries a set, which has no order, so the ranking
        travels in the logs instead: the journal keeps it, and the CLI
        prints what the daemon logged.
        """
        log.info(
            "gc_weights_top",
            order=self.order.name,
            top=[{"path": path, "bytes": weights[path][0], "age_s": weights[path][1]} for path in ordered[:count]],
        )

    async def plan(self, *, pressed: bool = False, tier: ColdTier | None = None) -> set[StorePath]:
        """The paths that may leave the store.

        Two rules, picked by :attr:`gc_max_age` on the local store. ``None`` keeps
        the substituter rule below; a number of seconds picks the age rule,
        which needs no substituter: dead and unreferenced for that long goes,
        whether or not any cache holds it. Setting the number is the operator
        taking ownership of the store's old paths, and the default keeps the
        cache behaviour.

        *pressed* lifts the age from the age rule: every dead path goes. A
        node that builds all day refreshes its build inputs all day, so on
        sg1 18000 paths were dead, fewer than 300 of them a day unreferenced,
        and a disk over its watermark found nothing to free. #1098. The substituter
        rule ignores it: there the cache is what makes a delete safe.

        Both rules refresh Python liveness, falling back to Nix only when unavailable.

        *tier* adds to the substituter rule and narrows the age rule: a path its
        record covers counts as held, and an aged path it does not cover stays.
        """
        local = self.ctx.local_store
        max_age = local.gc_max_age
        if max_age is None:
            return await self._plan_deferred(local, tier)
        planned = await self._plan_lru(local, None if pressed else max_age)
        if tier is None:
            return planned
        return await self._covered_part(local, planned, tier)

    async def _covered_part(self, local: Store, planned: set[StorePath], tier: ColdTier) -> set[StorePath]:
        """*planned* minus each uncovered path and its closure: what may go and keep the set closed under referrers."""
        covered = await tier.covered({str(path) for path in planned})
        uncovered = {path for path in planned if str(path) not in covered}
        if not uncovered:
            return planned
        with unmarked():
            keep = await local.query_closure(uncovered)
        if not uncovered <= keep:
            log.error("gc_closure_incomplete", asked=len(uncovered), answered=len(keep))
            return set()
        return planned - keep

    async def _plan_deferred(self, local: Store, tier: ColdTier | None = None) -> set[StorePath]:
        """The paths that may leave the store.

        A path stays when no substituter confirms it, and so does everything
        that path references. The drop set is therefore the complement of the
        reference closure of the unconfirmed paths, which makes it closed under
        referrers: a path unique to this store keeps the cached paths under it.

        Closed under referrers is also what makes the delete work at all.
        ``gc.cc:653`` refuses a named path whose referrer is not named in the
        same request, so the set travels together.

        Python resolves roots and their reference closure before selecting paths.
        """
        stores = [store for store in self.ctx.stores.values() if store.gc_defer]
        if not stores and tier is None:
            return set()

        all_paths = await require(local, IndexedStore).query_all_valid_paths()
        if not all_paths:
            return set()

        held: set[StorePath] = set()
        if tier is not None:
            held = {StorePath(path) for path in await tier.covered({str(path) for path in all_paths})}
        for store in stores:
            held |= await self._held_by(store, all_paths)

        unheld = all_paths - held
        # Unmarked, like the weighing: these are candidates under judgment,
        # and naming them must not freshen them.
        with unmarked():
            keep = await local.query_closure(unheld)
        if not unheld <= keep:
            # `DaemonStore.op_query_closure` answers an empty set for a store that
            # does not carry the feature, and the difference below would then
            # be the whole store.
            log.error("gc_closure_incomplete", asked=len(unheld), answered=len(keep))
            return set()

        mirror = await self._mirror_live()
        if mirror is None:
            live: set[StorePath] = {
                StorePath(path) for path in (await local.call(_request(GCAction.RETURN_LIVE, set()))).paths_deleted
            }
        else:
            live = {StorePath(path) for path in mirror}
        droppable = all_paths - keep - live
        log.info("gc_plan", valid=len(all_paths), held=len(held), live=len(live), droppable=len(droppable))
        return droppable

    async def _plan_lru(self, local: Store, max_age: int | None) -> set[StorePath]:
        """The dead paths nothing referenced for *max_age* seconds; ``None`` takes every dead path.

        ``PynixdPathAccess`` dates each path, and a path with no access row
        dates from its registration. Python resolves the live set. The set is
        closed under referrers so Nix accepts it (``gc.cc:653``), which pulls
        in dead referrers even when they are fresh — deleting a path takes
        what still names it. A failure anywhere plans nothing: an LRU pass
        that cannot see the whole state deletes nothing.
        """
        all_paths = await require(local, IndexedStore).query_all_valid_paths()
        if not all_paths:
            return set()

        live_paths = await self._mirror_live()
        if live_paths is None:
            live = {str(path) for path in (await local.call(_request(GCAction.RETURN_LIVE, set()))).paths_deleted}
        else:
            live = live_paths
        dead = {str(path) for path in all_paths} - live

        if max_age is None:
            stale = dead
        else:
            found = await self.planner().stale_since(max_age)
            if found is None:
                return set()
            stale = found
        seeds = dead & stale

        closed = await self.planner().referrer_closure(seeds)
        if closed is None:
            return set()
        droppable = {path for path in closed if path in dead}
        log.info(
            "gc_plan_lru",
            valid=len(all_paths),
            live=len(live),
            stale=len(stale),
            pressed=max_age is None,
            droppable=len(droppable),
        )
        return {StorePath(path) for path in droppable}

    async def _order_batch(self, local: Store, batch: list[str]) -> list[str]:
        """Resolve the whole graph in Python before dividing it into delete groups."""
        references = await self._references(local, batch) if batch else None
        return [] if references is None else await run_sync(referrer_first, batch, references)

    async def _references(self, local: Store, batch: list[str]) -> dict[str, set[str]] | None:
        """What each path of *batch* refers to, or ``None`` when *local* does not answer for all of them."""
        try:
            with unmarked():
                response = await local.execute(QueryPathInfosRequest(paths={StorePath(path) for path in batch}))
        except Exception:
            log.warning("gc_delete_order_failed", exc_info=True)
            return None
        references = {str(info.path): {str(ref) for ref in info.info.references} for info in response.infos}
        if not set(batch) <= references.keys():
            log.warning("gc_delete_order_incomplete", asked=len(batch), answered=len(references))
            return None
        return references

    async def _held_by(self, store: Store, paths: set[StorePath]) -> set[StorePath]:
        """The paths of *paths* that *store* confirms it has.

        A store that cannot answer confirms nothing, so an unreachable
        substituter keeps every path it would have released.

        ``WantMassQuery`` does not stop the sweep. That flag asks a client
        that nobody configured to leave the cache alone, and :attr:`gc_defer` is an
        operator naming this store. ``nix copy --to file://`` writes ``0`` into
        every cache it makes, so honouring it here would make the flag useless
        for a lab cache. :meth:`BinaryCacheStore.query_valid_paths` asks for one
        narinfo at a time, so the sweep cannot flood a cache either way.
        """
        if not store.want_mass_query:
            log.debug("gc_store_asked_despite_wantmassquery", store_id=str(store.store_id))
        try:
            return await store.query_valid_paths(paths)
        except Exception:
            log.warning("gc_store_query_failed", store_id=str(store.store_id), exc_info=True)
            return set()

    async def _delete(self, batch: list[str], job: _Job, counted: int | None = None) -> PynixdCollectGarbageResponse:
        """Delete the batch in one collection (:meth:`PolicyGcStore.delete_dead`).

        *counted* is what its files free on disk, where the pass has counted them.
        """
        local = self.ctx.local_store
        if not batch:
            return PynixdCollectGarbageResponse(store_paths=set(), bytes=0)
        store = require(local, PolicyGcStore)
        physical = await self.planner().space_of(batch) if counted is None else counted
        await local.probe()
        await job.say(f"deleting '{batch[0]}'" if len(batch) == 1 else f"deleting {len(batch)} paths")
        job.run.start_batch(len(batch))
        job.said = time.monotonic()
        result = await store.delete_dead(batch, job.deleted)
        deleted = set(result.deleted)
        freed = result.freed
        if physical is not None:
            remaining = 0 if deleted == set(batch) else await self.planner().space_of(set(batch) - deleted)
            if remaining is not None:
                freed = max(0, physical - remaining)
        kept = len(batch) - len(deleted)
        log.info(
            "gc_pass_done",
            deleted=len(deleted),
            kept=kept,
            failed=result.failed,
            bytes=freed,
            seconds=job.run.seconds(),
            paths=sorted(deleted),
        )
        if result.failed:
            await job.say("the collection stopped at an error; the next pass takes what it left")
        if kept:
            await job.say(f"kept {kept} paths that a root, a referrer or a client still needs")
        await job.say(f"deleted {len(deleted)} paths, {freed} bytes freed")
        return PynixdCollectGarbageResponse(store_paths={StorePath(p) for p in deleted}, bytes=freed)

    async def _usage(self, local: Store) -> tuple[int, int] | None:
        """``(used, total)`` bytes of what holds the store's paths: its file system, or its bucket."""
        usage = await store_usage(local)
        self.ctx.gc_activity.measured(usage)
        return usage


async def store_usage(local: Store) -> tuple[int, int] | None:
    """``(used, total)`` bytes that :attr:`gc_high_watermark` and :attr:`gc_target_usage` are fractions of."""
    return await _planner_of(local).usage()


def _planner_of(local: Store) -> GarbagePlanner:
    """PolicyGC's reads of *local*; :exc:`Unsupported` for a store that does not collect by policy."""
    return require(local, PolicyGcStore).garbage_planner()
