"""The collector's cold tier: an ``s3://`` store the local store's paths go to before they leave. nixidae/nixidae#1417.

One invariant: a narinfo in the bucket means its whole closure is in the bucket or in a :attr:`gc_stable`
store. :meth:`upload_closure` keeps it by uploading references first and stopping at the first refusal, so
a referrer never goes up over a missing reference.

``PynixdHeldBy`` records each answer: the bucket's :attr:`UPLOADED` or :attr:`PRESENT`, and a stable store's hit.
The collector reads that record, not the network, for every planned path.
"""

from __future__ import annotations

import time
from dataclasses import asdict, dataclass
from typing import TYPE_CHECKING, Final

import anyio
import structlog

from nix_daemon_protocol import StorePath
from nix_daemon_protocol.query_path_infos import QueryPathInfosRequest
from pynixd_store.errors import BucketObjectGone
from pynixd_store.gc_sql import referrer_first
from pynixd_store.held_by_tables import UNVOUCHED
from pynixd_store.local_store_db import DatabaseError

from . import metrics
from .cold_losses import LossLog
from .cold_queue import Lane, Stage, UploadQueue
from .exceptions import BackendError, CacheFault, PathGone
from .store.abilities import PolicyGcStore, require
from .store.base import unmarked
from .store.s3_binary_cache import S3BinaryCacheStore
from .store.s3_upload import Uploaded

if TYPE_CHECKING:
    from collections.abc import Collection

    from anyio.abc import TaskGroup

    from nix_daemon_protocol.query_path_infos import QueryPathInfosResponse
    from pynixd_store.local_store_db import LocalStoreDB

    from .cold_losses import Losses
    from .cold_queue import Work
    from .context import PynixdContext
    from .store.base import Store
    from .store.binary_cache import StagedNar

log = structlog.get_logger(__name__)

VERIFY_CONCURRENCY: Final = 16
"""HEAD requests in flight while a pass asks the bucket for its recorded paths."""


@dataclass(frozen=True, slots=True)
class ClosureUpload:
    """What one :meth:`upload_closure` found and did, in paths."""

    closure: int
    recorded: int
    """Held already, by the record."""
    stable: int
    """Held by a stable store, recorded now."""
    uploaded: int
    present: int
    """The bucket had it and the record did not."""


class ColdTier:
    def __init__(self, cold: S3BinaryCacheStore, stable: list[Store], local: PolicyGcStore) -> None:
        self.cold = cold
        self.stable = stable
        self.local = local
        cold.vouched = self._vouched

    async def _vouched(self, path: StorePath) -> bool:
        """Whether pynixd answers for *path*. One that a build outside the sandbox made goes up unsigned, so that no
        client takes it from the bucket for pynixd's own."""
        return not await self._db().held_by.held({UNVOUCHED}, (str(path),))

    @classmethod
    def of(cls, ctx: PynixdContext) -> ColdTier | None:
        """The configured cold tier, or ``None``; :exc:`ValueError` for more than one."""
        cold = [store for store in ctx.stores.values() if isinstance(store, S3BinaryCacheStore) and store.gc_cold]
        if not cold:
            return None
        if len(cold) > 1:
            raise ValueError(f"one gc_cold store at most, and {', '.join(sorted(s.store_id for s in cold))} set it")
        stable = [store for store in ctx.stores.values() if store.gc_stable and store is not cold[0]]
        return cls(cold[0], stable, require(ctx.local_store, PolicyGcStore))

    @property
    def keys(self) -> set[str]:
        """The ``PynixdHeldBy`` stores whose rows cover a path."""
        return {self.cold.held_key, *(store.held_key for store in self.stable)}

    def _db(self) -> LocalStoreDB:
        db = self.local.garbage_planner().plan_database()
        if db is None:
            raise RuntimeError(f"the cold tier needs pynixd's tables in {self.local.store_id}'s database")
        return db

    async def covered(self, paths: Collection[str]) -> set[str]:
        """The paths of *paths* the record shows held by the cold tier or a stable store."""
        return await self._db().held_by.held(self.keys, paths)

    async def missing(self, paths: Collection[str]) -> set[str]:
        """The paths of *paths* that only the bucket's record covers and the bucket no longer holds.

        Their rows go, so the next plan keeps them. With :attr:`gc_cold_verify` off the record stands unasked.
        Raises :exc:`CacheFault` when the bucket cannot answer.
        """
        if not self.cold.gc_cold_verify:
            return set()
        db = self._db()
        stable = await db.held_by.held({store.held_key for store in self.stable}, paths)
        ask = sorted(await db.held_by.held({self.cold.held_key}, paths) - stable)
        gone: set[str] = set()
        faults: list[CacheFault] = []
        limiter = anyio.CapacityLimiter(VERIFY_CONCURRENCY)

        async def one(path: str) -> None:
            async with limiter:
                try:
                    held = await self.cold.holds(StorePath(path))
                except CacheFault as fault:
                    # Raised in the group, it would reach the caller in an exception group.
                    faults.append(fault)
                    tg.cancel_scope.cancel()
                    return
                if not held:
                    gone.add(path)

        async with anyio.create_task_group() as tg:
            for path in ask:
                tg.start_soon(one, path)
        if faults:
            raise faults[0]
        await db.held_by.forget(self.cold.held_key, gone)
        metrics.COLD_LOST.inc(len(gone))
        if self.cold.losses is not None:
            self.cold.losses.forgot(gone)
        log.info("cold_verified", store_id=self.cold.store_id, asked=len(ask), gone=len(gone))
        return gone

    async def forget_lost(self, losses: Losses) -> set[str]:
        """Drop the rows of what the bucket answered it does not have; the paths whose rows are gone.

        A row as new as the answer stays: a client asks for a path, the build makes it, and its upload may land
        before this runs.
        """
        gone: set[str] = set()
        if losses.hash_parts:
            held_by = self._db().held_by
            bases = [f"{self.cold.store_dir}/{hash_part}" for hash_part in losses.hash_parts]
            gone = await held_by.recorded_of_hashes(self.cold.held_key, bases, min(losses.hash_parts.values()))
            await held_by.forget(self.cold.held_key, gone)
        if gone:
            metrics.COLD_LOST.inc(len(gone))
            log.warning("cold_lost_paths", store_id=self.cold.store_id, paths=len(gone), first=sorted(gone)[:3])
        return gone | losses.forgotten

    async def upload_closure(self, paths: Collection[StorePath]) -> ClosureUpload:
        """Put the closure of *paths* in the bucket, minus what a stable store holds, references first.

        Raises :exc:`CacheFault` at the first refusal, and :exc:`PathGone` when a path left the local store; each path
        uploaded before it stays recorded.
        """
        db = self._db()
        # Reading a candidate must not freshen it: the access date is what ages it out.
        with unmarked():
            closure = {str(path) for path in await self.local.query_closure(paths)}
        if not {str(path) for path in paths} <= closure:
            raise PathGone(f"{self.local.store_id} answered a closure without its seeds")
        recorded = await db.held_by.held(self.keys, closure)
        todo = closure - recorded
        now = int(time.time())
        stable = 0
        for store in self.stable:
            if not todo:
                break
            held = {str(path) for path in await _held_by(store, todo)}
            await db.held_by.record(store.held_key, held, now)
            stable += len(held)
            todo -= held
        with unmarked():
            infos: QueryPathInfosResponse = await self.local.execute(
                QueryPathInfosRequest(paths={StorePath(p) for p in todo})
            )
        references = {str(info.path): {str(ref) for ref in info.info.references} for info in infos.infos}
        if references.keys() != todo:
            raise PathGone(f"{self.local.store_id} answered no path info for {sorted(todo - references.keys())[:3]}")
        counts = {Uploaded.UPLOADED: 0, Uploaded.PRESENT: 0}
        for path in reversed(referrer_first(sorted(todo), references)):
            outcome = await self.cold.upload(self.local, StorePath(path))
            await db.held_by.record(self.cold.held_key, (path,), int(time.time()))
            counts[outcome] += 1
        report = ClosureUpload(
            closure=len(closure),
            recorded=len(recorded),
            stable=stable,
            uploaded=counts[Uploaded.UPLOADED],
            present=counts[Uploaded.PRESENT],
        )
        log.info("cold_closure_uploaded", store_id=self.cold.store_id, seeds=len(paths), **asdict(report))
        return report


STOP_AFTER_REFUSALS: Final = 10
"""Distinct paths refused for good with no upload between them: then the bucket or its credentials are wrong."""

_BACKOFF_FIRST_S: Final = 1.0
_BACKOFF_MAX_S: Final = 300.0


def _next_backoff(last: float) -> float:
    return min(max(last * 2, _BACKOFF_FIRST_S), _BACKOFF_MAX_S)


class ColdUploader:
    """The cold tier's upload queue and its workers: every uncovered local path goes up. nixidae/nixidae#1600.

    The queue is the record's complement: each valid path that ``PynixdHeldBy`` shows in no covering store.
    :meth:`run` fills it from the database, then reads each new row. :meth:`urge` puts what the collector waits on first.
    A narinfo goes up only once the record covers each reference, and the record takes a path only once its
    narinfo is in. Nothing asks the bucket before an upload: a second upload writes the same objects.
    """

    def __init__(self, tier: ColdTier, *, workers: int, poll: float) -> None:
        self.tier = tier
        self.queue = UploadQueue()
        self.stopped = False
        self._workers = workers
        self._poll = poll
        self._last_row = 0
        self._newest_row = 0
        """The newest valid path at the last fill. Every row up to it is committed by the next one."""
        self._staged: dict[str, StagedNar] = {}
        self._wake = anyio.Event()
        self._backoff = 0.0
        """The pause of every worker after a database fault: the database is shared."""
        self._resume_at = 0.0
        self._path_backoff: dict[str, float] = {}
        """The last backoff of each path the bucket failed: its fault pauses that path alone."""
        self._refused: set[str] = set()
        self._scope: anyio.CancelScope | None = None
        self._tg: TaskGroup | None = None

    async def run(self) -> None:
        log.info("cold_uploader_started", store_id=self.tier.cold.store_id, workers=self._workers)
        async with anyio.create_task_group() as tg:
            self._scope = tg.cancel_scope
            self._tg = tg
            await self._refilled()
            tg.start_soon(self._follow)
            for _ in range(self._workers):
                tg.start_soon(self._work)

    async def refill(self) -> int:
        """Queue each uncovered path registered since the last fill; answers how many are new."""
        held_by = self.tier._db().held_by
        newest = await held_by.newest_row()
        rows = await held_by.uncovered(self.tier.keys, self._last_row)
        # Where every path is covered no row comes back, and the next fill would read the whole table again. One fill
        # behind: PostgreSQL can commit a row after one with a larger id.
        self._last_row = max(self._last_row, self._newest_row, rows[-1][0] if rows else 0)
        self._newest_row = newest
        added = self.queue.add(path for _, path in rows)
        if added:
            log.info("cold_queue_filled", added=added, **self.queue.depth())
        self._changed()
        return added

    async def requeue(self, paths: Collection[str]) -> None:
        """Queue the valid paths of *paths* again: the bucket lost them, and the fill reads new rows only."""
        self.queue.uncover(paths)
        self.queue.add(await self.tier._db().held_by.uncovered_of(self.tier.keys, paths))
        self._changed()

    async def urge(self, paths: Collection[str]) -> set[str]:
        """Queue the uncovered closure of *paths* first, references before referrers.

        Answers the paths of *paths* still to cover: :meth:`queue.pending` of it shrinks as :meth:`progress` wakes.
        """
        if not paths:
            return set()
        with unmarked():
            closure = {str(path) for path in await self.tier.local.query_closure(StorePath(path) for path in paths)}
        self.queue.add(await self.tier._db().held_by.uncovered_of(self.tier.keys, closure), Lane.URGENT)
        self._changed()
        return self.queue.pending(paths)

    async def progress(self) -> None:
        """Wait until the queue changes: a path covered, dropped or parked, or the tier stopped."""
        if not self.stopped:
            await self._wake.wait()

    def wake(self) -> None:
        """End each :meth:`progress` that waits: what its caller reads beside the queue has changed."""
        self._changed()

    def stop(self) -> None:
        """Upload nothing from now on, and end each :meth:`progress`."""
        self.stopped = True
        self._changed()

    async def _follow(self) -> None:
        while True:
            # Polled: a nix-daemon, or the other process of a hand-over, registers paths this process never
            # hears of. The query reads only the rows above the last one it saw.
            await anyio.sleep(self._poll)
            await self._refilled()

    async def _refilled(self) -> None:
        """:meth:`refill`; a database that does not answer leaves the rows to the next poll. Raised, it would end the daemon."""
        try:
            await self.refill()
        except DatabaseError as e:
            metrics.COLD_UPLOAD_FAULTS.labels(kind="transient").inc()
            log.warning("cold_refill_failed", retry=self._poll, error=str(e))

    def _changed(self) -> None:
        for state, count in self.queue.depth().items():
            metrics.COLD_QUEUE_PATHS.labels(state=state).set(count)
        self._wake.set()
        self._wake = anyio.Event()

    def _covers(self, path: str) -> None:
        self.queue.covered(path)
        self._backoff = 0.0
        self._path_backoff.pop(path, None)
        self._refused.clear()

    async def _work(self) -> None:
        while not self.stopped:
            if (delay := self._resume_at - time.monotonic()) > 0:
                # A bucket that fails answers no sooner for being asked again.
                await anyio.sleep(delay)
            work = self.queue.take()
            if work is None:
                await self._wake.wait()
                continue
            try:
                if work.stage is Stage.NAR:
                    await self._nar(work.path)
                else:
                    await self._publish(work.path)
            except PathGone:
                log.info("cold_path_gone", path=work.path)
                self._parked(self.queue.drop(work.path))
            except CacheFault as e:
                if e.transient:
                    self._bucket_fault(work, e)
                else:
                    self._refuse(work.path, e)
            except DatabaseError as e:
                # A busy or locked database: the record could not be read or written, so the work stands.
                self._database_fault(work, e)
            except (BackendError, BucketObjectGone) as e:
                # The path's own files fail to read, as when a hard reset left them short of their path info, or
                # a bucket store's object for it is gone. It is that path's failure, not the uploader's: escaping
                # here ended the daemon on every restart. nixidae/nixidae#1698; sg1's bucket central, 2026-12-14.
                self._damaged(work.path, e)
            finally:
                self._changed()

    async def _nar(self, path: str) -> None:
        db = self.tier._db()
        for store in self.tier.stable:
            if await _held_by(store, {path}):
                await db.held_by.record(store.held_key, (path,), int(time.time()))
                metrics.COLD_UPLOADED.labels(by="stable").inc()
                self._covers(path)
                return
        staged = await self.tier.cold.stage(self.tier.local, StorePath(path))
        metrics.COLD_UPLOADED_BYTES.inc(staged.digest.size)
        references = {str(ref) for ref in staged.info.info.references} - {path}
        uncovered = references - await db.held_by.held(self.tier.keys, references)
        self._staged[path] = staged
        self._parked(self.queue.staged(path, uncovered))

    async def _publish(self, path: str) -> None:
        await self.tier.cold.publish(self._staged[path])
        await self.tier._db().held_by.record(self.tier.cold.held_key, (path,), int(time.time()))
        del self._staged[path]
        metrics.COLD_UPLOADED.labels(by="bucket").inc()
        self._covers(path)

    def _parked(self, paths: list[str]) -> None:
        for path in paths:
            self._staged.pop(path, None)
            self._path_backoff.pop(path, None)
        if paths:
            log.warning("cold_paths_parked", paths=len(paths), first=paths[:3])

    def _bucket_fault(self, work: Work, fault: CacheFault) -> None:
        """Back off *work*'s path alone. One object R2 refused 106 times paused every path, and GC freed
        nothing while the store filled (sg1, 2026-12-02; nixidae/nixidae#1823)."""
        metrics.COLD_UPLOAD_FAULTS.labels(kind="transient").inc()
        backoff = _next_backoff(self._path_backoff.get(work.path, 0.0))
        self._path_backoff[work.path] = backoff
        self.queue.defer(work)
        if self._tg is None:
            raise RuntimeError("the cold uploader defers work only while it runs")
        self._tg.start_soon(self._resume, work.path, backoff)
        log.warning("cold_upload_fault", path=work.path, backoff=backoff, error=str(fault))

    async def _resume(self, path: str, delay: float) -> None:
        await anyio.sleep(delay)
        self.queue.resume(path)
        self._changed()

    def _database_fault(self, work: Work, fault: DatabaseError) -> None:
        metrics.COLD_UPLOAD_FAULTS.labels(kind="transient").inc()
        self.queue.retry(work)
        self._backoff = _next_backoff(self._backoff)
        self._resume_at = max(self._resume_at, time.monotonic() + self._backoff)
        log.warning("cold_upload_fault", path=work.path, backoff=self._backoff, error=str(fault))

    def _damaged(self, path: str, error: BackendError | BucketObjectGone) -> None:
        """Park a path whose local files cannot be read. Not a refusal: the bucket did nothing wrong, so it does
        not count toward stopping the tier."""
        metrics.COLD_UPLOAD_FAULTS.labels(kind="damaged").inc()
        log.error("cold_path_damaged", path=path, error=str(error))
        self._parked(self.queue.park(path))

    def _refuse(self, path: str, fault: CacheFault) -> None:
        metrics.COLD_UPLOAD_FAULTS.labels(kind="permanent").inc()
        log.error("cold_upload_refused", path=path, status=fault.status, error=str(fault))
        self._parked(self.queue.park(path))
        self._refused.add(path)
        if len(self._refused) >= STOP_AFTER_REFUSALS:
            self.stopped = True
            metrics.COLD_STOPPED.set(1)
            log.error("cold_tier_stopped", store_id=self.tier.cold.store_id, refused=len(self._refused))
            if self._scope is not None:
                self._scope.cancel()


class LossWatch:
    """Corrects the record when the bucket answers that it lacks a path the record says it holds.

    A stale row deletes the last copy: a pass takes the path as covered, and the uploader never sends it. A 404
    reaches here from any read of the bucket, so a path nobody asks for is found only by :attr:`gc_cold_verify`.
    """

    def __init__(self, tier: ColdTier, uploader: ColdUploader | None) -> None:
        self.tier = tier
        self.uploader = uploader
        self.log = LossLog()
        tier.cold.losses = self.log

    async def run(self) -> None:
        backoff = 0.0
        while True:
            losses = await self.log.take()
            try:
                gone = await self.tier.forget_lost(losses)
                if gone and self.uploader is not None:
                    await self.uploader.requeue(gone)
            except DatabaseError as e:
                self.log.restore(losses)
                backoff = _next_backoff(backoff)
                log.warning("cold_losses_unhandled", backoff=backoff, error=str(e))
                await anyio.sleep(backoff)
            else:
                backoff = 0.0


async def _held_by(store: Store, paths: set[str]) -> set[StorePath]:
    """What *store* answers it holds; a store that cannot answer holds nothing."""
    try:
        valid = await store.query_valid_paths(StorePath(path) for path in paths)
    except Exception:
        log.warning("cold_stable_query_failed", store_id=str(store.store_id), exc_info=True)
        return set()
    return valid
