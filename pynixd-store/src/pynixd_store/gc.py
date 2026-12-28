"""The collection's reads over a local store: its roots, its database, its disk.

The functions are pure over their arguments or read only the file system, so
a pass's order and bound are asserted without a store. :class:`GarbagePlanner`
reads the store's state. The collector in pynixd chooses, streams to the
client and deletes through the daemon.
"""

from __future__ import annotations

import ctypes
import math
import os
import stat
import time
from collections import deque
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any

import structlog
from anyio.to_thread import run_sync

from .database import DatabaseBusy
from .liveness import RootsTracker, walk_volatile
from .local_store_db import LocalStoreDB

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Iterable, Mapping, Sequence

    from .asked import AskedPaths
    from .builder.plugin import Reclaimable
    from .collect import GCSettings
    from .store_layout import StoreLayout

log = structlog.get_logger(__name__)

_LIBC = ctypes.CDLL(None, use_errno=True)


def sync_filesystem(directory: str | Path) -> None:
    """Commit what the file system holding *directory* still owes, so ``statvfs`` counts freed blocks.

    btrfs returns a deleted file's extents at the next transaction commit,
    30 s after by default, and ZFS at the next transaction group. ``syncfs``
    commits one file system; ``sync`` (macOS has no ``syncfs``) commits all.
    """
    fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
    try:
        sync_filesystem_of(fd, directory)
    finally:
        os.close(fd)


def sync_filesystem_of(fd: int, directory: str | Path) -> None:
    """:func:`sync_filesystem` of *directory*, which *fd* has open."""
    syncfs = getattr(_LIBC, "syncfs", None)
    if syncfs is None:
        os.sync()
        return
    if syncfs(fd) != 0:
        errno = ctypes.get_errno()
        raise OSError(errno, os.strerror(errno), str(directory))


def pressure_usage(directory: str | Path) -> tuple[int, int]:
    """``(used, total)`` bytes with pressure measured the way ``df`` measures it.

    :func:`shutil.disk_usage` counts ``bfree`` (blocks free to anyone, root
    included) as free, but a writer that is not root can only spend
    ``bavail``. On btrfs the two diverge by tens of percent of the disk,
    so a ``bfree`` gauge reads relief long before ``df`` -- and kubelet --
    agree. Read ``statvfs`` directly and count everything but ``bavail`` as
    used. Issue nixidae/nixidae#11.
    """
    vfs = os.statvfs(directory)
    total = vfs.f_blocks * vfs.f_frsize
    return ((vfs.f_blocks - vfs.f_bavail) * vfs.f_frsize, total)


def over_target(usage: tuple[int, int] | None, target: float | None) -> bool:
    """Whether the disk holds more than the pass's target allows: the age rule yields then."""
    if target is None or usage is None:
        return False
    used, total = usage
    return total > 0 and used / total > target


@dataclass(frozen=True, slots=True)
class DeleteOrder:
    """The score a pass deletes by, highest first: one rule in three spellings.

    :attr:`score` takes ``(nar_size, age_seconds)``. :attr:`sqlite` and
    :attr:`postgres` are SQL expressions over ``w.size`` and ``w.age`` that
    must compute the same double: the SQL plan and the in-memory plan cut
    the same prefix only when they agree to the bit. Equal scores fall to
    the bigger path, then to the path string. ``tests/unit/test_gc_sql_plan.py``
    holds every order to that.
    """

    name: str
    score: Callable[[int, int], float]
    sqlite: str
    postgres: str


SPACE_TIME = DeleteOrder(
    name="space-time",
    score=lambda size, age: float(size) * float(age),
    # A float product, not an integer one: 100 GB idle for 3 years passes
    # int64, where SQLite turns to REAL and Postgres raises.
    sqlite="1.0 * w.size * w.age",
    postgres="w.size::float8 * w.age::float8",
)
"""Bytes times seconds since a client last referenced the path: what keeping it has cost.

A big idle path goes first and a big path in use goes last. Disk pressure
decides how much a pass deletes, not the order: under a size-led order a
full disk deleted vllm on sg1 minutes after its last use. nixidae/nixidae#1650.
"""


def by_weight(weights: Mapping[str, tuple[int, int]], order: DeleteOrder = SPACE_TIME) -> list[str]:
    """The paths in delete order. *weights* maps the path string to ``(nar_size, age_seconds)``."""
    scored = {path: order.score(size, age) for path, (size, age) in weights.items()}
    return sorted(scored, key=lambda path: (-scored[path], -weights[path][0], path))


def take_until_below_target(ordered: Sequence[tuple[str, int]], used: int, total: int, target: float) -> list[str]:
    """The leading paths whose removal projects usage under *target*.

    Pure, for the same reason. *ordered* is ``(path, size)`` heaviest first;
    the walk stops at the first prefix whose freed bytes bring ``used / total``
    to or under the fraction. A target already met takes nothing; a target
    no prefix meets takes everything.
    """
    batch: list[str] = []
    freed = 0
    for path, size in ordered:
        if (used - freed) / total <= target:
            break
        batch.append(path)
        freed += size
    return batch


@dataclass(frozen=True, slots=True)
class PluginPlan[T]:
    """Which pieces of plugin state a pass deletes, each paired with its owner.

    :attr:`aged` goes whole. :attr:`pressed` goes oldest first, while the store's disk stays over the target.
    """

    aged: list[tuple[T, Reclaimable]]
    pressed: list[tuple[T, Reclaimable]]


def plan_plugin_state[T](
    pieces: Iterable[tuple[T, Reclaimable]],
    *,
    now: float,
    max_age: int | None,
    target: float | None,
    store_device: int | None,
) -> PluginPlan[T]:
    """The store paths' rules over plugin state (nixidae/nixidae#1946).

    With a target, a piece on the store's file system yields to pressure alone, as a dead path does: an idle
    piece stays while the disk is under the target. A piece on another file system frees nothing the target
    measures, so the age rule decides it, as it decides every piece without a target. Garbage goes first, always.
    """
    aged: list[tuple[T, Reclaimable]] = []
    pressed: list[tuple[T, Reclaimable]] = []
    for owner, piece in sorted(pieces, key=lambda pair: (not pair[1].garbage, pair[1].last_used)):
        if piece.garbage:
            aged.append((owner, piece))
        elif target is not None and piece.device == store_device:
            pressed.append((owner, piece))
        elif max_age is not None and now - piece.last_used > max_age:
            aged.append((owner, piece))
    return PluginPlan(aged, pressed)


def take_until_freed(
    ordered: Iterable[str], store_dir: Path, need: int, seconds: float = math.inf
) -> tuple[list[str], int]:
    """The leading paths whose deletes free *need* bytes on disk, and the bytes they free.

    After *seconds* it takes no further path, however few bytes it has; it always takes one.

    A NAR size is no measure of that: two sparse images on dynhetz held
    17.2 GB of NAR and 144 MB of blocks, and a file ``.links`` shares with a
    live path frees nothing. So the walk counts :attr:`st_blocks` of each inode
    once the prefix holds every name of it but one: the last is its ``.links``
    entry, which the collector unlinks with it (:func:`unlink_unshared_links`). Compression
    still overstates the bytes; the run's settled reading answers for that.
    Reads the file system: call it in a thread.
    """
    names: dict[tuple[int, int], int] = {}
    batch: list[str] = []
    freed = 0
    deadline = time.monotonic() + seconds
    for top in ordered:
        if freed >= need or (batch and time.monotonic() >= deadline):
            break
        batch.append(top)
        pending = [store_dir / Path(top).name]
        while pending:
            current = pending.pop()
            try:
                st = os.lstat(current)
                # Another collection or a build moves files meanwhile: what cannot be read counts for nothing.
                names_in = os.listdir(current) if stat.S_ISDIR(st.st_mode) else None
            except OSError:
                continue
            if names_in is not None:
                freed += st.st_blocks * 512
                pending.extend(current / name for name in names_in)
                continue
            key = (st.st_dev, st.st_ino)
            names[key] = names.get(key, 0) + 1
            if names[key] == max(1, st.st_nlink - 1):
                freed += st.st_blocks * 512
    return batch, freed


def physical_batch_total(top_paths: Iterable[str], store_dir: Path | None) -> int | None:
    """Block bytes the batch holds, hardlinks counted once, or ``None``.

    The daemon counts ``st.st_size`` per deleted file (``deletePath`` in
    ``file-system.cc``), so sparse files count their holes and two-link
    files count twice -- the number ``nix store gc`` prints has the same
    fiction. An operator deciding by ``df`` needs blocks, so this walks
    the batch with ``lstat`` (never following symlinks), dedupes by
    ``(st_dev, st_ino)``, and sums ``st_blocks * 512``. ``None`` on anything
    unmeasurable -- no layout, a path that vanished, an unreadable
    directory -- and the caller falls back to the daemon number.
    """
    if store_dir is None:
        return None
    total = 0
    seen: set[tuple[int, int]] = set()
    queue: deque[Path] = deque()
    for top in top_paths:
        if store_dir != Path("/nix/store") and top.startswith("/nix/store/"):
            queue.append(store_dir / Path(top).relative_to("/nix/store"))
        else:
            queue.append(Path(top))
    try:
        while queue:
            current = queue.popleft()
            try:
                info = current.lstat()
            except OSError:
                return None
            key = (info.st_dev, info.st_ino)
            if key in seen:
                continue
            seen.add(key)
            total += info.st_blocks * 512
            if stat.S_ISDIR(info.st_mode):
                try:
                    queue.extend(current.iterdir())
                except OSError:
                    return None
    except OSError:
        return None
    return total


class GarbagePlanner:
    """The reads a collection pass makes of one local store's roots, database and disk.

    *layout* and *db* may be absent: a store served without its state
    gathers no evidence, and each read then answers what the pass treats
    as unknown. *db* is a :class:`LocalStoreDB` or anything with the same queries.
    """

    def __init__(
        self,
        layout: StoreLayout | None,
        db: Any,
        *,
        asked: AskedPaths | None = None,
        sync_files: Callable[[], Awaitable[None]] | None = None,
    ) -> None:
        """*sync_files* is :meth:`StoreEngine.sync_files <pynixd_store.engine.StoreEngine.sync_files>`; without one
        :meth:`settled_usage` syncs nothing."""
        self.layout = layout
        self.db = db
        self.asked = asked
        self._sync_files = sync_files

    #: Whether :meth:`usage` is a reading of this machine's disk, which builds here share.
    on_disk = True

    @property
    def real_store_dir(self) -> Path | None:
        return None if self.layout is None else self.layout.real_store_dir

    async def usage(self) -> tuple[int, int] | None:
        """``(used, total)`` bytes of what the store's paths fill; ``None`` when unknown or unbounded."""
        return await run_sync(self.disk_usage)

    async def settled_usage(self) -> tuple[int, int] | None:
        """:meth:`usage` once what earlier deletes freed is counted as free."""

        await self.sync()
        return await self.usage()

    async def take_to_free(
        self, ordered: Sequence[str], need: int, seconds: float = math.inf
    ) -> tuple[list[str], int] | None:
        """The leading paths of *ordered* whose deletes free *need* bytes of :meth:`usage`, and the bytes; or ``None``.

        A count that reads the disk ends after *seconds* with what it has.
        """
        return await run_sync(self.take_until_freed, ordered, need, seconds)

    async def space_of(self, paths: Iterable[str]) -> int | None:
        """The bytes of :meth:`usage` that *paths* hold, or ``None`` when only the delete itself can say."""
        return await run_sync(physical_batch_total, paths, self.real_store_dir)

    def plan_database(self) -> LocalStoreDB | None:
        """The database a :class:`SqlPlan` opens, or ``None`` when the store lacks pynixd's tables."""
        db = self.db
        if not isinstance(db, LocalStoreDB) or not db.active or not db.schema.usable:
            return None
        return db

    def asked_paths(self) -> set[str]:
        """What clients were told of a short time ago (:mod:`asked`), which a pass keeps."""
        return set() if self.asked is None else self.asked.held()

    def volatile_roots(self) -> set[str]:
        """The living roots, read synchronously for a worker thread.

        ``/proc`` and ``temproots`` move constantly and no watch covers them,
        so every pass reads them fresh just before planning. A store
        without a layout has no state to read, and vetoes nothing. The roots
        files of :attr:`asked` are left out: :meth:`asked_paths` has their paths.
        """
        if self.layout is None:
            return set()
        return walk_volatile(self.layout.state_dir, str(self.layout.store_dir), but=self._asked_files())

    def _asked_files(self) -> frozenset[str]:
        return frozenset() if self.asked is None else self.asked.files()

    async def live(self, settings: GCSettings | None = None) -> set[str] | None:
        """The tracker's live set over the edges *settings* keep, refreshed just now, or ``None`` with no mirror.

        The tracker reads roots and SQLite in a worker thread.
        Missing state or a failed refresh returns ``None``; callers then ask Nix.
        A locked database is no failure: the tables only record the answer, so the pass reads it without them.
        """

        def answer(tracker: RootsTracker) -> set[str]:
            try:
                return tracker.refresh()
            except DatabaseBusy as exc:
                log.info("gc_mirror_locked", error=str(exc))
                return tracker.read_only()

        try:
            db = self.db
            if self.layout is None or not isinstance(db, LocalStoreDB) or not db.active:
                return None
            tracker = RootsTracker(
                self.layout.state_dir,
                str(self.layout.store_dir),
                db,
                settings=settings,
                host_root=self.layout.host_root,
                but=self._asked_files,
            )
            return await run_sync(answer, tracker)
        except Exception:
            log.warning("gc_mirror_refresh_failed", exc_info=True)
            return None

    async def sync(self) -> None:
        """Bring the deletes to the disk; a failure only leaves the next reading stale."""
        if self._sync_files is None:
            return
        try:
            await self._sync_files()
        except OSError:
            log.warning("gc_sync_failed", exc_info=True)

    def disk_usage(self) -> tuple[int, int] | None:
        """``(used, total)`` bytes of pressure on the filesystem holding the store."""
        try:
            directory = getattr(self.layout, "real_store_dir", None)
            if directory is None:
                return None
            usage = pressure_usage(directory)
        except Exception:
            log.warning("gc_disk_usage_failed", exc_info=True)
            return None
        # A file system without a size, as some network and FUSE ones report, has no fraction in use.
        return usage if usage[1] > 0 else None

    def device(self) -> int | None:
        """:attr:`st_dev` of the file system :meth:`disk_usage` measures, or ``None`` without a store directory. Blocks."""
        if self.real_store_dir is None:
            return None
        try:
            return os.stat(self.real_store_dir).st_dev
        except OSError:
            log.warning("gc_store_device_failed", exc_info=True)
            return None

    def take_until_freed(
        self, ordered: Iterable[str], need: int, seconds: float = math.inf
    ) -> tuple[list[str], int] | None:
        """:func:`take_until_freed` over the store's real directory, or ``None`` without one. Blocks: call it in a thread."""
        directory = getattr(self.layout, "real_store_dir", None)
        if directory is None:
            return None
        return take_until_freed(ordered, Path(directory), need, seconds)

    async def weigh(self, paths: Iterable[str]) -> dict[str, tuple[int, int]] | None:
        """``(nar_size, age_seconds)`` per planned path, or ``None`` when unknown.

        Sizes come from ``ValidPaths``, ages from the access table; a path
        with no date weighs age zero, which deprioritises it without
        excluding it. ``None`` fails the pass closed: a pass that cannot see
        the whole state deletes nothing, and shows nothing either.
        """
        paths = set(paths)
        if not paths:
            return {}
        # A database read, not a store request: it marks nothing, so weighing
        # never freshens the judged, and it loads no references.
        query = getattr(self.db, "query_weights", None)
        if query is None:
            log.warning("gc_no_access_tracking")
            return None
        try:
            rows = await query(paths)
        except Exception:
            log.warning("gc_weigh_failed", exc_info=True)
            return None
        if rows is None:
            return None
        now = time.time()
        return {path: (size, 0 if seen is None else max(0, int(now - seen))) for path, (size, seen) in rows.items()}

    async def stale_since(self, max_age: int) -> set[str] | None:
        """The paths unreferenced for *max_age* seconds, or ``None`` when unknown."""
        query = getattr(self.db, "query_paths_not_referenced_since", None)
        if query is None:
            log.warning("gc_no_access_tracking")
            return None
        try:
            result = await query(max_age)
        except Exception:
            log.warning("gc_stale_query_failed", exc_info=True)
            return None
        if result is None:
            return None
        return {str(path) for path in result}

    async def referrer_closure(self, seeds: set[str]) -> set[str] | None:
        """*seeds* plus everything that references them, transitively."""
        query = getattr(self.db, "query_referrer_closure", None)
        if query is None:
            log.warning("gc_no_referrer_closure")
            return None
        try:
            closure: set[str] | None = await query(seeds)
            return closure
        except Exception:
            log.warning("gc_referrer_query_failed", exc_info=True)
            return None

    async def close_batch(self, batch: list[str], planned: set[str]) -> list[str]:
        """The batch closed under referrers again, against the plan.

        Each seed brings its transitive referrers; a seed whose closure
        escapes the plan cannot be deleted now, so it drops instead of
        poisoning the request. Membership in the plan is the liveness
        answer: the planners closed the plan, so every referrer the
        database knows is either planned or live. Seeds first in batch
        order, joined referrers after. An unanswerable database plans
        nothing rather than half a batch.
        """
        query = getattr(self.db, "query_referrer_closure", None)
        if query is None:
            log.warning("gc_batch_close_unavailable")
            return []
        kept: dict[str, None] = {}
        for seed in batch:
            try:
                closed = await query({seed})
            except Exception:
                log.warning("gc_batch_close_failed", exc_info=True)
                return []
            if closed is None:
                log.warning("gc_batch_close_unavailable")
                return []
            outside = {path for path in closed if path not in planned}
            if outside:
                log.info("gc_batch_seed_dropped", seed=seed, live_referrers=len(outside))
                continue
            for path in closed:
                kept.setdefault(path)
        order = {path: index for index, path in enumerate(batch)}
        return sorted(kept, key=lambda path: (0, order[path]) if path in order else (1, path))


class LivenessWatch:
    """Refresh Python liveness without taking the daemon GC lock."""

    def __init__(self, tracker: RootsTracker) -> None:
        self.tracker = tracker

    @classmethod
    def of(cls, layout: StoreLayout | None, db: LocalStoreDB, asked: AskedPaths | None = None) -> LivenessWatch | None:
        """A watch over the store at *layout*, or ``None`` when it cannot host a mirror.

        What *asked* holds is no evidence of use: a session names paths that it never reads.

        The mirror lives in the store's own database beside Nix's tables,
        and reads the store's own roots directories: without a layout or a
        database there is neither. ``None`` is not an error -- a store served
        without its state simply gathers no evidence.
        """
        if layout is None or not db.active:
            return None
        but = tuple if asked is None else asked.files
        return cls(RootsTracker(layout.state_dir, str(layout.store_dir), db, host_root=layout.host_root, but=but))

    async def refresh(self) -> set[str]:
        """Refresh the mirror without asking Nix anything.

        Stable-root changes and the configured interval trigger refreshes.
        """
        return await run_sync(self.tracker.refresh)
