"""What a machine does for the shared store after its builds, and the record that says when nothing is to do.

The database costs money from the first connection until some minutes after the last one, and most builds write nothing. So a small object
in the bucket holds what the last rounds did, and a round connects only when that object, or the bucket, says that something is due.
``docs/design/shared-pool-store.md``, "The record of the runs".
"""

from __future__ import annotations

import json
import time
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Final

import anyio
import structlog

from nix_daemon_protocol.store_path import StorePath
from pynixd_store.database import DatabaseError
from pynixd_store.errors import BucketFault
from pynixd_store.shared_catalog import CatalogGone

from .shared_pool import Added, CollectionEnd, is_recent, narinfo_name

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Mapping, Sequence

    from nix_daemon_protocol.valid_path_info import ValidPathInfo

    from .shared_pool import Collected, PathSource, PoolObjects, SharedPoolStore, Strays

log = structlog.get_logger(__name__)

RECORD_OBJECT: Final = "housekeeping.json"
RECORD_TYPE: Final = "application/json"
TOUCH_EVERY_SECONDS: Final = 24 * 3600
COLLECT_AGAIN_SECONDS: Final = 6 * 3600
"""After a collection that found nothing old enough in a store that is too large."""
RECORD_TRIES: Final = 3
ASKED_AT_ONCE: Final = 16


@dataclass(frozen=True, slots=True)
class Record:
    """What the last rounds of all machines did, by the clock of the database."""

    touched: Mapping[str, int] = field(default_factory=dict)
    """When the closure of a path got its last use, by the hash part of the path."""
    nothing_old: int | None = None
    """When a collection left the store too large, as all of it was used lately."""

    def merged(self, other: Record) -> Record:
        """The later of each time. So a round that is written twice, or in another order, gives the same."""
        touched = dict(self.touched)
        for name, at in other.touched.items():
            touched[name] = max(at, touched.get(name, at))
        times = [at for at in (self.nothing_old, other.nothing_old) if at is not None]
        return Record(touched, max(times, default=None))

    def current(self, now: float) -> Record:
        """This without the times that say nothing any more, or that are wrong."""
        return Record(
            {name: at for name, at in self.touched.items() if is_recent(at, now, TOUCH_EVERY_SECONDS)},
            self.nothing_old if is_recent(self.nothing_old, now, COLLECT_AGAIN_SECONDS) else None,
        )

    def text(self, store_id: str) -> bytes:
        held = {"store": store_id, "nothing_old": self.nothing_old, "touched": dict(self.touched)}
        return f"{json.dumps(held, sort_keys=True)}\n".encode()


def parse_record(text: bytes, store_id: str) -> Record:
    """The record of the store *store_id*. One that is damaged, or of another store, is empty: all is due then."""
    try:
        held: Any = json.loads(text)  # Any: another program can have written it.
    except ValueError:
        return Record()
    if not isinstance(held, dict) or held.get("store") != store_id:
        return Record()
    touched = held.get("touched")
    return Record(
        {name: at for name, at in touched.items() if isinstance(at, int)} if isinstance(touched, dict) else {},
        at if isinstance(at := held.get("nothing_old"), int) else None,
    )


@dataclass(frozen=True, slots=True)
class Due:
    """Why a round connects to the database."""

    closures: frozenset[str] = frozenset()
    """The paths whose closure is not in the bucket, or had no use recorded for a day. One add does both."""
    listing: bool = False

    def __bool__(self) -> bool:
        return bool(self.closures) or self.listing


@dataclass(slots=True)
class Round:
    """What a round did. The caller can give a new one and hold it, as a limit of time can end the round: *added* is then what was done."""

    due: Due = field(default_factory=Due)
    added: Added = field(default_factory=Added)
    swept: int = 0
    collected: Collected | None = None
    strays: Strays | None = None
    untidy: list[str] = field(default_factory=list)
    """Why a step after the add failed. The next round tries it again."""
    connected: bool = False
    stopped: bool = False
    """A build began, so the caller has to call for another round after it."""


class PoolKeeper:
    """The rounds of one machine over *store*, whose catalog is open during a round only.

    One round at a time. *clock* is the machine's own: before a round has connected there is no other.
    """

    def __init__(
        self,
        store: SharedPoolStore,
        *,
        capacity: int,
        keep_seconds: int,
        clock: Callable[[], float] = time.time,
    ) -> None:
        if keep_seconds < 2 * TOUCH_EVERY_SECONDS:
            raise ValueError("a use is recorded once a day, so a store must keep its paths for two days or more")
        self._store = store
        self._capacity = capacity
        self._keep_seconds = keep_seconds
        self._clock = clock

    @property
    def _bucket(self) -> PoolObjects:
        return self._store.bucket

    async def due(self, paths: Sequence[str]) -> Due:
        """What there is to do after builds that made or used *paths*. It asks the bucket alone."""
        now = self._clock()
        record, _ = await self._read(await self._store.held_id())
        touched = record.current(now).touched
        closures = {path for path in paths if StorePath(path).hash_part() not in touched}
        slots = anyio.CapacityLimiter(ASKED_AT_ONCE)
        # Kept, not raised: the group would wrap it.
        failed: list[BucketFault] = []

        async def look(path: str) -> None:
            async with slots:
                try:
                    if await self._bucket.read(narinfo_name(path)) is None:
                        closures.add(path)
                except BucketFault as error:
                    failed.append(error)

        async with anyio.create_task_group() as tg:
            for path in set(paths) - closures:
                tg.start_soon(look, path)
        if failed:
            raise failed[0]
        return Due(frozenset(closures), listing=await self._store.listing_due(now))

    async def round(
        self,
        closures: Mapping[str, Sequence[ValidPathInfo]],
        source: PathSource,
        done: Round | None = None,
        *,
        tidy: bool = False,
    ) -> Round:
        """Do what is due after builds that made or used the paths of *closures*. Each closure has its references first. With *tidy* it
        connects in any case, as the last round stopped before its sweep and its collection had ended.

        A step that fails does not keep the next ones from their work. The :exc:`~pynixd_store.errors.BucketFault` or
        :exc:`~pynixd_store.database.DatabaseError` of the add is raised at the end; :attr:`Round.untidy` has those of the others. A
        catalog that is gone, a bucket of another store (:exc:`~pynixd_store.errors.ForeignBucket`) and a fault of *source* end the round.
        """
        done = done or Round()
        done.due = due = await self.due(list(closures))
        if not due and not tidy:
            return done
        done.connected = True
        store = self._store
        async with store.catalog:
            store_id = await store.claim()
            wanted = {path: closures[path] for path in closures if path in due.closures}
            failed: BucketFault | DatabaseError | None = None
            try:
                await self._add(store_id, wanted, source, done)
            except CatalogGone:
                raise
            except (BucketFault, DatabaseError) as error:
                failed = error
            steps: list[Callable[[], Awaitable[None]]] = [
                lambda: self._sweep(done),
                lambda: self._collect(store_id, done),
                lambda: self._list(wanted, done),
            ]
            for step in steps:
                if store.building():
                    break
                try:
                    await step()
                except CatalogGone:
                    raise
                except (BucketFault, DatabaseError) as error:
                    log.warning("pool_store_untidy", error=str(error))
                    done.untidy.append(str(error))
            done.stopped = store.building()
            if failed is not None:
                raise failed
        return done

    async def _sweep(self, done: Round) -> None:
        done.swept = await self._store.sweep()

    async def _list(self, wanted: Mapping[str, object], done: Round) -> None:
        # Again: another machine may have done it since.
        if await self._store.listing_due(await self._store.catalog.now()) or await self._any_unreadable(wanted, done):
            done.strays = await self._store.reconcile()

    async def _any_unreadable(self, wanted: Mapping[str, object], done: Round) -> bool:
        """Whether the catalog has one of *wanted* and the bucket has no narinfo for it. Each build would find it due, and no add writes it."""
        left_out = {*(str(info.path) for info in done.added.written), *done.added.failed, *done.added.waiting}
        for path in wanted:
            if path not in left_out and await self._bucket.read(narinfo_name(path)) is None:
                return True
        return False

    async def _add(
        self, store_id: str, closures: Mapping[str, Sequence[ValidPathInfo]], source: PathSource, done: Round
    ) -> None:
        if not closures:
            return
        # Before the touch of the add: a time that is too old costs a touch, one that is too new costs a path in use.
        began = await self._store.catalog.now()
        infos = {str(info.path): info for closure in closures.values() for info in closure}
        await self._store.add(infos.values(), source, done.added)
        lacking = {*done.added.failed, *done.added.waiting}
        whole = [path for path, closure in closures.items() if lacking.isdisjoint(str(info.path) for info in closure)]
        if whole:
            await self._remember(store_id, Record({StorePath(path).hash_part(): began for path in whole}))

    async def _collect(self, store_id: str, done: Round) -> None:
        catalog = self._store.catalog
        now = await catalog.now()
        record, _ = await self._read(store_id)
        if record.current(now).nothing_old is not None:
            return
        done.collected = await self._store.collect(self._capacity, unused_since=now - self._keep_seconds)
        if done.collected is not None and done.collected.end is CollectionEnd.NOTHING_OLD:
            await self._remember(store_id, Record(nothing_old=now))

    async def _read(self, store_id: str | None) -> tuple[Record, str | None]:
        """The record, and the version of the object that it is from; ``None`` when there is no object."""
        found = await self._bucket.read(RECORD_OBJECT)
        if found is None:
            return Record(), None
        return Record() if store_id is None else parse_record(found.body, store_id), found.etag

    async def _remember(self, store_id: str, news: Record) -> None:
        """Add *news* to the record. No failure is an error: another round does the work once more."""
        try:
            now = await self._store.catalog.now()
            for _ in range(RECORD_TRIES):
                held, etag = await self._read(store_id)
                # The wrong times go first: the later of two would else be the wrong one for ever.
                text = held.current(now).merged(news).text(store_id)
                if etag is None:
                    written = await self._bucket.put_new(RECORD_OBJECT, text, content_type=RECORD_TYPE)
                else:
                    written = await self._bucket.replace(RECORD_OBJECT, etag, text, content_type=RECORD_TYPE)
                if written:
                    return
            log.info("pool_store_record_left", reason="other machines go on writing it")
        except BucketFault as error:
            log.info("pool_store_record_left", reason=str(error))
