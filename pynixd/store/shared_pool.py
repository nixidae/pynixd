"""A binary cache that many machines write at once, with a catalog on PostgreSQL that says what is in it. ``docs/design/shared-pool-store.md``.

Reads need nothing of this: they take the bucket for the plain cache that it is.

An add claims a row, uploads the NAR under a name that no other add has, puts the narinfo where none is, and makes the path valid in
the transaction that finds the claim again. So a request that arrives late, or twice, names something that no later add uses.
"""

from __future__ import annotations

import contextlib
import secrets
from dataclasses import dataclass, field
from enum import StrEnum
from functools import partial
from typing import TYPE_CHECKING, Final, Protocol

import anyio
import structlog

from nix_daemon_protocol.store_path import StorePath
from pynixd_store.bucket_content import ID_OBJECT, StoredFile, foreign
from pynixd_store.database import DatabaseError
from pynixd_store.errors import BucketFault, ForeignBucket
from pynixd_store.nar_check import AddError, CheckedSource, NarCheck
from pynixd_store.register import RegistrationError
from pynixd_store.shared_catalog import CatalogGone, Claimed, CommitUnknown, Leftover

from .binary_cache import TEXT_TYPE
from .s3_upload import EXTENSION, NARINFO_TYPE, nar_object, narinfo_text

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Callable, Iterable, Sequence
    from contextlib import AbstractAsyncContextManager

    from nix_daemon_protocol.valid_path_info import ValidPathInfo
    from pynixd_store.bucket_content import Listed
    from pynixd_store.register import Registration
    from pynixd_store.shared_catalog import CatalogRow, SharedCatalog
    from pynixd_store.source import Source

    from ..config import NarCompression
    from .s3_bucket import Version
    from .s3_upload import FileDigest

log = structlog.get_logger(__name__)

UPLOADS_AT_ONCE: Final = 4
ASK_AGAIN_SECONDS: Final = 5.0
"""Between two questions for a path that another machine adds. PostgreSQL could tell, but only on a connection kept for it."""
FAULTS_ALLOWED: Final = 3
"""After so many requests that the bucket did not take, a sweep or a listing ends. The next one goes on."""
GIVE_BACK_SECONDS: Final = 20.0
"""What an add that failed, or that is cancelled, may take to give its claims back, and a try of the conditions to remove its object."""
NARINFO_TRIES: Final = 5
LISTED_OBJECT: Final = "last-listing"
LISTING_EVERY_SECONDS: Final = 7 * 24 * 3600
CLOCKS_APART_SECONDS: Final = 300
"""How far in the future a time of the bucket may be. The database wrote it, and the clock of a machine reads it. A machine whose clock is
a second behind would else connect after each build; beyond this the time is wrong and counts as none."""


class PoolObjects(Protocol):
    """The bucket (:class:`~pynixd.store.s3_bucket.S3Bucket`). Each method raises :exc:`BucketFault`."""

    async def read(self, name: str) -> Version | None: ...

    async def put(self, name: str, body: bytes, *, content_type: str) -> None: ...

    async def put_new(self, name: str, body: bytes, *, content_type: str) -> bool: ...

    async def replace(self, name: str, etag: str, body: bytes, *, content_type: str) -> bool: ...

    async def delete_version(self, name: str, etag: str) -> None: ...

    async def remove(self, name: str) -> None: ...

    async def upload(self, name: str, source: Source, *, size: int, compression: NarCompression) -> FileDigest: ...

    def listing(self, prefix: str = "") -> AsyncGenerator[Listed]: ...


class PathSource(Protocol):
    """The store of the machine, which holds what goes up."""

    def nar(self, info: ValidPathInfo) -> AbstractAsyncContextManager[Source]: ...

    async def registration(self, info: ValidPathInfo) -> Registration:
        """What makes the path valid. The store of the machine reads the derivation of a ``.drv``: this one has no files."""
        ...


class AddLost(DatabaseError):
    """The row of an add is another's now, or gone: a sweep took the add for one that had stopped."""


@dataclass(slots=True)
class Added:
    """What an add did so far. The caller holds it, as a limit of time can end the add."""

    written: list[ValidPathInfo] = field(default_factory=list)
    failed: dict[str, str] = field(default_factory=dict)
    """The paths that are not in the store, and why. The next build that has them tries again."""
    waiting: list[str] = field(default_factory=list)
    """Those that another machine adds, or that a build of this machine stopped, and what refers to them. Empty when the add is done."""


@dataclass(frozen=True, slots=True)
class Strays:
    """What a listing removed."""

    objects: int = 0
    object_bytes: int = 0
    narinfos: int = 0
    broken: int = 0
    """Valid paths whose object or narinfo was gone, with what refers to them."""


class CollectionEnd(StrEnum):
    SMALL_ENOUGH = "the store is small enough"
    NOTHING_OLD = "all that is left was used lately"
    FAULTS = "deletes failed"
    BUILD = "a build began"
    CUT_OFF = "it was cut off"


@dataclass(frozen=True, slots=True)
class Collected:
    """What a collection did. The sizes are of the objects in the bucket."""

    paths: int
    size_before: int
    size_after: int
    end: CollectionEnd


@dataclass(frozen=True, slots=True)
class _Staged:
    name: str
    file: StoredFile


class _Entry:
    """One path of an add, through its rounds."""

    def __init__(self, info: ValidPathInfo) -> None:
        self.info = info
        self.path = str(info.path)
        self.staged: _Staged | None = None
        self.claim: str | None = None
        """The name in the row of this add, until its path is valid or a clean-up ran."""
        self.found: Claimed | None = None
        self.asked = anyio.Event()

    @property
    def references(self) -> set[str]:
        return {str(reference) for reference in self.info.info.references} - {self.path}


def is_recent(at: int | None, now: float, seconds: int) -> bool:
    """Whether *at* is less than *seconds* before *now*. ``None`` and a time in the future are not: the work is then done once more."""
    # No difference: an integer of a damaged object can be too large for a float.
    return at is not None and at <= now + CLOCKS_APART_SECONDS and at + seconds > now


def narinfo_name(path: str) -> str:
    return f"{StorePath(path).hash_part()}.narinfo"


def named_object(narinfo: bytes) -> str | None:
    """The object that the text of a narinfo names."""
    for line in narinfo.decode(errors="replace").splitlines():
        if line.startswith("URL: "):
            return line.removeprefix("URL: ")
    return None


class SharedPoolStore:
    """Writes and deletes in *bucket*, whose paths *catalog* knows. Any number of machines at once.

    *positions* is the :attr:`hashes_self_reference_positions` of the store that the paths come from. *building* says whether this machine
    builds: each work ends the path that it is at and stops. It does not wait, as it would hold its claims, its lock and its connection.
    """

    def __init__(
        self,
        catalog: SharedCatalog,
        bucket: PoolObjects,
        *,
        label: str,
        store_dir: str = "/nix/store",
        compression: NarCompression = "zstd",
        positions: bool = True,
        ask_again: float = ASK_AGAIN_SECONDS,
        building: Callable[[], bool] = lambda: False,
    ) -> None:
        self.catalog = catalog
        self.bucket = bucket
        self._label = label
        self._store_dir = store_dir
        self._compression: NarCompression = compression
        self._positions = positions
        self._ask_again = ask_again
        self.building = building

    # ── The right bucket ────────────────────────────────────────────

    async def claim(self) -> str:
        """Check that the catalog and the bucket belong together, before anything is written; :exc:`ForeignBucket` when not. Their id.

        A catalog without an id beside a bucket with one is refused too: for a new, empty database each object of a full bucket is a stray.
        """
        # The bucket first: another machine that starts now writes the catalog first.
        held = await self.held_id()
        known = await self.catalog.bucket_id()
        if known is None:
            if held is not None:
                raise self._foreign(held, None)
            known = await self.catalog.propose_bucket_id(secrets.token_hex(16))
        if held is None and known.written:
            # Another machine wrote both after the first read. The catalog says "written" only when the bucket has it.
            held = await self.held_id()
        if held is None and not known.written:
            await self._try_the_conditions()
            await self.bucket.put_new(ID_OBJECT, f"{known.bucket_id}\n".encode(), content_type=TEXT_TYPE)
            held = await self.held_id()
        if held is None or foreign(known, held):
            raise self._foreign(held, known.bucket_id)
        if not known.written:
            await self.catalog.bucket_id_written(known.bucket_id)
        return known.bucket_id

    async def _try_the_conditions(self) -> None:
        """:exc:`BucketFault` for a bucket that ignores a condition: it would replace or delete an object of a valid path, and say nothing."""
        # A name of its own: other machines try at the same time.
        name = f"conditions-{secrets.token_hex(8)}"
        try:
            await self.bucket.put_new(name, b"1", content_type=TEXT_TYPE)
            first = await self.bucket.read(name)
            if first is None:
                raise BucketFault(f"{self._label}: the bucket has no object after a PUT of it")
            await self.bucket.replace(name, first.etag, b"2", content_type=TEXT_TYPE)
            second = await self.bucket.read(name)
            if second is None or second.body != b"2":
                raise BucketFault(f"{self._label}: the bucket does not replace the version that If-Match names")
            for what, request in (
                ("If-None-Match on a PUT", partial(self.bucket.put_new, name, b"3", content_type=TEXT_TYPE)),
                ("If-Match on a PUT", partial(self.bucket.replace, name, first.etag, b"4", content_type=TEXT_TYPE)),
                ("If-Match on a DELETE", partial(self.bucket.delete_version, name, first.etag)),
            ):
                await request()
                if await self.bucket.read(name) != second:
                    raise BucketFault(
                        f"{self._label}: the bucket ignores {what}, so machines cannot share a store in it"
                    )
            await self.bucket.delete_version(name, second.etag)
            if await self.bucket.read(name) is not None:
                raise BucketFault(f"{self._label}: the bucket does not delete the version that If-Match names")
        finally:
            with (
                anyio.CancelScope(shield=True),
                anyio.move_on_after(GIVE_BACK_SECONDS),
                contextlib.suppress(BucketFault),
            ):
                await self.bucket.remove(name)

    async def held_id(self) -> str | None:
        """The id that the bucket has."""
        found = await self.bucket.read(ID_OBJECT)
        return None if found is None else found.body.decode(errors="replace").strip()

    def _foreign(self, held: str | None, known: str | None) -> ForeignBucket:
        return ForeignBucket(
            f"{self._label}: the bucket has {'no id' if held is None else f'the id {held}'} and the catalog"
            f" {'none' if known is None else known}: they do not belong together. Point the pool at the database that"
            f" knows this bucket, or empty the bucket below the prefix of the store"
        )

    # ── The add ─────────────────────────────────────────────────────

    async def add(self, infos: Iterable[ValidPathInfo], source: PathSource, done: Added) -> None:
        """Write those of *infos* that the store lacks: a whole closure, each path after its references. *done* says what happened.

        *done* is a new one for each call. It waits for paths that other machines add, so the caller sets the limit of time. What it leaves
        then is for the sweep.
        :exc:`CatalogGone` and :exc:`BucketFault` end it.
        """
        entries = [_Entry(info) for info in infos]
        paths = [entry.path for entry in entries]
        # First, so that no collection takes what is there already and what the new paths refer to.
        await self.catalog.touch(paths)
        valid = await self.catalog.stored(paths)
        left = [entry for entry in entries if entry.path not in valid]
        try:
            await self._add_all(left, source, valid, done)
        except BaseException as error:
            if not isinstance(error, CatalogGone):
                await self._give_back(left)
            raise
        if done.written:
            # One time for the whole closure. By the times of their registration a reference looks older than what refers to it, and a
            # collection would need a round for each second of the add.
            await self.catalog.touch(paths)

    async def _give_back(self, entries: Sequence[_Entry]) -> None:
        """The clean-up of what is not finished. A claim that stays keeps its path from all machines until it is old."""
        with anyio.CancelScope(shield=True), anyio.move_on_after(GIVE_BACK_SECONDS):
            async with anyio.create_task_group() as tg:
                for entry in entries:
                    if entry.claim is not None:
                        tg.start_soon(self._finish_quietly, Leftover(entry.path, entry.claim))

    async def _add_all(self, left: list[_Entry], source: PathSource, valid: set[str], done: Added) -> None:
        while left:
            done.waiting = [entry.path for entry in left]
            left = await self._round(left, source, valid, done)
            done.waiting = [entry.path for entry in left]
            if left and self.building():
                # What waits for a reference would keep its claim during the build, and look like an add that stopped.
                for entry in left:
                    if entry.staged is not None:
                        await self._clean_up_quietly(entry.path, entry.staged.name)
                break
            if left:
                # Another machine tells nobody here that its add ended.
                await anyio.sleep(self._ask_again)

    async def _round(self, left: list[_Entry], source: PathSource, valid: set[str], done: Added) -> list[_Entry]:
        """Upload and publish what can be; those of *left* that wait for another machine."""
        slots = anyio.CapacityLimiter(UPLOADS_AT_ONCE)
        # Kept, not raised: the group would wrap it, and the caller matches it by its class.
        ended: list[Exception] = []
        waiting: list[_Entry] = []

        async def stage(entry: _Entry) -> None:
            async with slots:
                try:
                    await self._stage(entry, source, done)
                except Exception as error:
                    ended.append(error)
                    tg.cancel_scope.cancel()
            entry.asked.set()

        async with anyio.create_task_group() as tg:
            for entry in left:
                if entry.staged is None:
                    entry.asked = anyio.Event()
                    tg.start_soon(stage, entry)
            # In the order of the references: a machine that reads one narinfo has to find those of the references.
            unwritten: set[str] = set()
            for entry in left:
                await entry.asked.wait()
                if entry.path in done.failed:
                    continue
                if entry.found is Claimed.VALID:
                    valid.add(entry.path)
                    continue
                if lost := entry.references & done.failed.keys():
                    await self._fail(entry, f"{min(lost)} is not in the store", done)
                elif entry.found is Claimed.BUSY or entry.references & unwritten:
                    unwritten.add(entry.path)
                    waiting.append(entry)
                else:
                    try:
                        if await self._publish(entry, source, done):
                            valid.add(entry.path)
                    except Exception as error:
                        ended.append(error)
                        tg.cancel_scope.cancel()
                        break
        if ended:
            raise ended[0]
        return waiting

    async def _stage(self, entry: _Entry, source: PathSource, done: Added) -> None:
        """Claim the path and upload its NAR, unless it is there or another machine is at it."""
        if self.building():
            entry.found = Claimed.BUSY
            return
        info = entry.info
        digest = nar_object(info, "none").removeprefix("nar/").removesuffix(".nar")
        claim = await self._claim(entry.path, f"{digest}.nar{EXTENSION[self._compression]}")
        if isinstance(claim, Claimed):
            entry.found = claim
            return
        entry.found = None
        entry.claim = claim
        try:
            async with source.nar(info) as nar:
                checked = CheckedSource(nar, NarCheck(info, positions=self._positions), info.info.nar_size)
                file = await self.bucket.upload(claim, checked, size=info.info.nar_size, compression=self._compression)
            if checked.checked is None:
                raise AddError(f"the NAR of '{entry.path}' was not read to its end")
        except Exception as error:
            await self._clean_up_after(entry.path, claim, error)
            entry.claim = None
            if not isinstance(error, AddError):
                raise
            done.failed[entry.path] = str(error)
            return
        entry.staged = _Staged(claim, StoredFile(file.nix32, file.size))

    async def _claim(self, path: str, rest: str) -> str | Claimed:
        for _ in range(FAULTS_ALLOWED):
            claim = await self.catalog.claim(path, f"{secrets.token_hex(8)}-{rest}", self._compression)
            if not isinstance(claim, Leftover):
                return claim
            await self._finish(claim)
        return Claimed.BUSY

    async def _publish(self, entry: _Entry, source: PathSource, done: Added) -> bool:
        """Put the narinfo of a staged path and make it valid."""
        staged = entry.staged
        if staged is None:
            raise RuntimeError(f"{entry.path} is published before its NAR")
        try:
            registration = await source.registration(entry.info)
            await self._put_narinfo(entry.info, staged)
            if not await self.catalog.register(staged.name, staged.file, registration):
                raise AddLost(f"another machine took the row of {entry.path}")
        except (CatalogGone, BucketFault) as error:
            await self._clean_up_after(entry.path, staged.name, error)
            raise
        except CommitUnknown as error:
            # The path may be valid: only the sweep can tell, once the COMMIT landed or did not.
            log.warning("pool_store_add_lost", store_id=self._label, path=entry.path, error=str(error))
            done.failed[entry.path] = "the catalog did not say whether it took the path"
            return False
        except (DatabaseError, RegistrationError) as error:
            log.warning("pool_store_add_lost", store_id=self._label, path=entry.path, error=str(error))
            await self._fail(entry, str(error), done)
            return False
        entry.claim = None
        done.written.append(entry.info)
        return True

    async def _put_narinfo(self, info: ValidPathInfo, staged: _Staged) -> None:
        path = str(info.path)
        name = narinfo_name(path)
        text = narinfo_text(
            info,
            url=staged.name,
            compression=self._compression,
            file_hash=staged.file.file_hash,
            file_size=staged.file.file_size,
        ).encode()
        for _ in range(NARINFO_TRIES):
            if await self.bucket.put_new(name, text, content_type=NARINFO_TYPE):
                return
            found = await self.bucket.read(name)
            if found is None:
                continue
            if named_object(found.body) == staged.name:
                return
            # Read first, then this: whoever has the row now writes no narinfo under an older name.
            if not await self.catalog.holds(path, staged.name):
                raise AddLost(f"another machine took the row of {path}")
            await self.bucket.delete_version(name, found.etag)
        raise AddLost(f"others go on writing {name}")

    async def _fail(self, entry: _Entry, why: str, done: Added) -> None:
        done.failed[entry.path] = why
        if entry.staged is not None:
            await self._clean_up_quietly(entry.path, entry.staged.name)

    async def _clean_up_after(self, path: str, name: str, error: Exception) -> None:
        """The clean-up of an add that is not valid for certain. Without a catalog the sweep does it."""
        if not isinstance(error, CatalogGone):
            await self._clean_up_quietly(path, name)

    async def _clean_up_quietly(self, path: str, name: str) -> None:
        try:
            await self._clean_up(path, name)
        except (BucketFault, DatabaseError) as error:
            log.info("pool_store_clean_up_left", store_id=self._label, path=path, error=str(error))

    async def _finish_quietly(self, left: Leftover) -> None:
        """Not the clean-up alone: a COMMIT that was on its way can have made the path valid."""
        try:
            await self._finish(left)
        except (BucketFault, DatabaseError) as error:
            log.info("pool_store_clean_up_left", store_id=self._label, path=left.path, error=str(error))

    # ── The delete ──────────────────────────────────────────────────

    async def delete(self, path: str, *, unused_since: int | None) -> bool:
        """Delete valid *path*, unless another refers to it or it was used at *unused_since* or later. Whether it went."""
        name = await self.catalog.take(path, unused_since=unused_since)
        if name is None:
            return False
        await self._clean_up(path, name)
        return True

    async def _finish(self, left: Leftover) -> bool:
        """Remove what an add or a delete left, unless its path became valid."""
        if left.url == left.name and await self.catalog.take(left.path, left.name) is None:
            return False
        await self._clean_up(left.path, left.name)
        return True

    async def _clean_up(self, path: str, name: str) -> None:
        """All that names object *name*, and the object. Each step can be done again, by any machine."""
        narinfo = narinfo_name(path)
        found = await self.bucket.read(narinfo)
        if found is not None and named_object(found.body) == name:
            await self.bucket.delete_version(narinfo, found.etag)
        await self.bucket.remove(name)
        await self.catalog.forget(path, name)

    async def sweep(self) -> int:
        """Finish each add and delete that stopped part way; how many."""
        faults = _Faults()
        finished = 0
        for left in await self.catalog.leftovers():
            if self.building():
                break
            with faults:
                finished += await self._finish(left)
        return finished

    # ── The collection ──────────────────────────────────────────────

    async def collect(self, capacity: int, *, unused_since: int) -> Collected | None:
        """Delete the least lately used paths until the store is a tenth below *capacity*, but none used at *unused_since* or later.

        ``None``: the store is not larger than *capacity*, or another machine collects.
        """
        if await self.catalog.size() <= capacity:
            return None
        async with self.catalog.collecting() as alone:
            # Again: the one that collected before may have ended just now.
            before = await self.catalog.size()
            if not alone or before <= capacity:
                return None
            wanted = capacity - capacity // 10
            faults = _Faults()
            began = anyio.current_time()
            size, paths = before, 0
            end = CollectionEnd.CUT_OFF
            try:
                while size > wanted:
                    deleted = await self._collect_round(size - wanted, unused_since, faults)
                    paths += deleted
                    # From the catalog each time: other machines go on writing.
                    size = await self.catalog.size()
                    if not deleted or self.building():
                        break
                if size <= capacity:
                    end = CollectionEnd.SMALL_ENOUGH
                elif self.building():
                    end = CollectionEnd.BUILD
                else:
                    end = CollectionEnd.FAULTS if faults.count else CollectionEnd.NOTHING_OLD
            finally:
                log.info(
                    "pool_store_collected",
                    store_id=self._label,
                    paths=paths,
                    size_before=before,
                    size_after=size,
                    seconds=round(anyio.current_time() - began, 1),
                    end=str(end),
                )
        return Collected(paths, before, size, end)

    async def _collect_round(self, wanted: int, unused_since: int, faults: _Faults) -> int:
        """Delete paths until *wanted* bytes are free; how many. A path that another still refers to stays for the next round."""
        freed = deleted = 0
        # One at a time: nobody waits for it, and what refers to a path has to go before it.
        for path, size in await self.catalog.least_used(unused_since):
            if freed >= wanted or self.building():
                break
            with faults:
                if await self.delete(path, unused_since=unused_since):
                    freed += size
                    deleted += 1
        return deleted

    # ── The listing ─────────────────────────────────────────────────

    async def listing_due(self, now: float) -> bool:
        """Whether the last listing is a week old at *now*. It asks the bucket alone. A time that is no time, or in the future, is none."""
        found = await self.bucket.read(LISTED_OBJECT)
        try:
            began = None if found is None else int(found.body)
        except ValueError:
            began = None
        return not is_recent(began, now, LISTING_EVERY_SECONDS)

    async def reconcile(self) -> Strays:
        """Compare the bucket with the catalog, and remove what only one of them knows. One that a build stops stays due."""
        began = await self.catalog.now()
        # The bucket first and the rows after: an object whose row is gone never gets one again.
        objects: dict[str, int] = {}
        narinfos: set[str] = set()
        has_id = False
        async with contextlib.aclosing(self.bucket.listing()) as listed:
            async for found in listed:
                if found.name.startswith("nar/"):
                    objects[found.name] = found.size
                elif found.name.endswith(".narinfo") and "/" not in found.name:
                    narinfos.add(found.name)
                has_id |= found.name == ID_OBJECT
        if not has_id:
            raise ForeignBucket(f"{self._label}: the listing of the bucket has no {ID_OBJECT}, so it is not whole")
        rows = await self.catalog.rows()
        faults = _Faults()
        broken = await self._remove_broken(rows, began, objects, narinfos, faults)
        strays = objects.keys() - {row.name for row in rows}
        removed: list[int] = []
        for name in sorted(strays):
            if self.building():
                break
            with faults:
                await self.bucket.remove(name)
                removed.append(objects[name])
        known = {narinfo_name(row.path) for row in rows}
        stray_narinfos = 0
        for name in sorted(narinfos - known):
            if self.building():
                break
            with faults:
                stray_narinfos += await self._remove_stray_narinfo(name)
        if not self.building():
            await self.bucket.put(LISTED_OBJECT, f"{began}\n".encode(), content_type=TEXT_TYPE)
        found_all = Strays(len(removed), sum(removed), stray_narinfos, broken)
        if found_all != Strays():
            log.warning(
                "pool_store_strays",
                store_id=self._label,
                objects=found_all.objects,
                object_bytes=found_all.object_bytes,
                narinfos=found_all.narinfos,
                broken=found_all.broken,
            )
        return found_all

    async def _remove_broken(
        self, rows: Sequence[CatalogRow], began: int, objects: dict[str, int], narinfos: set[str], faults: _Faults
    ) -> int:
        """The valid paths, from before the listing, that nobody can read. Each add would take them for done, for ever."""
        broken = [
            row.path
            for row in rows
            if row.registered is not None
            and row.registered < began
            and (row.name not in objects or narinfo_name(row.path) not in narinfos)
        ]
        if not broken:
            return 0
        removed = 0
        for path in await self.catalog.with_referrers(broken):
            if self.building():
                break
            with faults:
                removed += await self.delete(path, unused_since=None)
        return removed

    async def _remove_stray_narinfo(self, name: str) -> bool:
        found = await self.bucket.read(name)
        # Read first, then this: an add that began since has a row now, and this may be its narinfo.
        if found is None or await self.catalog.has_row_below(f"{self._store_dir}/{name.removesuffix('.narinfo')}-"):
            return False
        await self.bucket.delete_version(name, found.etag)
        return True


class _Faults:
    """Lets :data:`FAULTS_ALLOWED` minus one refusals of the bucket, or of one transaction, pass."""

    def __init__(self) -> None:
        self.count = 0

    def __enter__(self) -> None:
        return None

    def __exit__(self, kind: type[BaseException] | None, error: BaseException | None, trace: object) -> bool:
        if not isinstance(error, (BucketFault, DatabaseError)) or isinstance(error, CatalogGone):
            return False
        self.count += 1
        log.info("pool_store_step_failed", error=str(error))
        return self.count < FAULTS_ALLOWED
