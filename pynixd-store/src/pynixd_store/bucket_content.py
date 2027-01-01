"""A local store whose NARs are in a bucket and whose database is the authority (nixidae/nixidae#1845).

The bucket is a binary cache: a NAR object and a narinfo per path, which ``nix copy --from`` reads as it reads any
cache. The database holds Nix's tables and ``PynixdBucketNar``, which names each path's object, so a read takes no
narinfo request. pynixd-store has no HTTP client: the store above passes the bucket in as a :class:`NarBucket`.

An add goes in this order, each step before the commit that a refusal must not follow:

1. the row of ``PynixdBucketNar``, with no file, so a crash leaves a row to sweep and no unnamed object;
2. the NAR object, through :class:`CheckedSource`, which refuses a bad stream before its last byte;
3. the checks of the registration (:meth:`prepare_registrations`), from the bytes the NAR held;
4. the narinfo, which publishes the path to a client of the cache;
5. the rows of Nix's tables, which make the path valid.

Two paths with one NAR hash share one object. A path lock comes first, then the object's lock, so an add and a
delete of the same object take turns. During a hand-over two processes write one bucket, so each lock is also one
that the store database gives every process (:meth:`BucketContent.share_locks`, docs/design/bucket-path-locks.md).

Several instances on one store hold a lease (:attr:`BucketContent.lease`, docs/design/upgrade-handover.md, "The
lease"). The epoch is then in each new NAR key, so a stale delete names no key a later holder wrote, and two paths
share an object only within one epoch. A delete or a narinfo put starts only with :attr:`BucketLease.bucket_seconds`
left to the local deadline, and has that long.

A delete of an object that ended with no answer can still reach the bucket, in one process too. Its key is then not
used again (:meth:`BucketContent._delete_object`).
"""

from __future__ import annotations

import contextlib
import hashlib
import secrets
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import TYPE_CHECKING, Final, NamedTuple, Protocol

import anyio
import anyio.to_thread
import structlog

from nix_daemon_protocol.store_path import StorePath
from nix_daemon_protocol.valid_path_info import ValidPathInfo

from . import build_log, optimise as hard_links, register
from .bucket_nar_tables import BucketNar
from .content import Attached, Placed
from .database import DatabaseError, SharedLockLost
from .drv_parser import parse_store_drv
from .errors import (
    BucketFault as BucketFault,
    BucketObjectDamaged,
    BucketObjectGone,
    ForeignBucket as ForeignBucket,
    NoFiles as NoFiles,
    NotARegularFile,
)
from .hintfmt import magenta
from .nar_check import CheckedSource, NarCheck, check_source
from .nar_parse import Contents, NarParser, Regular
from .path_locks import PathLocks
from .payload import Nar
from .source import Pieces

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, AsyncIterator, Awaitable, Callable, Iterable, Iterator
    from contextlib import AbstractAsyncContextManager

    from nix_daemon_protocol.signature import Signature

    from .bucket_id_tables import CatalogId
    from .content import Progress, PutOptions
    from .drv_parser import Derivation
    from .engine import Report
    from .payload import Payload
    from .shared_locks import SharedLocks
    from .source import Source
    from .store_layout import StoreLayout

log = structlog.get_logger(__name__)

ID_OBJECT: Final = "pynixd-store-id"
"""The bucket's object that holds the id its catalog keeps in ``PynixdBucketId`` (nixidae/nixidae#1923)."""

_AFTER_REPAIR_S: Final = 30.0
"""How long a repair tidies the bucket after its registration, or after its failure, also for a client that left."""


@dataclass(frozen=True, slots=True)
class StoredFile:
    """The file the bucket holds for a NAR: what the narinfo names as ``FileHash`` (nix32 SHA-256) and ``FileSize``."""

    file_hash: str
    file_size: int


class Listed(NamedTuple):
    """One object of a bucket, as a listing names it."""

    name: str
    size: int
    modified: float
    """When it was last written, in seconds since the epoch; infinity when the bucket does not say."""


class LostNars:
    """The paths whose NAR object the bucket said is gone, or whose delete it refused, until a task takes them.

    A read adds one with no I/O."""

    def __init__(self) -> None:
        self._paths: set[str] = set()
        self._some = anyio.Event()

    def add(self, path: str) -> None:
        self._paths.add(path)
        self._some.set()

    async def take(self) -> set[str]:
        """Every path since the last call; waits for the first."""
        await self._some.wait()
        self._some = anyio.Event()
        paths, self._paths = self._paths, set()
        return paths


class NarBucket(Protocol):
    """The binary cache a :class:`BucketContent` keeps its NARs and narinfos in. Each method raises :exc:`BucketFault`."""

    @property
    def compression(self) -> str:
        """How :meth:`put_nar` compresses a NAR, as a narinfo names it."""
        ...

    def nar_object(self, info: ValidPathInfo) -> str:
        """The key of *info*'s NAR object: the same for each path with the same NAR."""
        ...

    def sign(self, info: ValidPathInfo) -> ValidPathInfo:
        """*info* with the bucket's signature added, when it has a key."""
        ...

    async def put_nar(self, url: str, source: Source, *, size: int) -> StoredFile:
        """Put the NAR of *size* bytes that *source* gives as object *url*; it commits when *source* ends."""
        ...

    async def publish_narinfo(self, info: ValidPathInfo, nar: BucketNar) -> None:
        """Put *info*'s narinfo, which names *nar*."""
        ...

    def stream_object(self, url: str, compression: str) -> AsyncGenerator[bytes]:
        """The NAR of object *url*, decompressed."""
        ...

    async def delete_file(self, name: str) -> bool:
        """Delete object *name*; one that is gone already is no error.

        ``False`` when an earlier request for it got no answer, so it can still arrive.
        """
        ...

    async def has_file(self, name: str) -> bool:
        """Whether object *name* is there now; :exc:`BucketFault` when the bucket cannot say."""
        ...

    async def read_file(self, name: str) -> str | None:
        """The text of object *name*; ``None`` when the bucket answers it has none, :exc:`BucketFault` when it cannot say."""
        ...

    async def put_file(self, name: str, text: str) -> None:
        """Put *text* as object *name*, whole or not at all."""
        ...

    def listing(self) -> AsyncGenerator[Listed]:
        """Every object in the bucket."""
        ...

    async def put_log(self, drv: str, log: bytes) -> None:
        """Put *log* as ``log/<drv>``, which ``nix log`` reads of a cache (``BinaryCacheStore::addBuildLog``)."""
        ...


class BucketLease(Protocol):
    """What :class:`BucketContent` reads of the instance's lease (:class:`~pynixd_store.lease.Lease`)."""

    @property
    def taken(self) -> int | None:
        """The epoch this instance took, also past its local deadline."""
        ...

    @property
    def bucket_seconds(self) -> float: ...

    def remaining(self) -> float: ...


def foreign(catalog: CatalogId | None, held: str | None) -> bool:
    """Whether a catalog that holds *catalog* belongs to a bucket whose :data:`ID_OBJECT` holds *held*.

    A catalog with no id adopts any bucket: each store from before the id is such a catalog. An id the object never
    held refuses only another id, so a crash between the row and the object does not lock the store out.
    """
    if catalog is None or held == catalog.bucket_id:
        return False
    return catalog.written or held is not None


def epoch_key(url: str, epoch: int) -> str:
    """*url* with *epoch* in front of its base name: ``nar/<epoch>-<NAR hash>.nar``."""
    head, _, name = url.rpartition("/")
    return f"{head}/{epoch}-{name}" if head else f"{epoch}-{name}"


def spare_key(url: str) -> str:
    """*url* with a random part in front of its base name. The part starts with a letter, so it is no epoch."""
    head, _, name = url.rpartition("/")
    spare = f"r{secrets.token_hex(4)}-{name}"
    return f"{head}/{spare}" if head else spare


class BucketContent(Attached):
    """The NARs of a store, in a bucket: the catalog's ``PynixdBucketNar`` names each path's object.

    A read takes no narinfo request. No file is on this machine but the build logs, which stay in the log
    directory.
    """

    keeps_files = False

    def __init__(self, layout: StoreLayout, bucket: NarBucket, *, name: str) -> None:
        self.layout = layout
        self.bucket = bucket
        self._name = name
        #: Path locks and object locks; their keys never collide, as a store path starts with ``/``.
        self.locks = PathLocks()
        self.lost_nars = LostNars()
        #: The instance's lease when several share the store; ``None`` for one instance alone.
        self.lease: BucketLease | None = None
        #: The objects whose delete ended with no answer: it can still arrive. No later answer proves that it did not.
        self._doubted: set[str] = set()
        #: The key that an add uses in place of a doubted one.
        self._spare: dict[str, str] = {}

    async def _still_held(self, what: str, *keys: str) -> None:
        """Raise :exc:`SharedLockLost` when this process lost a lock of *keys*: the write would race another process.

        Asked just before the write. A request already sent when the lock goes is not covered: only an epoch in the
        key covers that (docs/design/bucket-path-locks.md, "A lost lock").
        """
        for key in keys:
            if not await self.locks.holds(key):
                raise SharedLockLost(f"store {self._name}: {what} of {key}: this process lost the shared lock")

    @asynccontextmanager
    async def _fenced(self, what: str, *held: str) -> AsyncIterator[None]:
        """A delete or a narinfo put: only with time left on the lease, and no longer than that.

        Also only while this process still holds the locks of *held*.
        """
        await self._still_held(what, *held)
        lease = self.lease
        if lease is None:
            yield
            return
        left = lease.remaining()
        if left <= lease.bucket_seconds:
            raise BucketFault(
                f"store {self._name}: {what} needs {lease.bucket_seconds}s of the lease, {left:.1f}s left"
            )
        try:
            with anyio.fail_after(lease.bucket_seconds):
                yield
        except TimeoutError as exc:
            raise BucketFault(f"store {self._name}: {what} took longer than {lease.bucket_seconds}s") from exc

    def _key(self, info: ValidPathInfo) -> str:
        """The key of the object, with the epoch of the lease. None without the lease: the object could be another holder's.

        Never a key whose delete can still arrive.
        """
        url = self.bucket.nar_object(info)
        if self.lease is not None:
            epoch = self.lease.taken
            if epoch is None or self.lease.remaining() <= 0:
                raise BucketFault(
                    f"store {self._name}: this process holds no lease, and '{magenta(info.path)}' needs one"
                )
            url = epoch_key(url, epoch)
        key = self._spare.get(url, url)
        if key in self._doubted:
            key = self._spare[url] = spare_key(url)
        return key

    @asynccontextmanager
    async def _hold_object(self, info: ValidPathInfo) -> AsyncIterator[str]:
        """The key of *info*'s object, under its lock."""
        while True:
            url = self._key(info)
            async with self.locks.hold(url):
                # A delete that held the lock until now may have ended with no answer.
                if url not in self._doubted:
                    yield url
                    return

    async def _delete_object(self, url: str, *held: str) -> None:
        """Delete NAR object *url*, whose lock the caller holds. Without an answer, no add uses *url* again.

        The request may be on its way when its caller stops, by an error, a limit or a cancellation. It would then
        remove what a later add put under the same key (nixidae/nixidae#2500).
        """
        async with self._fenced("an object delete", *held, url):
            answered = False
            try:
                answered = await self.bucket.delete_file(url)
            finally:
                if not answered:
                    self._doubted.add(url)

    async def claim(self, *, writable: bool) -> None:
        """Check that the catalog wrote this bucket, before the store writes or deletes in it; adopt it when *writable*.

        Raises :exc:`ForeignBucket` when the two do not belong together, and :exc:`BucketFault` when the bucket cannot
        say. During a hand-over two processes claim at once: the catalog decides the id, and each puts that one.
        """
        db = self.engine.db
        catalog = await db.bucket_id.find()
        held = await self._held_id()
        if writable and not foreign(catalog, held) and (catalog is None or not catalog.written):
            # The insert is a no-op when a row is there: the first process to propose decides.
            catalog = await db.bucket_id.intend(held or secrets.token_hex(16))
            # The row may be another process's, which put the object since this one read it.
            held = await self._held_id()
        if catalog is not None and foreign(catalog, held):
            objects, _bytes = await db.bucket_nar.usage()
            found = "is missing" if held is None else f"holds {held}"
            raise ForeignBucket(
                f"store {self._name}: the catalog names {objects} objects in a bucket it did not write: the catalog"
                f" holds bucket id {catalog.bucket_id}, and the bucket's {ID_OBJECT} object {found}. Point the store"
                " at the bucket this catalog wrote, or move the catalog away to start the store empty"
                " (nixidae/nixidae#1923)"
            )
        if catalog is None or catalog.written or not writable:
            return
        if held is None:
            await self.bucket.put_file(ID_OBJECT, f"{catalog.bucket_id}\n")
        await db.bucket_id.written(catalog.bucket_id)
        log.info("bucket_id_adopted", store=self._name, bucket_id=catalog.bucket_id, found=held is not None)

    async def _held_id(self) -> str | None:
        text = await self.bucket.read_file(ID_OBJECT)
        return None if text is None else text.strip()

    async def stored(self, path: str) -> BucketNar | None:
        """The row of *path* when it names a stored object; ``None`` for no row, or for an add not yet stored."""
        nar = await self.engine.db.bucket_nar.find(path)
        return nar if nar is not None and nar.file_hash is not None else None

    async def nar(self, path: StorePath | str) -> AsyncGenerator[bytes]:
        """The NAR of valid *path*, from the object its row names."""
        nar = await self.stored(str(path))
        if nar is None:
            raise BucketFault(f"store {self._name} names no NAR object for '{magenta(path)}'")
        with self._noting_loss(str(path)):
            async with contextlib.aclosing(self.bucket.stream_object(nar.url, nar.compression)) as pieces:
                async for piece in pieces:
                    yield piece

    @contextlib.contextmanager
    def _noting_loss(self, path: str) -> Iterator[None]:
        """Put *path* in :attr:`lost_nars` when the body finds its object gone. The body's error goes on."""
        try:
            yield
        except BucketObjectGone:
            self.lost_nars.add(path)
            raise

    async def read_derivation(self, drv_path: str) -> Derivation | None:
        """``Store::readDerivation`` from the NAR object, or ``None`` when the store holds none for *drv_path*."""
        nar = await self.stored(drv_path)
        if nar is None:
            return None
        with self._noting_loss(drv_path):
            async with Pieces(self.bucket.stream_object(nar.url, nar.compression)) as source:
                raw = await _regular_file(source)
        if raw is None:
            raise NotARegularFile(drv_path)
        return await parse_store_drv(drv_path, raw, str(self.layout.store_dir))

    async def contents_good(self, path: str, expected: bytes) -> bool:
        """``Worker::pathContentsGood`` (``worker.cc:553``): the object's NAR, hashed again as it streams."""
        nar = await self.stored(path)
        if nar is None:
            return False
        if expected == bytes(32):
            return True
        try:
            digest, _size = await self._hash(nar)
        except BucketFault:
            log.warning("bucket_nar_unreadable", path=path, url=nar.url, exc_info=True)
            return False
        return digest == expected

    async def _hash(self, nar: BucketNar) -> tuple[bytes, int]:
        """The SHA-256 of the NAR in object *nar*, hashed as it streams, and its size."""
        sha256 = hashlib.sha256()
        size = 0
        async with contextlib.aclosing(self.bucket.stream_object(nar.url, nar.compression)) as pieces:
            async for piece in pieces:
                sha256.update(piece)
                size += len(piece)
        return sha256.digest(), size

    async def entries(self) -> list[str]:
        """The base name of each valid path, and of each row an add or a delete left: the collector's walk."""
        engine = self.engine
        names = {path.name for path in await engine.query_all_valid_paths()}
        names.update(path.rsplit("/", 1)[-1] for path, _url in await engine.db.bucket_nar.unfinished())
        return sorted(names)

    async def remove(self, base_name: str, shared: dict[int, int] | None = None) -> int:  # noqa: ARG002 -- a bucket has no `.links`
        """``LocalStore::deleteStorePath`` (``local-store.cc:408``) in the bucket: the narinfo, then the NAR object.

        The object goes only when no other row names it. The row goes last, so a delete that stops part way
        leaves a row whose path is not valid, which the next collection or :meth:`recover` finishes. A narinfo never
        names a NAR object that is gone. It answers the object's file size when it goes.

        A path that the bucket or the database refuses to delete joins :attr:`lost_nars`: no plan names a path that is not valid, so its
        object would fill the bucket, and count in the usage, until the next start.
        """
        try:
            return await self.finish(base_name)
        except (BucketFault, DatabaseError):
            self.lost_nars.add(f"{self.layout.store_dir}/{base_name}")
            raise

    async def finish(self, base_name: str) -> int:
        """:meth:`remove`, for a caller that tries again itself."""
        path = f"{self.layout.store_dir}/{base_name}"
        async with self.locks.hold(path):
            # The collector may name the row of an add that held the lock, and that made the path valid since.
            if await self.engine.is_valid_path_uncached(path):
                return 0
            return await self.remove_locked(path)

    async def retry_unfinished(self) -> None:
        """Put each path that an add or a delete left part way in :attr:`lost_nars`, but one that a task works on now.

        The task that takes them gives up after a while. A longer outage of the bucket is over by the next call.
        """
        for path, _url in await self.engine.db.bucket_nar.unfinished():
            if path not in self.locks:
                self.lost_nars.add(path)

    async def remove_locked(self, path: str) -> int:
        """:meth:`remove` of *path*, whose lock the caller holds and which is not valid."""
        db = self.engine.db
        nar = await db.bucket_nar.find(path)
        if nar is None:
            return 0
        async with self._fenced("a narinfo delete", path):
            await self.bucket.delete_file(f"{path.rsplit('/', 1)[-1][:32]}.narinfo")
        async with self.locks.hold(nar.url):
            freed = 0
            if not await db.bucket_nar.sharers(nar.url, path):
                await self._delete_object(nar.url, path)
                freed = nar.file_size or 0
            await self._still_held("a row removal", path, nar.url)
            await db.bucket_nar.forget(path)
        return freed

    def hold(self, path: str) -> AbstractAsyncContextManager[None]:
        """*path*'s lock, in this process and, once :meth:`share_locks` ran, in every process on the database."""
        return self.locks.hold(path)

    def share_locks(self, shared: SharedLocks) -> None:
        """Take *shared* after each lock of this process, so a second process on the same bucket waits for it."""
        self.locks.shared = shared

    @property
    def shares_locks(self) -> bool:
        return self.locks.shared is not None

    @asynccontextmanager
    async def put(
        self, info: ValidPathInfo, payload: Payload, *, repair: bool, valid: bool, options: PutOptions
    ) -> AsyncIterator[Placed]:
        """The NAR object, checked as it streams, under its row; the shape of :func:`add.stage_into_place`.

        The references are checked first, as no byte goes to the bucket for a path registration would refuse.
        With *valid* the add repairs: the row keeps naming the object it has until the new one is stored, so
        reads go on, and a refused repair leaves the path as it was. The object the row named before goes after
        the body, when no other row names it. The ACLs, optimisation and fsync of a store with files do not apply.
        """
        del repair, options
        if not isinstance(payload, Nar):
            raise NoFiles(f"store {self._name} takes no tree of files for '{magenta(info.path)}': only a NAR")
        source = payload.source
        engine = self.engine
        db = engine.db
        path = str(info.path)
        await self._check_references(info)
        if not valid and await db.bucket_nar.find(path) is not None:
            # An add or a delete of this path stopped part way: it is finished first.
            await self.remove_locked(path)
        info = self.bucket.sign(info)
        positions = engine.hashes_self_reference_positions
        old = await db.bucket_nar.find(path) if valid else None
        before = await db.nix.path_info(path) if valid else None
        # Not the keys of the objects: one epoch's key is not another's, for the same bytes.
        other_bytes = before is not None and self.bucket.nar_object(before) != self.bucket.nar_object(info)
        async with self._hold_object(info) as url:
            if not valid:
                await db.bucket_nar.intend(path, url, self.bucket.compression)
            present = None if valid else await db.bucket_nar.stored_at(url)
            reader: CheckedSource | None = None
            try:
                if present is not None and not await self.bucket.has_file(url):
                    # The bucket lost the object of the path that names it: this add puts it back for both.
                    present = None
                if present is not None and present.file_hash is not None and present.file_size is not None:
                    # Another path holds the object: its stream is still read and checked, as a disk add reads it.
                    checked = await check_source(info, source, positions=positions)
                    nar = present
                else:
                    # A repair puts the object again even when it is there: the object may be what is damaged.
                    reader = CheckedSource(source, NarCheck(info, positions=positions), info.info.nar_size)
                    stored = await self.bucket.put_nar(url, reader, size=info.info.nar_size)
                    if reader.checked is None:
                        raise RuntimeError(f"store {self._name} stored {path} without reading its whole NAR")
                    checked = reader.checked
                    nar = BucketNar(url, self.bucket.compression, stored.file_hash, stored.file_size)
            except BaseException:
                # A stream refused before its last byte committed no object, so the row goes. Past that byte the
                # object may be in the bucket: the row stays for the sweep, which counts the object's sharers.
                # With the lock lost, the row may be another process's add now: the sweep takes it later.
                if not valid and (reader is None or reader.checked is None):
                    with anyio.CancelScope(shield=True):
                        if await self.locks.holds(path) and await self.locks.holds(url):
                            await db.bucket_nar.forget(path)
                raise
            # The row of a valid path may not name other bytes while the path has the hash of the old ones.
            moved = nar if other_bytes else None
            if moved is None:
                await db.bucket_nar.stored(path, nar)
            added = {path: checked.drv} if checked.drv is not None else {}
            read = register.with_added(added, str(self.layout.store_dir), engine.read_derivation)
            try:
                yield Placed(info, read, moved=moved)
            except BaseException:
                if moved is not None and before is not None:
                    await self._show_again(before, old)
                raise
        if old is not None and old.url != url:
            # No later add or delete finds this object: no row names it.
            with anyio.move_on_after(_AFTER_REPAIR_S, shield=True) as limit:
                async with self.locks.hold(old.url):
                    if not await db.bucket_nar.sharers(old.url, path):
                        try:
                            await self._delete_object(old.url)
                        except SharedLockLost:
                            # The path is registered: the add stands, and the old object stays as a stray.
                            log.warning("bucket_old_object_kept", store_id=self._name, url=old.url, exc_info=True)
            if limit.cancelled_caught:
                log.warning("bucket_old_object_kept", store_id=self._name, url=old.url, limit_s=_AFTER_REPAIR_S)

    async def _show_again(self, info: ValidPathInfo, nar: BucketNar | None) -> None:
        """The narinfo of *info* as it was, after a repair that did not register.

        The narinfo of the repair may be in the bucket. It names an object with no row, which the next delete of a path that
        shares it removes.
        """
        path = str(info.path)
        try:
            with anyio.move_on_after(_AFTER_REPAIR_S, shield=True) as limit:
                if await self.engine.db.bucket_nar.find(path) == nar:
                    await self._publish(info, nar)
            if limit.cancelled_caught:
                log.warning("bucket_narinfo_not_restored", store_id=self._name, path=path, limit_s=_AFTER_REPAIR_S)
        except (BucketFault, DatabaseError):
            log.warning("bucket_narinfo_not_restored", store_id=self._name, path=path, exc_info=True)

    async def _check_references(self, info: ValidPathInfo) -> None:
        """Each reference but the path itself is valid. Registration refuses it in the same words, but later."""
        path = str(info.path)
        references = sorted({str(ref) for ref in info.info.references} - {path}, key=lambda p: p.rsplit("/", 1)[-1])
        valid = {str(ref) for ref in await self.engine.query_valid_paths(references)}
        for reference in references:
            if reference not in valid:
                raise register.RegistrationError(f"path '{magenta(reference)}' is not valid")

    async def publish(self, placed: Placed) -> None:
        await self._publish(placed.info, placed.moved or await self.stored(str(placed.info.path)))

    async def _publish(self, info: ValidPathInfo, nar: BucketNar | None) -> None:
        """The narinfo of *info*, naming *nar*."""
        if nar is None:
            raise BucketFault(f"store {self._name} names no NAR object for '{magenta(info.path)}'")
        async with self._fenced("a narinfo put", str(info.path)):
            await self.bucket.publish_narinfo(info, nar)
        # The registration comes next: with the lock lost, the other process's sweep may remove the row and the object.
        await self._still_held("a registration", str(info.path))

    async def signed(self, path: str, sigs: Iterable[Signature], merge: Callable[[], Awaitable[bool]]) -> bool:
        """The narinfo with the merged signatures, then the merge, under the path's lock.

        Not the row first: ``nix store sign`` sends only a signature the path info lacks (``sigs.cc:137``), so a row
        that holds a signature the narinfo lacks is never sent again. A narinfo that fails to go raises
        :exc:`BucketFault` and changes nothing. A merge that fails after it leaves a signature in the narinfo alone,
        and the next narinfo of the path drops it.
        """
        async with self.hold(path):
            info = await self.engine.db.nix.path_info(path)
            if info is None:
                return False
            merged = info.info.model_copy(update={"sigs": info.info.sigs | set(sigs)})
            await self._publish(info.model_copy(update={"info": merged}), await self.stored(path))
            return await merge()

    async def present(self) -> set[str]:
        """The base names of the valid paths whose object the bucket holds now, one question per object.

        A fault raises, and verify stops: the database is the only catalog, so a path read as lost is removed.
        """
        found: dict[str, bool] = {}
        names: set[str] = set()
        for path in await self.engine.query_all_valid_paths():
            nar = await self.stored(path.path)
            if nar is None:
                continue
            if nar.url not in found:
                found[nar.url] = await self.bucket.has_file(nar.url)
            if found[nar.url]:
                names.add(path.name)
        return names

    async def check_links(self, report: Report, *, repair: bool) -> bool:
        """No pass: a bucket shares an object between paths by its row, with no ``.links`` entry to check."""
        del report, repair
        return False

    async def hash_of(self, path: str) -> tuple[str, int]:
        nar = await self.stored(path)
        if nar is None:
            raise BucketObjectGone(f"store {self._name} names no NAR object for '{magenta(path)}'")
        try:
            digest, size = await self._hash(nar)
        except BucketObjectDamaged as ex:
            raise BucketObjectDamaged(
                f"store {self._name} cannot decode '{nar.url}' of '{magenta(path)}': it is damaged"
            ) from ex
        return digest.hex(), size

    async def is_lost(self, path: str) -> bool:
        """Whether *path*'s row names an object that the bucket does not have now.

        A read's answer alone does not say it: S3 answers 403 for an absent object to credentials that may not list.
        """
        nar = await self.stored(path)
        return nar is not None and not await self._has_object(nar.url)

    async def _has_object(self, url: str) -> bool:
        """Whether the bucket has object *url*. An answer of no counts only from the store's own bucket.

        A proxy with no route, a bucket made anew and a directory not mounted say no for every object, and to believe
        that would remove good paths. :exc:`BucketFault` then.
        """
        if await self.bucket.has_file(url):
            return True
        if not await self.bucket.has_file("nix-cache-info"):
            raise BucketFault(f"store {self._name}'s bucket has no nix-cache-info either: this is not its bucket")
        return False

    async def lost(self, path: str, invalidate: Callable[[], Awaitable[None]]) -> bool:
        """The row, then the narinfo, and the object when no other row names it, under the path's lock.

        An add that put the object back since the existence pass keeps the path.
        """
        async with self.hold(path):
            nar = await self.stored(path)
            if nar is not None and await self._has_object(nar.url):
                return False
            await invalidate()
            await self.remove_locked(path)
            return True

    async def put_log(self, drv: str, log: bytes | Iterable[bytes]) -> None:
        """The log in the bucket, where a client of the cache reads it; no file on this machine.

        A second log of one derivation replaces the first, as ``BinaryCacheStore::addBuildLog``
        (``binary-cache-store.cc:753``) does; ``LocalStore::addBuildLog`` (``local-store.cc:1645``) keeps the first.
        """
        build_log.check_drv_base_name(drv)
        await self.bucket.put_log(drv, log if isinstance(log, bytes) else b"".join(log))

    async def recover(self, since: int | None, progress: Progress) -> tuple[list[str], list[str]]:
        """Finish each add and delete that stopped part way, before the store serves.

        No path's NAR needs hashing again: an object commits whole, after its check, and a path is valid only
        after that. A row whose path is not valid goes with its narinfo, and with its object when no other row
        names it. It answers the removed paths, and keeps none.

        A bucket that refuses one remove leaves that row for the next start: the store starts and serves what is
        whole. Raising instead stopped every start the same way.
        """
        del since, progress
        removed: list[str] = []
        for path, _url in await self.engine.db.bucket_nar.unfinished():
            try:
                await self.remove(path.rsplit("/", 1)[-1])
            except BucketFault as fault:
                log.warning("bucket_recover_refused", path=path, error=str(fault))
                continue
            removed.append(path)
        return removed, []

    async def optimise(
        self, *, hold: Callable[[str], Awaitable[None]], report: Report | None = None
    ) -> hard_links.OptimiseStats:
        """No file to hard-link: two paths with one NAR share one object already."""
        del hold, report
        return hard_links.OptimiseStats()

    async def collected(self, report: Report) -> None:
        del report


async def _regular_file(source: Source) -> bytes | None:
    """The contents of the NAR that *source* gives, when it holds one regular file; ``None`` for another tree."""
    parser = NarParser()
    parts: list[bytes] = []
    first = True
    while parser.wanted:
        for event in parser.feed(await source.read(parser.wanted)):
            if first and not isinstance(event, Regular):
                return None
            first = False
            if isinstance(event, Contents):
                parts.append(event.data)
    return b"".join(parts)
