"""A local store whose NARs are in a bucket and whose database is the authority (nixidae/nixidae#1845).

The bucket is a binary cache: a NAR object and a narinfo per path, which `nix copy --from` reads as it reads any
cache. The database holds Nix's tables and `PynixdBucketNar`, which names each path's object, so a read takes no
narinfo request. pynixd-store has no HTTP client: the store above passes the bucket in as a `NarBucket`.

An add goes in this order, each step before the commit that a refusal must not follow:

1. the row of `PynixdBucketNar`, with no file, so a crash leaves a row to sweep and no unnamed object;
2. the NAR object, through `CheckedSource`, which refuses a bad stream before its last byte;
3. the checks of the registration (`prepare_registrations`), from the bytes the NAR held;
4. the narinfo, which publishes the path to a client of the cache;
5. the rows of Nix's tables, which make the path valid.

Two paths with one NAR hash share one object. A path lock comes first, then the object's lock, so an add and a
delete of the same object take turns. Both locks are in the process: one writer per bucket.
"""

from __future__ import annotations

import contextlib
import hashlib
import tempfile
from dataclasses import dataclass
from typing import IO, TYPE_CHECKING, Final, Protocol

import anyio
import anyio.to_thread
import structlog

from nix_daemon_protocol.content_address import ContentAddress as WireContentAddress
from nix_daemon_protocol.nar_hash import NARHash
from nix_daemon_protocol.path_info import UnkeyedValidPathInfo
from nix_daemon_protocol.store_path import StorePath
from nix_daemon_protocol.valid_path_info import ValidPathInfo
from nix_daemon_protocol.wire_time import Time

from . import build_log, optimise as hard_links, register
from .add import IGNORED_ACLS, AddError, check_import_signatures
from .bucket_nar_tables import BucketNar
from .builder.refscan import RefScanner
from .content import Attached
from .content_address import ContentAddress, Method, content_addressed_path, new_hash
from .drv_parser import parse_store_drv
from .engine import StoreEngine
from .errors import BucketFault as BucketFault, PynixdError
from .hintfmt import magenta
from .nar_check import CheckedSource, NarCheck, check_source
from .nar_parse import Contents, NarParser, Regular
from .path_locks import PathLocks
from .source import Pieces, Prefixed
from .text_add import regular_framing

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Awaitable, Callable, Iterable, Mapping
    from pathlib import Path
    from typing import Any

    from .add import PlacedFile
    from .drv_parser import Derivation
    from .engine import Repair, Report
    from .source import Source
    from .store_layout import StoreLayout
    from .temp_roots import RootWriter

log = structlog.get_logger(__name__)


class NoFiles(PynixdError):
    """A bucket store holds no files on this machine: what needs them has to go another way."""


@dataclass(frozen=True, slots=True)
class StoredFile:
    """The file the bucket holds for a NAR: what the narinfo names as `FileHash` (nix32 SHA-256) and `FileSize`."""

    file_hash: str
    file_size: int


class NarBucket(Protocol):
    """The binary cache a `BucketContent` keeps its NARs and narinfos in. Each method raises `BucketFault`."""

    @property
    def compression(self) -> str:
        """How `put_nar` compresses a NAR, as a narinfo names it."""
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

    async def delete_file(self, name: str) -> None:
        """Delete object *name*; one that is gone already is no error."""
        ...


class BucketContent(Attached):
    """The NARs of a store, in a bucket: the catalog's `PynixdBucketNar` names each path's object.

    A read takes no narinfo request. No file is on this machine but the build logs, which stay in the log
    directory.
    """

    def __init__(self, layout: StoreLayout, bucket: NarBucket, *, name: str) -> None:
        self.layout = layout
        self.bucket = bucket
        self._name = name
        #: Path locks and object locks; their keys never collide, as a store path starts with `/`.
        self.locks = PathLocks()

    async def stored(self, path: str) -> BucketNar | None:
        """The row of *path* when it names a stored object; `None` for no row, or for an add not yet stored."""
        nar = await self.engine.db.bucket_nar.find(path)
        return nar if nar is not None and nar.file_hash is not None else None

    async def nar(self, path: StorePath | str) -> AsyncGenerator[bytes]:
        """The NAR of valid *path*, from the object its row names."""
        nar = await self.stored(str(path))
        if nar is None:
            raise BucketFault(f"store {self._name} names no NAR object for '{magenta(path)}'")
        async with contextlib.aclosing(self.bucket.stream_object(nar.url, nar.compression)) as pieces:
            async for piece in pieces:
                yield piece

    async def read_derivation(self, drv_path: str) -> Derivation | None:
        """`Store::readDerivation` from the NAR object, or `None` when the store holds none for *drv_path*."""
        nar = await self.stored(drv_path)
        if nar is None:
            return None
        async with Pieces(self.bucket.stream_object(nar.url, nar.compression)) as source:
            raw = await _regular_file(source)
        if raw is None:
            return None
        return await parse_store_drv(drv_path, raw, str(self.layout.store_dir))

    async def contents_good(self, path: str, expected: bytes) -> bool:
        """`Worker::pathContentsGood` (`worker.cc:553`): the object's NAR, hashed again as it streams."""
        nar = await self.stored(path)
        if nar is None:
            return False
        if expected == bytes(32):
            return True
        sha256 = hashlib.sha256()
        try:
            async with contextlib.aclosing(self.bucket.stream_object(nar.url, nar.compression)) as pieces:
                async for piece in pieces:
                    sha256.update(piece)
        except BucketFault:
            log.warning("bucket_nar_unreadable", path=path, url=nar.url, exc_info=True)
            return False
        return sha256.digest() == expected

    async def entries(self) -> list[str]:
        """The base name of each valid path, and of each row an add or a delete left: the collector's walk."""
        engine = self.engine
        names = {path.name for path in await engine.query_all_valid_paths()}
        names.update(path.rsplit("/", 1)[-1] for path, _url in await engine.db.bucket_nar.unfinished())
        return sorted(names)

    async def remove(self, base_name: str) -> int:
        """`LocalStore::deleteStorePath` (`local-store.cc:408`) in the bucket: the narinfo, then the NAR object.

        The object goes only when no other row names it. The row goes last, so a delete that stops part way
        leaves a row whose path is not valid, which the next collection or `recover` finishes. A narinfo never
        names a NAR object that is gone. It answers the object's file size when it goes.
        """
        path = f"{self.layout.store_dir}/{base_name}"
        async with self.locks.hold(path):
            # The collector may name the row of an add that held the lock, and that made the path valid since.
            if await self.engine.is_valid_path_uncached(path):
                return 0
            return await self.remove_locked(path)

    async def remove_locked(self, path: str) -> int:
        """`remove` of *path*, whose lock the caller holds and which is not valid."""
        db = self.engine.db
        nar = await db.bucket_nar.find(path)
        if nar is None:
            return 0
        await self.bucket.delete_file(f"{path.rsplit('/', 1)[-1][:32]}.narinfo")
        async with self.locks.hold(nar.url):
            freed = 0
            if not await db.bucket_nar.sharers(nar.url, path):
                await self.bucket.delete_file(nar.url)
                freed = nar.file_size or 0
            await db.bucket_nar.forget(path)
        return freed

    async def put_log(self, drv: str, log: bytes | Iterable[bytes]) -> None:
        await anyio.to_thread.run_sync(build_log.add_build_log, self.layout.log_dir, drv, log)

    async def recover(self, since: int) -> tuple[list[str], list[str]]:
        """Finish each add and delete that stopped part way, before the store serves.

        No path's NAR needs hashing again: an object commits whole, after its check, and a path is valid only
        after that. A row whose path is not valid goes with its narinfo, and with its object when no other row
        names it. It answers the removed paths, and keeps none.
        """
        del since
        removed: list[str] = []
        for path, _url in await self.engine.db.bucket_nar.unfinished():
            await self.remove(path.rsplit("/", 1)[-1])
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


class BucketEngine(StoreEngine):
    """The operations of a store over a bucket, with Nix's names."""

    keeps_files = False

    def __init__(
        self,
        layout: StoreLayout,
        *,
        bucket: NarBucket,
        writes: bool,
        read_config: Callable[[], Awaitable[Mapping[str, Any]]],
        on_change: Callable[[StorePath], None],
        name: str,
        roots: RootWriter | None = None,
    ) -> None:
        self.bucket_content = BucketContent(layout, bucket, name=name)
        super().__init__(
            layout,
            writes=writes,
            read_config=read_config,
            on_change=on_change,
            name=name,
            roots=roots,
            content=self.bucket_content,
        )

    @property
    def bucket(self) -> NarBucket:
        return self.bucket_content.bucket

    @property
    def locks(self) -> PathLocks:
        return self.bucket_content.locks

    def files_of(self, path: StorePath | str) -> Path:
        raise NoFiles(f"store {self._name} keeps '{magenta(path)}' in a bucket: it has no files on this machine")

    async def add_to_store(
        self,
        info: ValidPathInfo,
        source: Source,
        *,
        repair: bool,
        ignored_acls: frozenset[str] = IGNORED_ACLS,
        auto_optimise: bool | None = None,
        fsync: bool | None = None,
        report: Report | None = None,
    ) -> None:
        """`LocalStore::addToStore` (`local-store.cc:1046`) into the bucket: the shape of `add.add_staged`.

        A valid path reads nothing of *source*, unless *repair*. The ACLs, optimisation and fsync of a store
        with files do not apply.
        """
        del ignored_acls, auto_optimise, fsync
        path = str(info.path)
        try:
            self.layout.real_path(info.path)
        except ValueError as error:
            raise AddError(str(error)) from error
        if not repair and await self.is_valid_path_uncached(path):
            return
        async with self.locks.hold(path):
            valid = await self.is_valid_path_uncached(path)
            if valid and not repair:
                return
            await self._check_references(info)
            if not valid and await self.db.bucket_nar.find(path) is not None:
                # An add or a delete of this path stopped part way: it is finished first.
                await self.bucket_content.remove_locked(path)
            await self._add(self.bucket.sign(info), source, report, repairs=valid)

    async def _check_references(self, info: ValidPathInfo) -> None:
        """Each reference but the path itself is valid, before any byte goes to the bucket.

        Registration would refuse it in the same words, but only after the narinfo is out.
        """
        path = str(info.path)
        references = sorted({str(ref) for ref in info.info.references} - {path}, key=lambda p: p.rsplit("/", 1)[-1])
        valid = {str(ref) for ref in await self.query_valid_paths(references)}
        for reference in references:
            if reference not in valid:
                raise register.RegistrationError(f"path '{magenta(reference)}' is not valid")

    async def _add(self, info: ValidPathInfo, source: Source, report: Report | None, *, repairs: bool) -> None:
        """Store *info*'s NAR and register it. With *repairs* the path is valid: its row keeps naming the object it
        has until the new one is stored, so reads go on, and a refused repair leaves the path as it was."""
        path = str(info.path)
        url = self.bucket.nar_object(info)
        positions = self.hashes_self_reference_positions
        old = await self.db.bucket_nar.find(path) if repairs else None
        async with self.locks.hold(url):
            if not repairs:
                await self.db.bucket_nar.intend(path, url, self.bucket.compression)
            present = None if repairs else await self.db.bucket_nar.stored_at(url)
            reader: CheckedSource | None = None
            try:
                if present is not None and present.file_hash is not None and present.file_size is not None:
                    # Another path holds the object: its stream is still read and checked, as `add_nar` reads it.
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
                if not repairs and (reader is None or reader.checked is None):
                    with anyio.CancelScope(shield=True):
                        await self.db.bucket_nar.forget(path)
                raise
            await self.db.bucket_nar.stored(path, nar)
            added = {path: checked.drv} if checked.drv is not None else {}
            read = register.with_added(added, str(self.layout.store_dir), self.read_derivation)
            registrations = await self.prepare_registrations([info], report, read)
            await self.bucket.publish_narinfo(info, nar)
            with anyio.CancelScope(shield=True):
                await self._register(registrations)
        if old is not None and old.url != url:
            async with self.locks.hold(old.url):
                if not await self.db.bucket_nar.sharers(old.url, path):
                    await self.bucket.delete_file(old.url)

    async def import_nar(
        self,
        info: ValidPathInfo,
        source: Source,
        *,
        dont_check_sigs: bool,
        repair: bool = False,
        tree: Path | None = None,
    ) -> None:
        """`add.import_nar` into the bucket: the signature check, then the add under a temporary root of its own."""
        if tree is not None:
            raise NoFiles(f"store {self._name} takes no tree of files for '{magenta(info.path)}': only a NAR")
        settings = await self.settings()
        if not dont_check_sigs and settings.require_sigs:
            warnings: list[str] = []
            try:
                check_import_signatures(self, info, settings, {}, warnings)
            finally:
                for warning in warnings:
                    log.warning("import_signature_warning", path=str(info.path), warning=warning)
        roots = self.temp_roots()
        try:
            if not await roots.add(info.path):
                raise AddError(f"pynixd cannot write a temporary root for '{magenta(info.path)}'")
            await self.add_to_store(info, source, repair=repair)
        finally:
            with anyio.CancelScope(shield=True):
                await roots.close()

    async def verify_store(self, *, check_contents: bool, report: Report, repair: Repair | None = None) -> bool:
        raise NoFiles(f"store {self._name} has no store directory to verify: its NARs are in a bucket")

    async def add_placed(self, files: Iterable[PlacedFile]) -> None:
        raise NoFiles(f"store {self._name} takes no placed files: only a NAR")

    async def add_to_store_from_dump(
        self,
        name: str,
        method: Method,
        algo: str,
        references: frozenset[str],
        source: Source,
        *,
        root: Callable[[str], Awaitable[None]],
        repair: bool = False,
        provenance: str = "",
        ignored_acls: frozenset[str] = IGNORED_ACLS,
        scan: bool = False,
        auto_optimise: bool | None = None,
        fsync: bool | None = None,
        report: Report | None = None,
    ) -> str:
        """`LocalStore::addToStoreFromDump` (`local-store.cc:1151`) into the bucket: the shape of `add.add_dump`.

        The dump is spooled and hashed as it comes, in memory up to `nar-buffer-size`. A flat or text dump is one
        file, so its NAR is the dump inside a regular file's framing; a NAR dump is its own NAR. The NAR then goes
        through `add_to_store`, which checks it as any added NAR. *scan* keeps the *references* whose hash part the
        dump names: the framing holds no run of nix32 characters, so the dump scans as its NAR does.
        """
        del ignored_acls, auto_optimise, fsync
        if method is Method.GIT:
            raise NoFiles(f"store {self._name} takes no Git dump: add '{name}' as a NAR")
        settings = await self.settings()
        spool = _Spool(algo, references if scan else frozenset(), settings.nar_buffer_size)
        try:
            while chunk := await source.read(_DUMP_READ):
                await anyio.to_thread.run_sync(spool.write, chunk)
            if scan:
                references = spool.found
            ca = ContentAddress(method, algo, spool.hasher.digest())
            try:
                path = content_addressed_path(ca, name, references, str(self.layout.store_dir))
            except ValueError as error:
                raise AddError(str(error)) from error
            await root(path)
            if not repair and await self.is_valid_path_uncached(path):
                return path
            framed = method in (Method.FLAT, Method.TEXT)
            head, tail = regular_framing(spool.size) if framed else (b"", b"")
            nar_size = len(head) + spool.size + len(tail)
            nar_hash = await anyio.to_thread.run_sync(spool.nar_hash, head, tail)
            info = ValidPathInfo(
                path=StorePath(path=path),
                info=UnkeyedValidPathInfo(
                    nar_hash=NARHash(hash=nar_hash.hex()),
                    references={StorePath(path=ref) for ref in references},
                    registration_time=Time(ts=0),
                    nar_size=nar_size,
                    ultimate=False,
                    sigs=set(),
                    ca=WireContentAddress(value=ca.render()),
                    provenance=provenance,
                ),
            )
            await self.add_to_store(info, spool.source(head, tail), repair=repair, report=report)
            return path
        finally:
            spool.close()


_DUMP_READ: Final = 64 * 1024


class _Spool:
    """A dump as it comes: hashed with *algo*, scanned for *candidates*, kept in memory up to *in_memory* bytes."""

    def __init__(self, algo: str, candidates: frozenset[str], in_memory: int) -> None:
        self.hasher = new_hash(algo)
        self._by_hash = {path.rsplit("/", 1)[-1][:32]: path for path in candidates}
        self._scanner = RefScanner(self._by_hash)
        self._file = tempfile.SpooledTemporaryFile(max_size=in_memory)  # noqa: SIM115 -- closed by `close`
        self.size = 0

    def write(self, chunk: bytes) -> None:
        self.hasher.update(chunk)
        self._scanner.feed(chunk)
        self._file.write(chunk)
        self.size += len(chunk)

    @property
    def found(self) -> frozenset[str]:
        """The candidates whose hash part the dump names."""
        return frozenset(self._by_hash[h] for h in self._scanner.seen)

    def nar_hash(self, head: bytes, tail: bytes) -> bytes:
        """The SHA-256 of the NAR: *head*, the dump, *tail*."""
        sha256 = hashlib.sha256(head)
        self._file.seek(0)
        while piece := self._file.read(_DUMP_READ):
            sha256.update(piece)
        sha256.update(tail)
        return sha256.digest()

    def source(self, head: bytes, tail: bytes) -> Source:
        """The NAR as a source: *head*, the dump read back from the start, *tail*."""
        self._file.seek(0)
        return Prefixed(head, _Suffixed(self._file, tail))

    def close(self) -> None:
        self._file.close()


class _Suffixed:
    """A spooled file read on a worker thread, then *tail*."""

    def __init__(self, file: IO[bytes], tail: bytes) -> None:
        self._file = file
        self._tail = tail

    async def read(self, n: int) -> bytes:
        data = await anyio.to_thread.run_sync(self._file.read, n)
        if data:
            return data
        data, self._tail = self._tail[:n], self._tail[n:]
        return data

    async def skip(self, n: int) -> None:
        while n:
            data = await self.read(n)
            if not data:
                raise EOFError(f"the source ended, {n} more bytes to skip")
            n -= len(data)


async def _regular_file(source: Source) -> bytes | None:
    """The contents of the NAR that *source* gives, when it holds one regular file; `None` for another tree."""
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
