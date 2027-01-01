"""A binary cache, whatever carries its files: Nix's :class:`BinaryCacheStore`.

The narinfo, the codecs and the operations live here. A subclass supplies
the transport: :class:`HTTPBinaryCacheStore` (``http_binary_cache.py``) over
:mod:`aiohttp`, :class:`LocalBinaryCacheStore` (``local_binary_cache.py``) over a
directory, as ``HttpBinaryCacheStore`` and :class:`LocalBinaryCacheStore` sit on
:class:`BinaryCacheStore` in Nix. This module imports no transport, so a daemon
whose only cache is a directory loads no :mod:`aiohttp` (issue #30).

A cache that takes writes adds a path in two steps: :meth:`stage` puts the NAR
object, :meth:`publish` puts the narinfo. The narinfo is the commit: a client sees
the path only once its NAR is whole. A transport supplies three writes:
:meth:`_put_nar`, :meth:`_put_file` and :meth:`_has_file`.
"""

from __future__ import annotations

import bz2
import contextlib
import gzip
import hashlib
import json
import lzma
from abc import abstractmethod
from collections import deque
from dataclasses import dataclass
from pathlib import PurePosixPath
from typing import TYPE_CHECKING, Final, NoReturn, Protocol

import anyio
import anyio.to_thread
import brotli
import lz4.frame
import structlog
from compression import zstd as stdlib_zstd

from nix_daemon_protocol.signature import Signature
from nix_daemon_protocol.store_dir import store_dir, store_dir as default_store_dir
from nix_daemon_protocol.valid_path_info import ValidPathInfo
from pynixd_store.bucket_content import Listed, StoredFile
from pynixd_store.build_trace import parse_build_trace_value
from pynixd_store.errors import BucketObjectDamaged
from pynixd_store.nar_info import COMPRESSIONS as COMPRESSIONS, parse_nar_info
from pynixd_store.signing import PublicKey, SecretKey, nar_hash_for_a_fingerprint, sign_path_info
from pynixd_store.source import Pieces
from pynixd_store.store_path import StorePath
from pynixd_store.text_add import text_path
from pynixd_store.threads import own_thread
from pynixd_store.utils import nix32_encode

from .. import metrics
from ..exceptions import BackendError, CacheFault, NarGone, PathGone, StoreDirMismatch
from ..serde import DrvOutput, Realisation
from .abilities import WritableStore
from .base import Store, unmarked
from .s3_upload import NARINFO_TYPE, Uploaded, nar_object, narinfo_text
from .wire_adapter import NativeStore

if TYPE_CHECKING:
    import io
    from collections.abc import AsyncGenerator, AsyncIterator, Awaitable, Callable, Iterable, Set as AbstractSet
    from pathlib import Path

    from pynixd_store.background import Background
    from pynixd_store.bucket_nar_tables import BucketNar
    from pynixd_store.source import Source

    from ..config import GhaCacheSpec, HTTPBinaryCacheSpec, LocalBinaryCacheSpec, NarCompression, S3BinaryCacheSpec
    from .abilities import Root
    from .s3_upload import FileDigest

log = structlog.get_logger(__name__)

NAR_PIECE = 1024 * 1024
"""The most one :meth:`read` of a codec returns."""

LOG_TYPE: Final = "text/plain; charset=utf-8"
"""The content type of a build log, as ``BinaryCacheStore::addBuildLog`` (``binary-cache-store.cc:760``) puts it."""
TEXT_TYPE: Final = LOG_TYPE
"""The content type of a small text object pynixd keeps in a bucket, such as its id."""


@dataclass(frozen=True)
class NarInfo:
    """A parsed ``.narinfo`` of a binary cache."""

    path: StorePath
    url: str
    compression: str
    file_hash: str
    file_size: int
    valid_path_info: ValidPathInfo

    @property
    def references(self) -> set[StorePath]:
        return {StorePath(str(path)) for path in self.valid_path_info.info.references}


@dataclass(frozen=True)
class StagedNar:
    """A path whose NAR is in the cache and whose narinfo is not: :meth:`stage` made it, :meth:`publish` commits it."""

    info: ValidPathInfo
    """Signed by the store's key, when it has one."""
    url: str
    compression: NarCompression
    digest: FileDigest


HASH_ON_A_THREAD: Final = 128 * 1024
"""From how many bytes a hash leaves the event loop. The hop takes about 45 µs, and SHA-256 of 64 KiB 26 µs."""


class _NarCheck:
    """The NAR of *info* from *source*: the read that would give its last byte raises when its hash does not match.

    The NAR object's key names the claimed NAR hash, and a transport commits the object once the source ends. A
    refusal after that commit leaves a bad stream in place of a good object that other paths share. So the
    refusal comes before the last byte. Past the NAR's size the source gives ``b""``.
    """

    def __init__(self, source: Source, info: ValidPathInfo, store_id: str) -> None:
        self._source = source
        self._info = info
        self._store_id = store_id
        self._sha256 = hashlib.sha256()
        self._left = info.info.nar_size
        self.checked = info.info.nar_size == 0
        if self.checked:
            self._refuse_if_wrong()

    async def read(self, n: int) -> bytes:
        if not self._left or n <= 0:
            return b""
        data = await self._source.read(min(n, self._left))
        if not data:
            self._refuse(f"the NAR ended {self._left} bytes before its size {self._info.info.nar_size}")
        if len(data) < HASH_ON_A_THREAD:
            self._sha256.update(data)
        else:
            await anyio.to_thread.run_sync(self._sha256.update, data)
        self._left -= len(data)
        if not self._left:
            self._refuse_if_wrong()
            self.checked = True
        return data

    async def skip(self, n: int) -> None:
        while n:
            data = await self.read(n)
            if not data:
                raise EOFError(f"the source ended, {n} more bytes to skip")
            n -= len(data)

    def _refuse_if_wrong(self) -> None:
        got = f"sha256:{nix32_encode(self._sha256.digest())}"
        want = nar_hash_for_a_fingerprint(self._info.info.nar_hash)
        if got != want:
            self._refuse(f"NAR hash {got}, but the path info names {want}")

    def _refuse(self, why: str) -> NoReturn:
        raise BackendError(f"{self._store_id} refuses {self._info.path}: {why}")


class BinaryCacheStore(NativeStore):
    """A store that answers from ``.narinfo`` files and streams NARs; it takes writes when :attr:`writable`."""

    def __init__(self, spec: HTTPBinaryCacheSpec | LocalBinaryCacheSpec | S3BinaryCacheSpec | GhaCacheSpec) -> None:
        super().__init__(spec)
        self.max_fail_ratio = spec.max_fail_ratio
        self.cache_info: dict[str, str] = {}
        self._want_mass_query_given = spec.want_mass_query is not None
        self._recent_results: deque[bool] = deque(maxlen=spec.health_window)
        self._store_dir = spec.store_dir or store_dir()
        self.compression: NarCompression = "none"
        """How :meth:`stage` compresses a NAR."""
        self.secret_key_file: Path | None = None
        """Nix's ``secret-key``: the key that signs each path the store writes; ``None`` signs nothing."""
        self._secret_key: SecretKey | None = None
        self.vouched: Callable[[StorePath], Awaitable[bool]] | None = None
        """Whether :meth:`stage` may sign a path of the local store; ``None`` signs each. A cold tier sets it."""

    @property
    def store_dir(self) -> str:
        """The store directory the cache holds paths of: ``?store=``, else pynixd's own."""
        return self._store_dir

    @property
    def opened(self) -> bool:
        """Whether the cache opened; one whose ``nix-cache-info`` failed is in no substituter list."""
        return True

    @property
    def own_key(self) -> PublicKey | None:
        """The public half of the key that signs what the cache writes, once :meth:`start` read it."""
        key = self._secret_key
        return None if key is None else PublicKey(key.name, key.public_key_bytes)

    def _take_cache_info(self, info: dict[str, str]) -> None:
        """Keep *info*; its ``Priority`` ranks the cache unless the spec names one (:attr:`CacheSubstituter.priority`).

        ``nix-cache-info`` only sets the defaults: ``?priority=`` and ``?want-mass-query=`` win (``binary-cache-store.cc:66``).
        A cache of another store directory does not open (``binary-cache-store.cc:58``).
        """
        if info["StoreDir"] != self.store_dir:
            raise StoreDirMismatch(
                f"binary cache '{self.store_id}' is for Nix stores with prefix '{info['StoreDir']}', not '{self.store_dir}'"
            )
        self.cache_info = info
        if not self._want_mass_query_given:
            self.want_mass_query = info.get("WantMassQuery") == "1"

    @abstractmethod
    async def _get_file(self, name: str) -> str | None:
        """The text of the cache's file *name*, ``None`` when it has none; :exc:`CacheFault` when the read fails."""

    async def _get_narinfo_raw(self, hash_part: str) -> str | None:
        """The text of ``<hash_part>.narinfo``, ``None`` on a miss; :exc:`CacheFault` when the read fails."""
        try:
            text = await self._get_file(f"{hash_part}.narinfo")
        except CacheFault:
            metrics.BINARY_CACHE_NARINFO.labels(store_id=self.store_id, result="error").inc()
            log.debug("binary_cache_narinfo_failed", store_id=self.store_id, hash_part=hash_part, exc_info=True)
            self._record_result(False)
            raise
        if text is None:
            # A miss, and not a fault. Counted apart from an error because a
            # cache that answers 404 for everything and one that cannot be
            # reached look the same to a build and are a different thing to fix.
            metrics.BINARY_CACHE_NARINFO.labels(store_id=self.store_id, result="miss").inc()
            return None
        metrics.BINARY_CACHE_NARINFO.labels(store_id=self.store_id, result="hit").inc()
        self._record_result(True)
        return text

    async def find_realisation(
        self, drv_output: DrvOutput, drv_path: StorePath, *, by_path: bool
    ) -> Realisation | None:
        """The realisation the cache holds for one derivation output, under *drv_output*.

        ``queryRealisationUncached`` reads one ``.doi`` file, named as the local
        store's Nix names it: ``realisations/<drvOutput>.doi`` in Nix 2.34
        (``binary-cache-store.cc:515``), ``build-trace-v2/<drv>/<output>.doi`` in
        2.35 (``binary-cache-store.cc:667``), which *by_path* selects. Each
        version names its own prefix (``binary-cache-store.hh:95``, ``:118``). A file
        that fails to read or parse raises :exc:`CacheFault`, as Nix's read throws.
        """
        name = (
            f"build-trace-v2/{drv_path.name}/{drv_output.output_name}.doi"
            if by_path
            else f"realisations/{drv_output}.doi"
        )
        text = await self._get_file(name)
        log.debug("binary_cache_realisation", store_id=self.store_id, file=name, found=text is not None)
        if text is None:
            return None
        try:
            value = parse_build_trace_value(text)
        except ValueError as ex:
            raise CacheFault(f"while parsing file '{name}' as a build trace value for key '{drv_output}'") from ex
        return Realisation(
            id=drv_output,
            out_path=value.out_path,
            signatures=[Signature(signature) for signature in sorted(value.signatures)],
        )

    @abstractmethod
    def stream_nar(self, narinfo: NarInfo) -> AsyncGenerator[bytes]:
        """The decompressed NAR that *narinfo* names; :exc:`NarGone` when the cache lost it."""

    def stream_object(self, url: str, compression: str) -> AsyncGenerator[bytes]:
        """The decompressed NAR in the cache's file *url*, with no narinfo; :exc:`NarGone` when the cache lost it."""
        del compression
        raise CacheFault(f"{self.store_id} cannot read {url} without its narinfo")

    @property
    def is_healthy(self) -> bool:
        """Whether the recent failure rate is within the configured max_fail_ratio."""
        if not self._recent_results:
            return True
        failures = sum(1 for result in self._recent_results if not result)
        return failures / len(self._recent_results) <= self.max_fail_ratio

    async def is_valid_path(self, path: StorePath) -> bool:
        return await self.get_narinfo(StorePath(str(path))) is not None

    async def query_path_info(self, path: StorePath) -> ValidPathInfo | None:
        cached = self.get_path_info(path)
        if cached is not None:
            return cached
        narinfo = await self.get_narinfo(StorePath(str(path)))
        if narinfo is None:
            return None
        self.add_path_info(narinfo.valid_path_info)
        return narinfo.valid_path_info

    async def query_path_from_hash_part(self, hash_part: str) -> StorePath | None:
        narinfo = await self.get_narinfo_by_hash_part(hash_part)
        return None if narinfo is None else StorePath(path=str(narinfo.path))

    async def query_valid_paths(self, paths: Iterable[StorePath], *, substitute: bool = False) -> set[StorePath]:
        """Each path's ``.narinfo``, all at once. A cache substitutes nothing, so *substitute* changes nothing.

        Over HTTPS a serial loop pays the full latency of every miss: a
        thousand-path closure at 50 ms a lookup is nearly a minute. The
        transport bounds the flight (:class:`HTTPBinaryCacheStore`'s semaphore).
        """
        del substitute
        valid: set[StorePath] = set()

        async def check(path: StorePath) -> None:
            if await self.get_narinfo(StorePath(str(path))) is not None:
                valid.add(path)

        async with anyio.create_task_group() as tg:
            for path in paths:
                tg.start_soon(check, path)
        return valid

    async def download_size(self, path: StorePath) -> int:
        """The narinfo's ``FileSize``."""
        narinfo = await self.get_narinfo(path)
        return narinfo.file_size if narinfo is not None else 0

    async def read_nar(self, path: StorePath, nar_size: int) -> AsyncGenerator[bytes]:
        """The NAR that the narinfo of *path* names, decompressed.

        NIX-DEVIATION (#27): ``BinaryCacheStore::narFromPath`` (``binary-cache-store.cc:553``) takes the narinfo
        that the substitution goal read, from its narinfo cache, so Nix still fetches
        a path whose narinfo the cache deleted. pynixd reads the narinfo again and takes a missing one as a
        substitute gone (``substitution-goal.cc:269``): the goal builds the path. A cache drops a narinfo to
        stop serving its path. Reverse it if a cache that deletes narinfos makes pynixd build what it could fetch.
        """
        del nar_size
        narinfo = await self.get_narinfo(path)
        if narinfo is None:
            raise NarGone(f"file '{path.hash_part()}.narinfo' does not exist in binary cache")
        async with contextlib.aclosing(self.stream_nar(narinfo)) as chunks:
            async for chunk in chunks:
                yield chunk

    async def get_narinfo(self, path: StorePath) -> NarInfo | None:
        """The ``.narinfo`` of *path*, or ``None`` when the cache has another path under its hash."""
        return await self.get_narinfo_by_hash_part(path.hash_part(), expected_path=path)

    async def get_narinfo_by_hash_part(self, hash_part: str, expected_path: StorePath | None = None) -> NarInfo | None:
        """The parsed ``.narinfo``; a fault counts as a miss, as a substitution takes it."""
        try:
            fetched = await self.fetch_narinfo(hash_part)
        except CacheFault:
            return None
        if fetched is None:
            return None
        _, info = fetched
        if expected_path is not None and info.path != expected_path:
            return None
        return info

    async def read_narinfo(self, hash_part: str) -> str | None:
        """The text of ``<hash_part>.narinfo``; ``None`` when the cache has none, :exc:`CacheFault` when the read fails.

        :meth:`get_narinfo` takes a fault for a miss, as a substitution does."""
        return await self._get_file(f"{hash_part}.narinfo")

    async def get_listing(self, hash_part: str) -> str | None:
        """The NAR listing ``<hash_part>.ls`` (``listNar``, ``nar-accessor.cc``), unsigned; ``None`` when the cache has
        none, :exc:`CacheFault` when the read fails."""
        return await self._get_file(f"{hash_part}.ls")

    async def fetch_narinfo(self, hash_part: str) -> tuple[str, NarInfo] | None:
        """One ``.narinfo`` by hash, raw text and parsed answer together.

        The upstream race serves the winner's text with only the URL line
        rewritten, so it needs the bytes the parse would throw away, and
        the path the bytes name. One request serves both. Issue #85.
        ``None`` is a miss, and :exc:`CacheFault` no answer.
        """
        raw = await self._get_narinfo_raw(hash_part)
        if raw is None:
            return None
        info = parse_narinfo(raw, expected_path=None, store_dir=self.store_dir, whence=f"{hash_part}.narinfo")
        if info is None:
            return None
        return raw, info

    def _record_result(self, success: bool) -> None:
        self._recent_results.append(success)

    # ── Writes ──────────────────────────────────────────────────────

    @property
    def writable(self) -> bool:
        """Whether the store takes writes. Configuration decides it: a client's substituter never writes."""
        return False

    async def _load_secret_key(self) -> None:
        if self.secret_key_file is not None and self._secret_key is None:
            self._secret_key = await anyio.to_thread.run_sync(SecretKey.from_file, self.secret_key_file)

    def _refuse_writes(self) -> None:
        if not self.writable:
            raise CacheFault(f"{self.store_id} takes no writes", status=403)

    async def _put_nar(self, name: str, source: Source, *, size: int, compression: NarCompression) -> FileDigest:
        """Put the NAR that *source* gives, of *size* bytes, compressed with *compression*, as file *name*."""
        del source, size, compression
        raise CacheFault(f"{self.store_id} cannot write {name}", status=403)

    async def _put_file(self, name: str, data: bytes, *, content_type: str) -> None:
        """Put *data* as file *name*, whole or not at all."""
        del data, content_type
        raise CacheFault(f"{self.store_id} cannot write {name}", status=403)

    async def _delete_file(self, name: str) -> bool:
        """Delete file *name*; a file that is gone is no error. ``False``: an earlier request can still arrive."""
        raise CacheFault(f"{self.store_id} cannot delete {name}", status=403)

    async def _has_file(self, name: str) -> bool:
        """Whether the cache has file *name* now; :exc:`CacheFault` when it cannot say."""
        return await self._get_file(name) is not None

    async def holds(self, path: StorePath) -> bool:
        """Whether the cache has *path*'s narinfo now, asked of the cache and not of the narinfo cache."""
        return await self._has_file(f"{path.hash_part()}.narinfo")

    async def upload(self, local: Store, path: StorePath) -> Uploaded:
        """Put *path* of *local* into the cache, NAR first and narinfo last, unless the cache holds it.

        :attr:`UPLOADED` comes from the narinfo write's own answer, :attr:`PRESENT` from :meth:`holds`. Its references are the
        caller's to upload first. Raises :exc:`CacheFault` when the cache refuses.
        """
        if await self.holds(path):
            log.debug("binary_cache_upload_present", store_id=self.store_id, path=str(path))
            return Uploaded.PRESENT
        staged = await self.stage(local, path)
        try:
            await self.publish(staged)
        finally:
            with anyio.CancelScope(shield=True):
                await self.discard(staged)
        return Uploaded.UPLOADED

    async def stage(self, local: Store, path: StorePath) -> StagedNar:
        """Sign *path* of *local* and put its NAR in the cache; no client sees it until :meth:`publish`.

        Raises :exc:`PathGone` when *local* no longer holds it, :exc:`CacheFault` when the cache refuses.
        """
        self._refuse_writes()
        # An upload reads a GC candidate: marking it would make it fresh again.
        with unmarked():
            info = await local.query_path_info(path)
        if info is None:
            raise PathGone(f"{path} is not valid in {local.store_id}")
        sign = self.vouched is None or await self.vouched(info.path)
        async with contextlib.aclosing(Pieces(local.read_nar(info.path, info.info.nar_size))) as nar:
            return await self.stage_nar(info, nar, sign=sign)

    async def stage_nar(self, info: ValidPathInfo, nar: Source, *, sign: bool = True) -> StagedNar:
        """Sign *info*, unless *sign* is false, and put the NAR that *nar* gives in the cache; no client sees it until
        :meth:`publish`.

        NIX-DEFECT (#23): ``BinaryCacheStore::addToStore`` (``binary-cache-store.cc:320``) does not compare the NAR it
        read with the NAR hash and size of the path info: the check is commented out, with a FIXME. Nix then
        publishes a narinfo whose hash its own NAR fails. pynixd hashes what it reads and raises :exc:`BackendError`
        before the NAR object commits (:class:`_NarCheck`). Lillecarl/nix#447.
        """
        self._refuse_writes()
        info = self.sign(info) if sign else info
        checked = _NarCheck(nar, info, self.store_id)
        staged = await self._stage(info, checked)
        if not checked.checked:
            await self.discard(staged)
            raise RuntimeError(f"{self.store_id} staged {info.path} without reading its whole NAR")
        return staged

    def sign(self, info: ValidPathInfo) -> ValidPathInfo:
        """*info* with the cache's signature added, when it has a key."""
        key = self._secret_key
        if key is None:
            return info
        signature = Signature(sign_path_info(key, info))
        return ValidPathInfo(path=info.path, info=info.info.model_copy(update={"sigs": {*info.info.sigs, signature}}))

    def nar_object(self, info: ValidPathInfo) -> str:
        """The key of *info*'s NAR object, compressed as the cache compresses: ``nar/<NAR hash>.nar`` and the extension."""
        return nar_object(info, self.compression)

    async def put_nar(self, url: str, source: Source, *, size: int) -> StoredFile:
        """Put the NAR of *size* bytes that *source* gives as file *url*, unchecked: a :class:`BucketContent` checks it."""
        self._refuse_writes()
        digest = await self._put_nar(url, source, size=size, compression=self.compression)
        return StoredFile(file_hash=digest.nix32, file_size=digest.size)

    async def publish_narinfo(self, info: ValidPathInfo, nar: BucketNar) -> None:
        """Put *info*'s narinfo, which names object *nar*. *info* carries the cache's signature already."""
        if nar.file_hash is None or nar.file_size is None:
            raise CacheFault(f"{self.store_id} has no file for {info.path}")
        text = narinfo_text(
            info, url=nar.url, compression=nar.compression, file_hash=nar.file_hash, file_size=nar.file_size
        )
        await self._put_file(f"{info.path.hash_part()}.narinfo", text.encode(), content_type=NARINFO_TYPE)

    async def has_file(self, name: str) -> bool:
        """Whether the cache has file *name* now; :exc:`CacheFault` when it cannot say."""
        return await self._has_file(name)

    async def read_file(self, name: str) -> str | None:
        """The text of file *name*; ``None`` when the cache answers it has none, :exc:`CacheFault` when it cannot say."""
        return await self._get_file(name)

    async def put_file(self, name: str, text: str) -> None:
        """Put *text* as file *name* of a writable cache."""
        self._refuse_writes()
        await self._put_file(name, text.encode(), content_type=TEXT_TYPE)

    def listing(self) -> AsyncGenerator[Listed]:
        """Every file of the cache, for a :class:`BucketMeter`. Raises :exc:`CacheFault`."""
        raise CacheFault(f"{self.store_id} cannot list its files", status=403)

    async def put_log(self, drv: str, log: bytes) -> None:
        """Put *drv*'s build log as ``log/<drv>``, uncompressed: Nix's ``log-compression`` defaults to none."""
        self._refuse_writes()
        await self._put_file(f"log/{drv}", log, content_type=LOG_TYPE)

    async def delete_file(self, name: str) -> bool:
        """Delete file *name* of a writable cache; a file that is gone is no error. ``False``: an earlier request can still
        arrive."""
        self._refuse_writes()
        return await self._delete_file(name)

    async def _stage(self, info: ValidPathInfo, nar: Source) -> StagedNar:
        """Put the NAR of *info* that *nar* gives, as ``nar/<NAR hash>.nar`` and the extension."""
        url = nar_object(info, self.compression)
        digest = await self._put_nar(url, nar, size=info.info.nar_size, compression=self.compression)
        return StagedNar(info=info, url=url, compression=self.compression, digest=digest)

    async def publish(self, staged: StagedNar) -> None:
        """Put the narinfo of *staged*: the commit. Its references are the caller's to publish first."""
        info, digest = staged.info, staged.digest
        text = narinfo_text(
            info, url=staged.url, compression=staged.compression, file_hash=digest.nix32, file_size=digest.size
        )
        await self._put_file(f"{info.path.hash_part()}.narinfo", text.encode(), content_type=NARINFO_TYPE)
        self.add_path_info(info)
        log.info(
            "binary_cache_uploaded",
            store_id=self.store_id,
            path=str(info.path),
            nar_size=info.info.nar_size,
            size=digest.size,
        )

    async def discard(self, staged: StagedNar) -> None:
        """Let go of what *staged* holds on this side, published or not. A NAR object in the cache stays."""
        del staged

    def remember_copied(self, infos: Iterable[ValidPathInfo]) -> None:
        """:meth:`publish` keeps the path info it wrote, with the cache's signature: a copy's info has none."""
        del infos


def parse_cache_info(text: str, priority: float, store_dir: str) -> dict[str, str]:
    """``nix-cache-info`` as a dict, with Nix's defaults for the keys it lacks."""
    result: dict[str, str] = {}
    for line in text.splitlines():
        if ":" not in line:
            continue
        key, _, value = line.partition(":")
        result[key.strip()] = value.strip()
    return default_cache_info(priority, store_dir) | result


def default_cache_info(priority: float, store_dir: str) -> dict[str, str]:
    return {"WantMassQuery": "0", "Priority": str(int(priority)), "StoreDir": store_dir}


class CacheWrites(BinaryCacheStore, WritableStore):
    """A binary cache that takes writes: Nix's :class:`BinaryCacheStore` writes. Each transport's writable class takes this."""

    async def add_to_store(
        self, info: ValidPathInfo, source: Source, *, repair: bool = False, dont_check_sigs: bool = False
    ) -> None:
        """Nix's ``BinaryCacheStore::addToStore`` (``binary-cache-store.cc:311``): a path the cache holds stays, unless
        *repair*. A cache checks no signature, so *dont_check_sigs* changes nothing."""
        del dont_check_sigs
        if not repair and await self.holds(info.path):
            return
        staged = await self.stage_nar(info, source)
        try:
            await self.publish(staged)
        finally:
            with anyio.CancelScope(shield=True):
                await self.discard(staged)

    async def add_text_to_store(
        self, name: str, text: bytes, references: AbstractSet[str], *, root: Root | None = None
    ) -> str:
        """``Store::addTextToStore`` over :meth:`add_to_store`: the text's NAR, as ``BinaryCacheStore::addToStoreFromDump``
        frames a flat dump (``binary-cache-store.cc:486``). A cache knows no temporary root."""
        del root
        info, nar = text_path(name, text, references, self.store_dir)

        async def body() -> AsyncIterator[bytes]:
            yield nar

        async with Pieces(body()) as source:
            await self.add_to_store(info, source)
        return str(info.path)

    async def register_drv_output(
        self, realisation: Realisation, drv_path: StorePath, *, check_sigs: bool = True
    ) -> None:
        """``BinaryCacheStore::registerDrvOutput``, in both layouts :meth:`find_realisation` reads.

        Nix 2.34 writes ``realisations/<drvOutput>.doi`` (``binary-cache-store.cc:554``), 2.35
        ``build-trace-v2/<drv>/<output>.doi`` (``binary-cache-store.cc:705``), and each reads only its own. pynixd writes
        both, so a client of either version finds the realisation. No cache checks a signature.
        """
        del check_sigs
        self._refuse_writes()
        if realisation.out_path is None:
            raise ValueError(f"realisation {realisation.id} has no output path")
        # nlohmann's `dump()`: keys sorted, no spaces, the signatures as a sorted set.
        unkeyed = {
            "outPath": PurePosixPath(str(realisation.out_path)).name,
            "signatures": sorted({str(signature) for signature in realisation.signatures}),
        }
        keyed = {"dependentRealisations": {}, "id": str(realisation.id), **unkeyed}
        for name, value in (
            (f"realisations/{realisation.id}.doi", keyed),
            (f"build-trace-v2/{drv_path.name}/{realisation.id.output_name}.doi", unkeyed),
        ):
            await self._put_file(
                name, json.dumps(value, separators=(",", ":")).encode(), content_type="application/json"
            )


class _Codec(Protocol):
    def read(self, size: int = -1, /) -> bytes: ...

    def close(self) -> None: ...


def open_codec(compression: str, raw: io.BufferedReader) -> _Codec:
    """A blocking reader of the NAR inside *raw*, compressed with *compression*.

    A stream that ends early is an error with every algorithm (``truncatedInputIsRejected``, ``compression.cc`` of Nix's
    tests), and an empty one has no bytes (``emptyInputDecompressesToEmpty``).
    """
    match compression:
        case "none":
            return raw
        case "bzip2":
            return _EmptyIsEmpty(raw, bz2.BZ2File)
        case "gzip":
            return _EmptyIsEmpty(raw, lambda r: gzip.GzipFile(fileobj=r))
        case "xz":
            return _EmptyIsEmpty(raw, lzma.LZMAFile)
        case "lzma":
            return _EmptyIsEmpty(raw, lambda r: lzma.LZMAFile(r, format=lzma.FORMAT_ALONE))
        case "zstd":
            # Nix writes independent frames (`ZstdMultiFrameCompressionSink`), which `ZstdFile` reads in turn. Not
            # zstandard's `stream_reader`: it answers a stream cut inside a frame with the bytes it decoded, and no error.
            return _EmptyIsEmpty(raw, stdlib_zstd.ZstdFile)
        case "br":
            return _EmptyIsEmpty(raw, _BrotliReader)
        case "lz4":
            return _EmptyIsEmpty(raw, lz4.frame.LZ4FrameFile)
        case _:
            # libarchive decodes these for Nix (`ArchiveDecompressionSource`); pynixd has no reader for them.
            raise CacheFault(f"pynixd cannot decompress a NAR compressed with '{compression}'")


class _EmptyIsEmpty:
    """A codec opened at the first read, which answers a stream with no bytes at all with no bytes.

    Nix reads an empty stream as an empty one with every algorithm: libarchive's ``archive_read_support_format_empty``,
    and ``BrotliDecompressionSink::finish`` (``compression.cc:254``). Python's codecs raise :exc:`EOFError` for it. The first
    read decides, so :func:`open_codec` reads nothing on the event loop.
    """

    def __init__(self, raw: io.BufferedReader, open_: Callable[[io.BufferedReader], _Codec]) -> None:
        self._raw = raw
        self._open = open_
        self._codec: _Codec | None = None

    def read(self, size: int = -1, /) -> bytes:
        if self._codec is None:
            self._codec = self._open(self._raw) if self._raw.peek(1) else self._raw
        return self._codec.read(size)

    def close(self) -> None:
        """The codec, and *raw* after it: :class:`BZ2File`, :class:`GzipFile`, :class:`LZMAFile`, :class:`ZstdFile` and :class:`LZ4FrameFile` leave
        open a file they did not open."""
        try:
            if self._codec is not None:
                self._codec.close()
        finally:
            self._raw.close()


class _BrotliReader:
    """``BrotliDecompressionSink``, pulled as the other codecs are: about *size* bytes for each :meth:`read`."""

    def __init__(self, raw: io.BufferedReader) -> None:
        self._raw = raw
        self._brotli = brotli.Decompressor()
        self._held = bytearray()
        """Output past what :meth:`read` asked for: :obj:`output_buffer_limit` is a floor, and measured 2 MiB on a 1 MiB limit."""

    def read(self, size: int = -1, /) -> bytes:
        while (size < 0 or len(self._held) < size) and not self._brotli.is_finished():
            data = self._raw.read(NAR_PIECE) if self._brotli.can_accept_more_data() else b""
            piece = self._brotli.process(data, output_buffer_limit=NAR_PIECE)
            # Input at its end and no output held back: the stream stops short of its last block.
            if not data and not piece and not self._brotli.is_finished():
                raise EOFError("the Brotli stream ended before its end")
            self._held += piece
        end = len(self._held) if size < 0 else size
        out = bytes(self._held[:end])
        del self._held[:end]
        return out

    def close(self) -> None:
        self._raw.close()


_DAMAGED: Final = (lzma.LZMAError, stdlib_zstd.ZstdError, brotli.error, gzip.BadGzipFile, EOFError)
"""What a codec raises for bytes that do not decode, or that end early. Not bz2's or lz4's: they raise :exc:`OSError` and
:exc:`RuntimeError`, which also mean a read that failed."""


async def pull(codec: _Codec) -> AsyncGenerator[bytes]:
    """Each piece of *codec*, read on a worker thread, and close it after.

    **The codec pulls, as Nix's does** (``Source::drainInto``, 8 KiB): each
    :meth:`read` returns at most :data:`NAR_PIECE`, whatever the ratio. Pushed a chunk at
    a time, 10 KB of xz came out as one 64 MiB string. The codecs release the
    GIL: four xz streams on four threads ran 3.8x faster than in turn
    (dynhetz, 2026-10-30).
    """
    place = own_thread()
    try:
        while piece := await anyio.to_thread.run_sync(codec.read, NAR_PIECE, limiter=place):
            yield piece
    except _DAMAGED as ex:
        raise BucketObjectDamaged(str(ex)) from ex
    finally:
        codec.close()


READ_AHEAD: Final = 2
"""The pieces a :func:`read_ahead` task holds ready. Depth 1, 2 and 4 took the same time (723 MiB, zstd: 0.68-0.74 s)."""

_STOP_SECONDS: Final = 30
"""How long a reader waits for its :func:`read_ahead` task to stop. A cancel reaches a codec that waits on its socket."""


@dataclass(frozen=True, slots=True)
class _Failed:
    error: Exception


async def read_ahead(
    pieces: AsyncGenerator[bytes], background: Background, depth: int = READ_AHEAD
) -> AsyncGenerator[bytes]:
    """*pieces*, pulled up to *depth* ahead of the reader by a task of *background*, which closes them.

    For a codec's :func:`pull`: the next piece decodes on a worker thread while the
    reader unpacks this one. A cache NAR of 723 MiB unpacked in 0.7 s, not
    1.2-1.6 s, with zstd; 3.4-3.9 s, not 4.2 s, with xz (nixidae/nixidae#1942).
    An uncompressed stream has nothing to overlap: a queue made it 8-10%
    slower. The task is *background*'s, not a group in this generator: a
    group must not stay open across a ``yield``. An error of *pieces* reaches
    the reader as itself. Outside its owner's ``async with``, *background*
    takes no task, and the reader pulls *pieces* itself.
    """
    if not background.open:
        async with contextlib.aclosing(pieces):
            async for piece in pieces:
                yield piece
        return
    send, receive = anyio.create_memory_object_stream[bytes | _Failed](depth)
    ended = anyio.Event()
    whole = False

    async def produce() -> None:
        nonlocal whole
        try:
            with send:
                try:
                    async with contextlib.aclosing(pieces):
                        async for piece in pieces:
                            try:
                                await send.send(piece)
                            except anyio.BrokenResourceError:
                                return
                    whole = True
                except Exception as error:  # noqa: BLE001 -- the reader raises it, as from `pieces` itself
                    with contextlib.suppress(anyio.BrokenResourceError):
                        await send.send(_Failed(error))
        finally:
            ended.set()

    scope = background.spawn(produce, name="read_ahead")
    try:
        with receive:
            async for item in receive:
                if isinstance(item, _Failed):
                    raise item.error
                yield item
        if not whole:
            raise RuntimeError(f"{background.owner} closed before its NAR stream ended")
    finally:
        scope.cancel()
        with anyio.move_on_after(_STOP_SECONDS, shield=True):
            await ended.wait()


def parse_narinfo(
    text: str, expected_path: StorePath | None, store_dir: str | None = None, whence: str = "narinfo"
) -> NarInfo | None:
    """*text* as a narinfo of the store at *store_dir*, pynixd's own when ``None``, or ``None`` with a warning for one
    Nix refuses (:func:`parse_nar_info`). *whence* names the file in the warning.

    NIX-DEVIATION (#27): Nix raises on a corrupt narinfo (``nar-info.cc:22``), and the substitution of that path
    fails. pynixd answers the path as absent from this cache, so the next substituter may still have it. Measure
    how often a cache serves a corrupt narinfo before reversing it.
    """
    try:
        parsed = parse_nar_info(text, store_dir or default_store_dir(), whence)
    except ValueError as error:
        log.warning("narinfo_corrupt", whence=whence, error=str(error))
        return None
    if expected_path is not None and parsed.path != expected_path:
        return None
    return NarInfo(
        path=parsed.path,
        url=parsed.url,
        compression=parsed.compression,
        file_hash="" if parsed.file_hash is None else f"{parsed.file_hash[0]}:{nix32_encode(parsed.file_hash[1])}",
        file_size=parsed.file_size,
        valid_path_info=parsed.path_info(),
    )
