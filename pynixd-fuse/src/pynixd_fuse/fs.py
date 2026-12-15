"""A read-only `/nix/store` over a `Source`, the way Nix substitutes: a path appears on lookup by its base name.

A path is visible only when a trusted key signs its narinfo, as Nix substitutes only such a path. The listing gives
names, types, sizes and the executable bit before any NAR arrives. A symlink's target and a file's contents come from
the NAR once its hash checks, never from the unsigned listing, and never from a cached file not checked by this view.

The store directory itself lists nothing: no binary cache can list its paths.
"""

from __future__ import annotations

import bisect
import contextlib
import errno
import itertools
import os
import stat
import tempfile
from dataclasses import dataclass
from typing import TYPE_CHECKING, Final, Self

import anyio
import pyfuse3
import structlog

from nix_daemon_protocol.store_path import check_base
from pynixd_store.nar_parse import MAX_NAME
from pynixd_store.signing import check_signatures

from .mount import Operations
from .nar_cache import CACHE_BYTES, PART_PREFIX, SUFFIX, Gone, Identity, NarCache, OpenFiles, cache_key, pread
from .negative import Misses
from .retry import NIX_RETRY, Retry, SingleFlight, retrying
from .source import SourceFault
from .tree import ROOT, Kind, ListingError, Node, parse_listing
from .verify import NarRefused, Verifier

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Mapping, Sequence
    from pathlib import Path
    from types import TracebackType

    from anyio.abc import TaskGroup

    from pynixd_store.nar_info import NarInfo
    from pynixd_store.signing import PublicKey

    from .source import Source

_log = structlog.get_logger()

ENTRY_TIMEOUT: Final = 86400.0
"""Seconds the kernel keeps an entry and its attributes. A store path never changes."""

MTIME_NS: Final = 1_000_000_000
"""Nix sets every store file's mtime to 1 (`canonicaliseTimestampAndPermissions`, `posix-fs-canonicalise.cc:29`).
It keeps the atime, and the ctime is when the store wrote the file: no NAR holds either, so the view gives 1 to all
three."""

HASH_LENGTH: Final = 32

PREFETCH_LIMIT: Final = 4
"""Downloads a view starts on its own at once. A read never waits for this limit."""


def trusted(info: NarInfo, keys: Mapping[str, PublicKey], store_dir: str) -> bool:
    """Whether a key of *keys* signs *info*, or *info* is content-addressed: what Nix requires to substitute."""
    return check_signatures(info.path_info(), keys, store_dir) > 0


def attributes(inode: int, node: Node) -> pyfuse3.EntryAttributes:
    """What a store path Nix wrote shows. A NAR holds only the type, the executable bit, a file's size and a
    symlink's target; the rest is Nix's canonical value. Owner root, as a multi-user store's. A link count of 1:
    hard links are the store's optimisation, not the NAR's, and 1 on a directory tells `find` it cannot count
    subdirectories."""
    attrs = pyfuse3.EntryAttributes()
    attrs.st_ino = pyfuse3.InodeT(inode)
    attrs.st_uid = attrs.st_gid = 0
    attrs.st_nlink = 1
    attrs.st_size = node.size
    attrs.st_blksize = 4096
    attrs.st_blocks = (node.size + 511) // 512
    attrs.st_atime_ns = attrs.st_mtime_ns = attrs.st_ctime_ns = MTIME_NS
    attrs.entry_timeout = attrs.attr_timeout = ENTRY_TIMEOUT
    match node.kind:
        case Kind.DIRECTORY:
            attrs.st_mode = stat.S_IFDIR | 0o555
        case Kind.REGULAR:
            attrs.st_mode = stat.S_IFREG | (0o555 if node.executable else 0o444)
        case Kind.SYMLINK:
            attrs.st_mode = stat.S_IFLNK | 0o777
    return attrs


STORE_DIR_NODE: Final = Node(Kind.DIRECTORY)


@dataclass(frozen=True, slots=True)
class _Path:
    base: int
    """The inode of the path's root node; node *i* has inode `base + i`."""
    info: NarInfo
    nodes: tuple[Node, ...]
    parents: tuple[int, ...]
    """The index of each node's directory: `NO_PARENT` for the root, whose directory is the store directory."""

    def parent_inode(self, index: int) -> int:
        parent = self.parents[index]
        return pyfuse3.ROOT_INODE if parent == NO_PARENT else self.base + parent


NO_PARENT: Final = -1


def parents(nodes: tuple[Node, ...]) -> tuple[int, ...]:
    found = [NO_PARENT] * len(nodes)
    for index, node in enumerate(nodes):
        for child in node.children.values():
            found[child] = index
    return tuple(found)


def _read_listing(listing: bytes) -> tuple[tuple[Node, ...], tuple[int, ...]]:
    """Blocking: about 3 µs a node, so 10 ms for python3's 3,700 files."""
    nodes = parse_listing(listing)
    return nodes, parents(nodes)


def _not_found() -> pyfuse3.FUSEError:
    return pyfuse3.FUSEError(errno.ENOENT)


def absent(timeout: float) -> pyfuse3.EntryAttributes:
    """A negative entry: the kernel answers ENOENT for the name for *timeout* seconds without asking again."""
    attrs = pyfuse3.EntryAttributes()
    attrs.st_ino = pyfuse3.InodeT(0)
    attrs.entry_timeout = timeout
    return attrs


@dataclass(frozen=True, slots=True)
class _Nar:
    key: str
    identity: Identity
    """The file whose hash checked. Another file put in its place is not served."""
    nodes: tuple[Node, ...]
    """The NAR's own tree: the same shape as the listing's, with offsets and targets that the hash covers."""


@dataclass(frozen=True, slots=True)
class _Listing:
    """An open directory's entries, taken once at `opendir`. Each `readdir` resumes at an offset into them: walking
    the children up to it each time cost 431 ms for a directory of 50,000, against 76 ms."""

    inode: int
    parent: int
    nodes: tuple[Node, ...]
    entries: tuple[tuple[bytes, int], ...]
    base: int = 0


DOTS: Final = 2
DOT_NAMES: Final = (b".", b"..")

CHUNK: Final = 2**20


def _check_file(info: NarInfo, file: Path, listed: tuple[Node, ...]) -> tuple[Identity, tuple[Node, ...]]:
    """The identity and tree of *file*, a NAR on disk, once its hash checks. Blocking."""
    with file.open("rb") as nar:
        identity = Identity.of(nar.fileno())
        verifier = Verifier(info)
        while piece := nar.read(CHUNK):
            verifier.feed(piece)
        nodes = verifier.finish(listed)
        # The mtime orders the files for eviction at the next scan.
        os.utime(nar.fileno())
    return identity, nodes


def _install(part: Path, file: Path) -> None:
    part.chmod(0o444)
    part.replace(file)


def _discard(part: Path) -> None:
    with contextlib.suppress(FileNotFoundError):  # a scan of the same directory took it
        part.unlink()


class StoreFS(Operations):
    """*cache* holds the NARs by NAR hash, at most about *cache_bytes*, and keeps them for the next view.

    Enter it before the mount, and leave it after.
    """

    enable_parallel_dirops = True
    """Every path is a lookup in the store directory: without it, the kernel holds one lookup there while the
    cache answers another. Each handler is safe beside another in the same directory."""

    def __init__(
        self,
        source: Source,
        keys: Mapping[str, PublicKey],
        cache: Path,
        retry: Retry = NIX_RETRY,
        misses: Misses | None = None,
        *,
        cache_bytes: int = CACHE_BYTES,
        prefetch: bool = True,
    ) -> None:
        super().__init__()
        self._prefetch = prefetch
        self._prefetching = anyio.CapacityLimiter(PREFETCH_LIMIT)
        self._prefetched: set[int] = set()
        self._group: TaskGroup | None = None
        self._misses = Misses() if misses is None else misses
        self._source = source
        self._keys = keys
        self._disk = NarCache(cache, cache_bytes)
        self._files = OpenFiles()
        self._retry = retry
        self._nars: dict[str, _Nar] = {}
        self._refused: set[str] = set()
        """The paths whose source served a NAR that does not check, by base name: it outlives their inodes."""
        self._verifying = SingleFlight[str, _Nar]()
        self._by_name: dict[str, _Path] = {}
        self._bases: list[int] = []
        self._paths: list[_Path] = []
        self._lookups: dict[int, int] = {}
        """The kernel's lookup count of each path's inodes together, by base: the view forgets a path at zero."""
        self._next_inode = pyfuse3.ROOT_INODE + 1
        self._loading = SingleFlight[str, _Path | None]()
        self._listings: dict[int, _Listing] = {}
        self._handles = itertools.count(1)

    def _resolve(self, inode: int) -> tuple[_Path, Node]:
        at = bisect.bisect_right(self._bases, inode) - 1
        if at < 0:
            raise _not_found()
        path = self._paths[at]
        index = inode - path.base
        if index >= len(path.nodes):
            raise _not_found()
        return path, path.nodes[index]

    def _node(self, inode: int) -> Node:
        return STORE_DIR_NODE if inode == pyfuse3.ROOT_INODE else self._resolve(inode)[1]

    async def _load(self, base_name: str) -> _Path | None:
        """The path *base_name* names, `None` when the source has no such path. A fault is EIO, and the next lookup
        asks again."""
        loaded = self._by_name.get(base_name)
        if loaded is not None:
            return loaded
        return await self._loading.run(base_name, lambda: self._fetch(base_name))

    async def _ask[V](self, what: str, path: str, op: Callable[[], Awaitable[V]]) -> V:
        try:
            return await retrying(self._retry, op, what=what, path=path)
        except SourceFault as e:
            _log.warning("fuse_source_failed", what=what, path=path, transient=e.transient, error=str(e))
            raise pyfuse3.FUSEError(errno.EIO) from None

    async def _fetch(self, base_name: str) -> _Path | None:
        info = await self._ask("narinfo", base_name, lambda: self._source.nar_info(base_name[:HASH_LENGTH]))
        # `.name` is the whole base name; `base_name()` is only the part after the hash.
        if info is None or info.path.name != base_name:
            return None
        if not trusted(info, self._keys, self._source.store_dir):
            _log.warning("fuse_untrusted_narinfo", path=base_name)
            return None
        listing = await self._ask("listing", base_name, lambda: self._source.listing(info))
        if listing is None:
            _log.warning("fuse_no_listing", path=base_name)
            return None
        try:
            nodes, up = await anyio.to_thread.run_sync(_read_listing, listing)
        except ListingError as e:
            _log.warning("fuse_bad_listing", path=base_name, error=str(e))
            return None
        path = _Path(self._next_inode, info, nodes, up)
        self._next_inode += len(nodes)
        self._bases.append(path.base)
        self._paths.append(path)
        self._by_name[base_name] = path
        self._lookups[path.base] = 0
        return path

    def _drop(self, path: _Path) -> None:
        """Forget *path*: the kernel holds none of its inodes. A later lookup gives it new ones."""
        del self._lookups[path.base]
        at = bisect.bisect_left(self._bases, path.base)
        del self._bases[at], self._paths[at]
        if self._by_name.get(path.info.path.name) is path:
            del self._by_name[path.info.path.name]
        self._prefetched.discard(path.base)
        self._nars.pop(cache_key(path.info), None)

    async def __aenter__(self) -> Self:
        await self._disk.scan()
        group = anyio.create_task_group()
        await group.__aenter__()
        self._group = group
        return self

    async def __aexit__(
        self, kind: type[BaseException] | None, error: BaseException | None, trace: TracebackType | None
    ) -> None:
        group, self._group = self._group, None
        try:
            if group is not None:
                group.cancel_scope.cancel()
                await group.__aexit__(kind, error, trace)
        finally:
            self._files.close()

    def _start_prefetch(self, path: _Path) -> None:
        """Start the NAR download that an open of *path* would start.

        Not the references' narinfos and listings: over cache.nixos.org, looking them up slowed bash-interactive's
        first read from 61 to 81 ms, as it competes with the NAR the read waits for.
        """
        if not self._prefetch or path.base in self._prefetched:
            return
        if self._group is None:
            raise RuntimeError("StoreFS serves a mount only inside `async with`")
        self._prefetched.add(path.base)
        self._group.start_soon(self._contained, self._prefetch_nar, path)

    @staticmethod
    async def _contained(op: Callable[[_Path], Awaitable[None]], path: _Path) -> None:
        """Run *op* in the view's task group, where an exception would end every other task: log it instead."""
        try:
            await op(path)
        except Exception:
            _log.exception("fuse_prefetch_failed", path=path.info.path.name)

    async def _prefetch_nar(self, path: _Path) -> None:
        async with self._prefetching:
            # Only a download an open asks for evicts: a guess must not take a NAR that open files read.
            if cache_key(path.info) not in self._disk and not self._disk.fits(path.info.nar_size):
                return
            # `_nar` logs why it failed; an open asks again.
            with contextlib.suppress(pyfuse3.FUSEError):
                await self._nar(path)

    async def _nar(self, path: _Path) -> _Nar:
        """The path's verified NAR. A refused NAR is EIO for good; a failed download is EIO, and the next open
        downloads again."""
        key = cache_key(path.info)
        nar = self._nars.get(key)
        if nar is not None:
            self._disk.use(key)
            return nar
        if path.info.path.name in self._refused:
            raise pyfuse3.FUSEError(errno.EIO)
        return await self._verifying.run(key, lambda: self._verify(path, key))

    async def _verify(self, path: _Path, key: str) -> _Nar:
        nar = await self._reuse(path, key)
        if nar is None:
            nar = await self._fetch_nar(path, key)
        # A path the kernel forgot during the download keeps its NAR on disk, not its tree in memory.
        if path.base in self._lookups:
            self._nars[key] = nar
        return nar

    async def _reuse(self, path: _Path, key: str) -> _Nar | None:
        """The NAR from the cache's file, if one is there and its hash checks."""
        if key not in self._disk:
            return None
        try:
            identity, nodes = await anyio.to_thread.run_sync(_check_file, path.info, self._disk.file(key), path.nodes)
        except (NarRefused, OSError) as e:
            # A damaged copy says nothing of the source: download the NAR again.
            _log.warning("fuse_cache_file_bad", path=path.info.path.name, error=str(e))
            self._disk.discard(key)
            await anyio.to_thread.run_sync(self._disk.remove, [key])
            return None
        self._disk.use(key)
        return _Nar(key, identity, nodes)

    async def _fetch_nar(self, path: _Path, key: str) -> _Nar:
        size = path.info.nar_size
        await self._evict(self._disk.reserve(size, self._files.busy))
        try:
            # Each attempt starts over: a NAR's hash covers the whole stream, and no source resumes one.
            nar = await self._ask("nar", path.info.path.name, lambda: self._download(path, key))
        except BaseException:
            self._disk.release(size)
            raise
        await self._evict(self._disk.add(key, size, self._files.busy))
        return nar

    async def _evict(self, keys: list[str]) -> None:
        if not keys:
            return
        for key in keys:
            self._nars.pop(key, None)
            self._files.forget(key)
        await anyio.to_thread.run_sync(self._disk.remove, keys)

    async def _download(self, path: _Path, key: str) -> _Nar:
        directory = self._disk.directory
        try:
            fd, name = await anyio.to_thread.run_sync(
                lambda: tempfile.mkstemp(prefix=PART_PREFIX, suffix=SUFFIX, dir=directory)
            )
        except OSError as e:
            _log.warning("fuse_cache_unwritable", cache=str(directory), error=str(e))
            raise pyfuse3.FUSEError(errno.EIO) from None
        part = directory / name
        try:
            with os.fdopen(fd, "wb") as file:
                verifier = Verifier(path.info, file)
                async with contextlib.aclosing(self._source.nar(path.info)) as pieces:
                    async for piece in pieces:
                        await anyio.to_thread.run_sync(verifier.feed, piece)
                nodes = await anyio.to_thread.run_sync(verifier.finish, path.nodes)
                identity = Identity.of(file.fileno())
            await anyio.to_thread.run_sync(_install, part, self._disk.file(key))
        except NarRefused as e:
            await self._drop_part(part)
            self._refused.add(path.info.path.name)
            _log.warning("fuse_nar_refused", path=path.info.path.name, error=str(e))
            raise pyfuse3.FUSEError(errno.EIO) from None
        except OSError as e:
            # The source's own errors arrive as `SourceFault`: this is the cache's disk, full say.
            await self._drop_part(part)
            _log.warning("fuse_cache_unwritable", cache=str(directory), error=str(e))
            raise pyfuse3.FUSEError(errno.EIO) from None
        except BaseException:
            await self._drop_part(part)
            raise
        return _Nar(key, identity, nodes)

    @staticmethod
    async def _drop_part(part: Path) -> None:
        with anyio.CancelScope(shield=True):
            await anyio.to_thread.run_sync(_discard, part)

    async def _verified(self, inode: int) -> tuple[_Nar, Node]:
        path, _ = self._resolve(inode)
        nar = await self._nar(path)
        return nar, nar.nodes[inode - path.base]

    async def getattr(
        self, inode: pyfuse3.InodeT, ctx: pyfuse3.RequestContext | None = None
    ) -> pyfuse3.EntryAttributes:
        return attributes(inode, self._node(inode))

    async def lookup(
        self, parent_inode: pyfuse3.InodeT, name: pyfuse3.FileNameT, ctx: pyfuse3.RequestContext
    ) -> pyfuse3.EntryAttributes:
        if parent_inode == pyfuse3.ROOT_INODE:
            try:
                base_name = name.decode()
                check_base(base_name)
            except ValueError:
                return absent(ENTRY_TIMEOUT)
            if base_name in self._misses:
                return absent(self._misses.ttl)
            path = await self._load(base_name)
            # The kernel can forget a path while a lookup waits for it to load.
            while path is not None and path.base not in self._lookups:
                path = await self._load(base_name)
            if path is None:
                self._misses.add(base_name)
                return absent(self._misses.ttl)
            self._start_prefetch(path)
            self._lookups[path.base] += 1
            return attributes(path.base, path.nodes[ROOT])
        path, node = self._resolve(parent_inode)
        index = node.children.get(name)
        if index is None:
            return absent(ENTRY_TIMEOUT)
        self._lookups[path.base] += 1
        return attributes(path.base + index, path.nodes[index])

    async def forget(self, inode_list: Sequence[tuple[pyfuse3.InodeT, int]]) -> None:
        for inode, count in inode_list:
            try:
                path, _ = self._resolve(inode)
            except pyfuse3.FUSEError:
                # The store directory, or a path forgotten already.
                continue
            self._lookups[path.base] -= count
            if self._lookups[path.base] <= 0:
                self._drop(path)

    async def readlink(self, inode: pyfuse3.InodeT, ctx: pyfuse3.RequestContext) -> pyfuse3.FileNameT:
        _, node = await self._verified(inode)
        if node.kind is not Kind.SYMLINK:
            raise pyfuse3.FUSEError(errno.EINVAL)
        return pyfuse3.FileNameT(node.target)

    async def open(self, inode: pyfuse3.InodeT, flags: pyfuse3.FlagT, ctx: pyfuse3.RequestContext) -> pyfuse3.FileInfo:
        if flags & os.O_ACCMODE != os.O_RDONLY:
            raise pyfuse3.FUSEError(errno.EROFS)
        if self._node(inode).kind is not Kind.REGULAR:
            raise pyfuse3.FUSEError(errno.EISDIR)
        await self._verified(inode)
        return pyfuse3.FileInfo(fh=pyfuse3.FileHandleT(inode), keep_cache=True)

    async def read(self, fh: pyfuse3.FileHandleT, off: int, size: int) -> bytes:
        # A second try: eviction or a hand can take a NAR's file between the check and the read.
        for _ in range(2):
            nar, node = await self._verified(fh)
            if node.nar_offset is None:
                raise TypeError("a NAR's regular file has no offset")
            length = max(0, min(size, node.size - off))
            try:
                fd = await self._files.hold(nar.key, self._disk.file(nar.key), nar.identity)
            except Gone:
                _log.warning("fuse_cache_file_gone", key=nar.key)
                if self._nars.get(nar.key) is nar:
                    del self._nars[nar.key]
                self._disk.discard(nar.key)
                continue
            try:
                return await pread(fd, length, node.nar_offset + off)
            finally:
                self._files.release(nar.key)
        raise pyfuse3.FUSEError(errno.EIO)

    async def opendir(self, inode: pyfuse3.InodeT, ctx: pyfuse3.RequestContext) -> pyfuse3.FileHandleT:
        if inode == pyfuse3.ROOT_INODE:
            # The kernel answers `..` of the mount's root itself.
            listing = _Listing(inode, inode, (), ())
        else:
            path, node = self._resolve(inode)
            if node.kind is not Kind.DIRECTORY:
                raise pyfuse3.FUSEError(errno.ENOTDIR)
            index = inode - path.base
            listing = _Listing(inode, path.parent_inode(index), path.nodes, tuple(node.children.items()), path.base)
        fh = next(self._handles)
        self._listings[fh] = listing
        return pyfuse3.FileHandleT(fh)

    async def releasedir(self, fh: pyfuse3.FileHandleT) -> None:
        del self._listings[fh]

    async def readdir(self, fh: pyfuse3.FileHandleT, start_id: int, token: pyfuse3.ReaddirToken) -> None:
        """*start_id* is the offset the last entry sent carried: the number of entries the reader has."""
        listing = self._listings[fh]
        for offset in range(start_id, len(listing.entries) + DOTS):
            if offset < DOTS:
                name = DOT_NAMES[offset]
                inode = listing.inode if offset == 0 else listing.parent
                node = self._node(inode)
            else:
                name, index = listing.entries[offset - DOTS]
                inode, node = listing.base + index, listing.nodes[index]
            if not pyfuse3.readdir_reply(token, pyfuse3.FileNameT(name), attributes(inode, node), offset + 1):
                return
            # Each entry the reply takes is a lookup, but `.` and `..`: `fuse_direntplus_link` (`fs/fuse/readdir.c`)
            # returns before it counts those.
            if offset >= DOTS:
                self._lookups[listing.base] += 1

    async def statfs(self, ctx: pyfuse3.RequestContext) -> pyfuse3.StatvfsData:
        """A NAR holds no free space and no inode count: the view reports what it serves, and nothing free."""
        stats = pyfuse3.StatvfsData()
        stats.f_bsize = stats.f_frsize = 4096
        stats.f_blocks = stats.f_bfree = stats.f_bavail = 0
        stats.f_files = self._next_inode - 1
        stats.f_ffree = stats.f_favail = 0
        stats.f_namemax = MAX_NAME
        return stats

    async def listxattr(self, inode: pyfuse3.InodeT, ctx: pyfuse3.RequestContext) -> Sequence[pyfuse3.XAttrNameT]:
        self._node(inode)
        return []

    async def getxattr(self, inode: pyfuse3.InodeT, name: pyfuse3.XAttrNameT, ctx: pyfuse3.RequestContext) -> bytes:
        """A NAR holds no extended attributes: every name is absent, as on a store path Nix wrote."""
        self._node(inode)
        raise pyfuse3.FUSEError(errno.ENODATA)
