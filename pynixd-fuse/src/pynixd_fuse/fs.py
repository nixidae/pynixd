"""A read-only `/nix/store` over a `Source`, the way Nix substitutes: a path appears on lookup by its base name.

A path is visible only when a trusted key signs its narinfo, as Nix substitutes only such a path. The listing gives
names, types, sizes and the executable bit before any NAR arrives. A symlink's target and a file's contents come from
the NAR once its hash checks, never from the unsigned listing.

The store directory itself lists nothing: no binary cache can list its paths.
"""

from __future__ import annotations

import bisect
import errno
import itertools
import stat
from dataclasses import dataclass
from typing import TYPE_CHECKING, Final

import anyio
import pyfuse3
import structlog

from nix_daemon_protocol.store_path import check_base
from pynixd_store.signing import check_signatures

from .mount import Operations
from .tree import ROOT, Kind, ListingError, Node, parse_listing

if TYPE_CHECKING:
    from collections.abc import Mapping

    from pynixd_store.nar_info import NarInfo
    from pynixd_store.signing import PublicKey

    from .source import Source

_log = structlog.get_logger()

ENTRY_TIMEOUT: Final = 86400.0
"""Seconds the kernel keeps an entry and its attributes. A store path never changes."""

MTIME_NS: Final = 1_000_000_000
"""Nix sets every store file's mtime to 1 (`canonicaliseTimestampAndPermissions`)."""

HASH_LENGTH: Final = 32


def trusted(info: NarInfo, keys: Mapping[str, PublicKey], store_dir: str) -> bool:
    """Whether a key of *keys* signs *info*, or *info* is content-addressed: what Nix requires to substitute."""
    return check_signatures(info.path_info(), keys, store_dir) > 0


def attributes(inode: int, node: Node) -> pyfuse3.EntryAttributes:
    attrs = pyfuse3.EntryAttributes()
    attrs.st_ino = pyfuse3.InodeT(inode)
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


def _not_found() -> pyfuse3.FUSEError:
    return pyfuse3.FUSEError(errno.ENOENT)


class StoreFS(Operations):
    def __init__(self, source: Source, keys: Mapping[str, PublicKey]) -> None:
        super().__init__()
        self._source = source
        self._keys = keys
        self._by_name: dict[str, _Path] = {}
        self._bases: list[int] = []
        self._paths: list[_Path] = []
        self._next_inode = pyfuse3.ROOT_INODE + 1
        self._loading: dict[str, anyio.Lock] = {}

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
        loaded = self._by_name.get(base_name)
        if loaded is not None:
            return loaded
        lock = self._loading.setdefault(base_name, anyio.Lock())
        async with lock:
            loaded = self._by_name.get(base_name)
            if loaded is None:
                loaded = await self._fetch(base_name)
            if loaded is not None:
                self._by_name[base_name] = loaded
        self._loading.pop(base_name, None)
        return loaded

    async def _fetch(self, base_name: str) -> _Path | None:
        info = await self._source.nar_info(base_name[:HASH_LENGTH])
        # `.name` is the whole base name; `base_name()` is only the part after the hash.
        if info is None or info.path.name != base_name:
            return None
        if not trusted(info, self._keys, self._source.store_dir):
            _log.warning("fuse_untrusted_narinfo", path=base_name)
            return None
        listing = await self._source.listing(info)
        if listing is None:
            _log.warning("fuse_no_listing", path=base_name)
            return None
        try:
            nodes = parse_listing(listing)
        except ListingError as e:
            _log.warning("fuse_bad_listing", path=base_name, error=str(e))
            return None
        path = _Path(self._next_inode, info, nodes)
        self._next_inode += len(nodes)
        self._bases.append(path.base)
        self._paths.append(path)
        return path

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
                raise _not_found() from None
            path = await self._load(base_name)
            if path is None:
                raise _not_found()
            return attributes(path.base, path.nodes[ROOT])
        path, node = self._resolve(parent_inode)
        index = node.children.get(name)
        if index is None:
            raise _not_found()
        return attributes(path.base + index, path.nodes[index])

    async def opendir(self, inode: pyfuse3.InodeT, ctx: pyfuse3.RequestContext) -> pyfuse3.FileHandleT:
        if self._node(inode).kind is not Kind.DIRECTORY:
            raise pyfuse3.FUSEError(errno.ENOTDIR)
        return pyfuse3.FileHandleT(inode)

    async def readdir(self, fh: pyfuse3.FileHandleT, start_id: int, token: pyfuse3.ReaddirToken) -> None:
        if fh == pyfuse3.ROOT_INODE:
            return
        path, node = self._resolve(fh)
        entries = itertools.islice(node.children.items(), start_id, None)
        for offset, (name, index) in enumerate(entries, start_id + 1):
            if not pyfuse3.readdir_reply(token, name, attributes(path.base + index, path.nodes[index]), offset):
                return
