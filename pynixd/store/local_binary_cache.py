"""A binary cache in a directory: Nix's ``LocalBinaryCacheStore``, ``file://``.

``getFile`` reads ``<dir>/<name>``, and a missing file is a miss
(``local-binary-cache-store.cc``). With a :attr:`secret_key` the store also takes
writes: each file goes to a temporary file in its directory, then a rename
puts it in place, as ``upsertFile`` does (``local-binary-cache-store.cc:76``).
"""

from __future__ import annotations

import contextlib
import io
import os
import stat
import tempfile
from typing import TYPE_CHECKING, final

import anyio
import anyio.to_thread
import structlog

from pynixd_store.bucket_content import Listed
from pynixd_store.source import CHUNK

from ..exceptions import CacheFault, NarGone
from .binary_cache import (
    BinaryCacheStore,
    CacheWrites,
    default_cache_info,
    open_codec,
    parse_cache_info,
    pull,
    read_ahead,
)
from .s3_upload import FileDigest, cache_info_text, compressor

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Callable
    from pathlib import Path

    from pynixd_store.source import Source

    from ..config import LocalBinaryCacheSpec, NarCompression
    from .binary_cache import NarInfo
    from .s3_upload import _Compressor

log = structlog.get_logger(__name__)


class LocalBinaryCacheStore(BinaryCacheStore):
    """Store over a directory in Nix's binary cache layout; it writes when its spec names a :attr:`secret_key`."""

    def __new__(cls, spec: LocalBinaryCacheSpec) -> LocalBinaryCacheStore:
        """:class:`WritableLocalBinaryCacheStore` when the spec names a :attr:`secret_key`, as :class:`pathlib.Path`() gives a :class:`PosixPath`."""
        target: type[LocalBinaryCacheStore] = cls
        if cls is LocalBinaryCacheStore and spec.writable:
            target = WritableLocalBinaryCacheStore
        return object.__new__(target)

    def __init__(self, spec: LocalBinaryCacheSpec) -> None:
        super().__init__(spec)
        self.path: Path = spec.path
        self.secret_key_file = spec.secret_key
        self.compression = spec.compression
        self._cache_info_written = False

    @property
    def writable(self) -> bool:
        return self.secret_key_file is not None

    async def start(self, sync_paths: bool = True) -> None:
        if self._started:
            return
        try:
            text = await anyio.Path(self.path / "nix-cache-info").read_text()
        except FileNotFoundError:
            self._take_cache_info(default_cache_info(self.priority, self.store_dir))
        else:
            self._cache_info_written = True
            self._take_cache_info(parse_cache_info(text, self.priority, self.store_dir))
        await self._load_secret_key()
        self._started = True

    async def close(self) -> None:
        self._started = False

    def human_readable_uri(self) -> str:
        return f"file://{self.path}"

    def file(self, name: str) -> Path:
        """``<dir>/<name>``, as ``getFile`` joins them."""
        return self.path / name.lstrip("/")

    def stream_nar(self, narinfo: NarInfo) -> AsyncGenerator[bytes]:
        return self.stream_object(narinfo.url, narinfo.compression)

    async def stream_object(self, url: str, compression: str) -> AsyncGenerator[bytes]:
        nar = self.file(url)
        try:
            handle = await anyio.to_thread.run_sync(_open, nar)
        except FileNotFoundError as exc:
            raise NarGone(f"file '{url}' does not exist in binary cache") from exc
        pieces = pull(open_codec(compression, handle))
        if compression != "none":
            pieces = read_ahead(pieces, self._background)
        async with contextlib.aclosing(pieces):
            async for piece in pieces:
                yield piece

    async def _get_file(self, name: str) -> str | None:
        try:
            return await anyio.Path(self.file(name)).read_text()
        except FileNotFoundError:
            return None
        except OSError as ex:
            raise CacheFault(f"binary cache '{self.path}': {ex}") from ex

    async def _has_file(self, name: str) -> bool:
        try:
            await anyio.Path(self.file(name)).stat()
        except FileNotFoundError:
            return False
        except OSError as ex:
            raise CacheFault(f"binary cache '{self.path}': {ex}") from ex
        return True

    async def listing(self) -> AsyncGenerator[Listed]:
        for found in await self._io(_files_of, self.path):
            yield found

    async def _write_cache_info(self) -> None:
        """NIX-DEVIATION (#27): ``BinaryCacheStore::init`` (``binary-cache-store.cc:56``) writes ``nix-cache-info`` when it
        opens a cache that has none, and ``LocalBinaryCacheStore::init`` (``local-binary-cache-store.cc:123``) creates
        its directories. pynixd writes the file before the first write instead: a cache that pynixd only reads
        stays untouched, a read-only one too. Reverse it if a client needs ``nix-cache-info`` before any path is in.
        """
        if self._cache_info_written:
            return
        target = self.file("nix-cache-info")
        if not await self._has_file("nix-cache-info"):
            await self._io(_write_whole, target, cache_info_text(self.store_dir).encode())
            log.info("binary_cache_info_written", store_id=self.store_id, path=str(target))
        self._cache_info_written = True

    async def _put_file(self, name: str, data: bytes, *, content_type: str) -> None:
        del content_type
        await self._write_cache_info()
        await self._io(_write_whole, self.file(name), data)

    async def _delete_file(self, name: str) -> bool:
        await self._io(self.file(name).unlink, True)
        return True

    async def _put_nar(self, name: str, source: Source, *, size: int, compression: NarCompression) -> FileDigest:
        del size
        await self._write_cache_info()
        out = await self._io(_Pending, self.file(name), compressor(compression))
        try:
            while data := await source.read(CHUNK):
                await self._io(out.write, data)
            await self._io(out.commit)
        finally:
            with anyio.CancelScope(shield=True):
                await anyio.to_thread.run_sync(out.drop)
        return out.digest

    async def _io[*Args, T](self, fn: Callable[[*Args], T], *args: *Args) -> T:
        """*fn* on a worker thread; an :exc:`OSError` becomes the :exc:`CacheFault` a write raises."""
        try:
            return await anyio.to_thread.run_sync(fn, *args)
        except OSError as ex:
            raise CacheFault(f"binary cache '{self.path}': {ex}") from ex


def _files_of(directory: Path) -> list[Listed]:
    """Each file under *directory*; one that goes meanwhile is left out."""
    found: list[Listed] = []
    for path in directory.rglob("*"):
        with contextlib.suppress(FileNotFoundError):
            info = path.lstat()
            if stat.S_ISREG(info.st_mode):
                found.append(Listed(str(path.relative_to(directory)), info.st_size, info.st_mtime))
    return found


class _Pending:
    """A file in the making next to *target*: compressed, counted, and renamed into place by :meth:`commit`."""

    def __init__(self, target: Path, compress: _Compressor) -> None:
        target.parent.mkdir(parents=True, exist_ok=True)
        fd, name = tempfile.mkstemp(dir=target.parent, prefix=f".{target.name}.tmp.")
        self._handle = os.fdopen(fd, "wb")
        self._temp = name
        self._target = target
        self._compress = compress
        self.digest = FileDigest()

    def _out(self, data: bytes) -> None:
        if data:
            self._handle.write(data)
            self.digest.update(data)

    def write(self, data: bytes) -> None:
        self._out(self._compress.compress(data))

    def commit(self) -> None:
        self._out(self._compress.flush())
        self._handle.close()
        os.chmod(self._temp, 0o644)  # noqa: PTH101 -- the temporary file has a path name only
        os.replace(self._temp, self._target)  # noqa: PTH105 -- as above

    def drop(self) -> None:
        """Remove the temporary file, unless :meth:`commit` renamed it."""
        self._handle.close()
        with contextlib.suppress(FileNotFoundError):  # renamed by `commit`
            os.unlink(self._temp)  # noqa: PTH108 -- as above


def _write_whole(target: Path, data: bytes) -> None:
    out = _Pending(target, compressor("none"))
    try:
        out.write(data)
        out.commit()
    finally:
        out.drop()


def _open(path: Path) -> io.BufferedReader:
    return io.BufferedReader(io.FileIO(path, "r"))


@final
class WritableLocalBinaryCacheStore(LocalBinaryCacheStore, CacheWrites):
    """:class:`LocalBinaryCacheStore` that takes writes: the spec names a :attr:`secret_key`."""
