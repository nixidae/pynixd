"""A dump added as a NAR, for a store whose content keeps no files (``LocalStore::addToStoreFromDump``, ``local-store.cc:1151``).

The dump is spooled and hashed as it comes, in memory up to ``nar-buffer-size``. A flat or text dump is one file, so
its NAR is the dump inside a regular file's framing; a NAR dump is its own NAR. The NAR then goes through
:meth:`StoreEngine.add_to_store`, which checks it as any added NAR. A scan keeps the references whose hash part the dump
names: the framing holds no run of nix32 characters, so the dump scans as its NAR does.
"""

from __future__ import annotations

import hashlib
import tempfile
from typing import IO, TYPE_CHECKING, Final

import anyio.to_thread

from nix_daemon_protocol.content_address import ContentAddress as WireContentAddress
from nix_daemon_protocol.nar_hash import NARHash
from nix_daemon_protocol.path_info import UnkeyedValidPathInfo
from nix_daemon_protocol.store_path import StorePath
from nix_daemon_protocol.valid_path_info import ValidPathInfo
from nix_daemon_protocol.wire_time import Time

from .add import AddError
from .builder.refscan import RefScanner
from .content_address import ContentAddress, Method, content_addressed_path, new_hash
from .errors import NoFiles
from .payload import Nar
from .source import Prefixed
from .text_add import regular_framing

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

    from .engine import Report, StoreEngine
    from .source import Source

_DUMP_READ: Final = 64 * 1024


async def add_framed_dump(
    engine: StoreEngine,
    name: str,
    method: Method,
    algo: str,
    references: frozenset[str],
    source: Source,
    *,
    root: Callable[[str], Awaitable[None]],
    repair: bool,
    provenance: str,
    scan: bool,
    report: Report | None,
) -> str:
    """Add the dump from *source* to *engine* as a NAR; the shape of :func:`add.add_dump`. A Git dump needs files."""
    if method is Method.GIT:
        raise NoFiles(f"store {engine.name} takes no Git dump: add '{name}' as a NAR")
    settings = await engine.settings()
    spool = _Spool(algo, references if scan else frozenset(), settings.nar_buffer_size)
    try:
        while chunk := await source.read(_DUMP_READ):
            await anyio.to_thread.run_sync(spool.write, chunk)
        if scan:
            references = spool.found
        ca = ContentAddress(method, algo, spool.hasher.digest())
        try:
            path = content_addressed_path(ca, name, references, str(engine.layout.store_dir))
        except ValueError as error:
            raise AddError(str(error)) from error
        await root(path)
        if not repair and await engine.is_valid_path_uncached(path):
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
        await engine.add_to_store(info, Nar(spool.source(head, tail)), repair=repair, report=report)
        return path
    finally:
        spool.close()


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
