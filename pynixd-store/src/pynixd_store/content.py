"""Where a store's bytes are: the part of an engine store that holds the files (``docs/design/store-architecture.md``).

The engine (:class:`StoreEngine`) runs add, register, GC and verify; a content answers where each path's bytes are.
A content reads the catalog through the engine it is attached to, at the time of each call: the engine's owner
replaces :attr:`engine.db` at start, after the content exists.
"""

from __future__ import annotations

import contextlib
import os
from contextlib import asynccontextmanager
from dataclasses import dataclass
from functools import partial
from typing import TYPE_CHECKING, Protocol

import anyio.to_thread
import structlog

from nix_daemon_protocol.protocol import Verbosity

from . import add, build_log, collect, nar_fs, native, optimise as hard_links, verify
from .drv_parser import read_drv_file
from .source import CHUNK, gathered, on_a_thread

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, AsyncIterator, Awaitable, Callable, Generator, Iterable, Sequence
    from contextlib import AbstractAsyncContextManager
    from pathlib import Path

    from nix_daemon_protocol.signature import Signature
    from nix_daemon_protocol.store_path import StorePath
    from nix_daemon_protocol.valid_path_info import ValidPathInfo

    from .bucket_nar_tables import BucketNar
    from .drv_parser import Derivation
    from .engine import Report, StoreEngine
    from .payload import Payload
    from .register import DrvReader
    from .store_layout import StoreLayout

    type Progress = Callable[[int, int], None]

log = structlog.get_logger(__name__)


@dataclass(frozen=True, slots=True)
class PutOptions:
    """A session's overrides of how files are placed; ``None`` reads the store's setting. A bucket has no files."""

    ignored_acls: frozenset[str] = add.IGNORED_ACLS
    auto_optimise: bool | None = None
    fsync: bool | None = None


@dataclass(frozen=True, slots=True)
class Placed:
    """What a :meth:`put` stored: the info to register, and how registration reads a ``.drv`` it stored (``None``: on disk)."""

    info: ValidPathInfo
    read: DrvReader | None = None
    synced: bool = False
    """The files are on the disk already."""
    moved: BucketNar | None = None
    """The object of a repair that has another name than the one before. The registration writes it to the path's row, in
    its own transaction: the row and the hash of the path change together."""
    links: Sequence[tuple[int, str]] = ()
    """The ``.links`` entries that the files made, with their inodes."""


class Content(Protocol):
    """Where a store's bytes are, and how each path's bytes are read, checked and removed."""

    #: Whether each path's bytes are files on this machine.
    keeps_files: bool

    def attach(self, engine: StoreEngine) -> None:
        """Bind the content to the engine whose catalog it reads."""
        ...

    def hold(self, path: str) -> AbstractAsyncContextManager[None]:
        """*path*'s lock, which an add and a delete of the path take in turn."""
        ...

    def put(
        self, info: ValidPathInfo, payload: Payload, *, repair: bool, valid: bool, options: PutOptions
    ) -> AbstractAsyncContextManager[Placed]:
        """Store and check *info*'s bytes from *payload*, under :meth:`hold`.

        *valid* is the engine's answer under the lock: the add repairs a valid path. The engine registers the
        path in the body. A body that raises leaves no bytes that a later add or the sweep cannot remove.
        """
        ...

    async def publish(self, placed: Placed) -> None:
        """Show *placed* to the content's own readers, after its registration is ready and before it commits."""
        ...

    async def signed(self, path: str, sigs: Iterable[Signature], merge: Callable[[], Awaitable[bool]]) -> bool:
        """Run *merge*, which commits *sigs* into the signatures of *path*; ``False`` for no valid path.

        A content whose readers see the signatures shows them the merged info.
        """
        ...

    def nar(self, path: StorePath | str) -> AsyncGenerator[bytes]:
        """The NAR of valid *path* (``Store::narFromPath``)."""
        ...

    async def read_derivation(self, drv_path: str) -> Derivation | None:
        """The parsed ``.drv`` of *drv_path*, or ``None`` when the content holds none."""
        ...

    async def contents_good(self, path: str, expected: bytes) -> bool:
        """Whether *path*'s bytes are there and hash to *expected*; a null *expected* is good when they are there."""
        ...

    async def entries(self) -> list[str]:
        """The names the collector's walk reads (``gc.cc:829``)."""
        ...

    async def present(self) -> set[str]:
        """The base names whose bytes are there now, for ``verifyStore``'s existence pass (``local-store.cc:1388``)."""
        ...

    async def check_links(self, report: Report, *, repair: bool) -> bool:
        """The link-hash pass of ``verifyStore`` (``local-store.cc:1394``); whether it found an error."""
        ...

    async def hash_of(self, path: str) -> tuple[str, int]:
        """The SHA-256 of *path*'s NAR as hex, and its size, read again from the bytes.

        :exc:`OSError` or :exc:`BucketObjectGone` when the bytes are lost: verify reports it and goes on.
        """
        ...

    async def lost(self, path: str, invalidate: Callable[[], Awaitable[None]]) -> bool:
        """Retire *path*, whose bytes were not found: *invalidate* drops its row. ``False`` when they are back."""
        ...

    async def remove(self, base_name: str, shared: dict[int, int] | None = None) -> int:
        """Delete the bytes of one name; the bytes freed (``LocalStore::deleteStorePath``).

        *shared* gets the inode of each deleted file with more than one link (:func:`collect.delete_path`).
        """
        ...

    async def put_log(self, drv: str, log: bytes | Iterable[bytes]) -> None:
        """Keep *drv*'s build log (``LocalStore::addBuildLog``)."""
        ...

    async def recover(self, since: int | None, progress: Progress) -> tuple[list[str], list[str]] | None:
        """Repair what a stop part way through a write left, before the store serves: the removed and the kept.

        It looks at each path in ``PynixdUnsynced``, and at each one registered at or after *since*.

        ``None`` where nothing could be checked. The next start has to try again. *progress* hears how many paths
        are done, of how many."""
        ...

    async def optimise(
        self, *, hold: Callable[[str], Awaitable[None]], report: Report | None = None
    ) -> hard_links.OptimiseStats:
        """Share the bytes that two paths hold alike (``LocalStore::optimiseStore``)."""
        ...

    async def collected(self, report: Report) -> None:
        """What the content does after a collection, its lock released."""
        ...


def dump_tree(tree: Path) -> AsyncGenerator[bytes]:
    """The NAR of the files at *tree* (``Store::narFromPath``, ``store-api.cc:385``), in pieces of about 1 MiB.

    With the extension, the GIL is taken once for each piece. In Python each file takes it five times, and waits up to 5 ms
    for it beside a busy thread: 87,000 small files went to a bucket at 20 MB/s on a machine with 192 cores.
    """
    if native.module is not None and not nar_fs.archive_settings.use_case_hack:
        return on_a_thread(_native_pieces(native.module.NarDump(tree, nar_fs.MAX_DEPTH).read))
    # Gathered on the thread: the walk starts a piece at each file, and a hop for each one of 45 µs costs more than its read.
    return on_a_thread(gathered(nar_fs.dump_path(tree), CHUNK))


def _native_pieces(read: Callable[[int], bytes]) -> Generator[bytes]:
    while piece := read(CHUNK):
        yield piece


class Attached:
    """A part that reads the catalog through the engine it is attached to."""

    _engine: StoreEngine | None = None

    def attach(self, engine: StoreEngine) -> None:
        self._engine = engine

    @property
    def engine(self) -> StoreEngine:
        if self._engine is None:
            raise RuntimeError("the content is attached to no engine")
        return self._engine


class DiskContent(Attached):
    """A store directory on this machine, as Nix's ``LocalStore`` keeps it."""

    keeps_files = True

    def __init__(self, layout: StoreLayout) -> None:
        self.layout = layout

    def tree(self, path: StorePath | str) -> Path:
        """Where the files of *path* are in this store's own directory."""
        return self.layout.real_path(path)

    def nar(self, path: StorePath | str) -> AsyncGenerator[bytes]:
        return dump_tree(self.tree(path))

    @asynccontextmanager
    async def hold(self, path: str) -> AsyncIterator[None]:
        """Nix's lock file beside the path. A body that raises keeps the file; Nix's ``PathLocks`` does the same."""
        lock = add.PathLock(self.layout.real_path(path))
        await lock.acquire_async()
        done = False
        try:
            yield
            done = True
        finally:
            await add.release_locks([lock], delete=done)

    @asynccontextmanager
    async def put(
        self, info: ValidPathInfo, payload: Payload, *, repair: bool, valid: bool, options: PutOptions
    ) -> AsyncIterator[Placed]:
        """Make the files from *payload* in a temporary, check them, and rename them into place (:func:`add.one_unit`)."""
        del valid
        engine = self.engine
        real = self.layout.real_path(info.path)
        stage = add.stage_of(payload)
        async with add.one_unit(engine, {str(info.path): real}):
            placement = await add.placement_for(
                engine,
                [str(info.path)],
                ignored_acls=options.ignored_acls,
                repair=repair,
                auto_optimise=options.auto_optimise,
                fsync=options.fsync,
            )
            links = await add.stage_into_place(engine, info, real, stage, placement)
            yield Placed(info, synced=placement.fsync, links=links)

    async def publish(self, placed: Placed) -> None:
        del placed

    async def signed(self, path: str, sigs: Iterable[Signature], merge: Callable[[], Awaitable[bool]]) -> bool:
        """The merge alone: Nix's ``addSignatures`` takes no path lock (``local-store.cc:1583``)."""
        del path, sigs
        return await merge()

    async def read_derivation(self, drv_path: str) -> Derivation | None:
        return await read_drv_file(drv_path, self.layout)

    async def contents_good(self, path: str, expected: bytes) -> bool:
        real = self.engine.files_of(path)
        if not await anyio.to_thread.run_sync(os.path.lexists, real):
            return False
        if expected == bytes(32):
            return True
        current, _ = await anyio.to_thread.run_sync(verify.nar_hash_and_size, real)
        return bytes.fromhex(current) == expected

    async def entries(self) -> list[str]:
        return await anyio.to_thread.run_sync(
            collect.store_dir_entries, self.layout.real_store_dir, self.layout.links_dir.name
        )

    async def remove(self, base_name: str, shared: dict[int, int] | None = None) -> int:
        return await anyio.to_thread.run_sync(collect.delete_path, self.layout.real_store_dir / base_name, shared)

    async def present(self) -> set[str]:
        names = await anyio.to_thread.run_sync(verify.scan_store_dir, self.layout.real_store_dir)
        lower = self.engine.lower
        # A farm's files are not under this directory, and its rows can be in this catalog.
        return names if lower is None else names | lower.names

    async def check_links(self, report: Report, *, repair: bool) -> bool:
        """The link-hash pass of ``verifyStore`` (``local-store.cc:1394``): a modified ``.links`` entry is an error.

        With *repair* the entry goes instead, and that is no error.
        """
        await report(Verbosity.INFO, "checking link hashes...")
        links_dir = self.layout.links_dir
        errors = False
        for name in await anyio.to_thread.run_sync(verify.list_links, links_dir):
            await report(Verbosity.TALKATIVE, f'checking contents of "{name}"')
            got = await anyio.to_thread.run_sync(verify.link_hash, links_dir / name)
            if got != name:
                await report(
                    Verbosity.ERROR, f"link \"{links_dir / name}\" was modified! expected hash {name}, got '{got}'"
                )
                if repair:
                    await anyio.to_thread.run_sync(verify.unlink_if_exists, links_dir / name)
                    await report(Verbosity.INFO, f'removed link "{links_dir / name}"')
                else:
                    errors = True
        return errors

    async def hash_of(self, path: str) -> tuple[str, int]:
        return await anyio.to_thread.run_sync(verify.nar_hash_and_size, self.engine.files_of(path))

    async def lost(self, path: str, invalidate: Callable[[], Awaitable[None]]) -> bool:
        del path
        await invalidate()
        return True

    async def put_log(self, drv: str, log: bytes | Iterable[bytes]) -> None:
        await anyio.to_thread.run_sync(build_log.add_build_log, self.layout.log_dir, drv, log)

    async def recover(self, since: int | None, progress: Progress) -> tuple[list[str], list[str]] | None:
        """Drop each valid path with no files, then hash again the paths that may not be on the disk.

        A damaged one loses its row and its files. One that cannot be read stays: the disk may answer the next time.

        The newest go first, so a damaged referrer is gone before the path it refers to is judged. A damaged path
        that a valid path still refers to stays, as in :meth:`verify_store`: removing it would break that path's
        closure. Another process may write the store meanwhile, such as the machine's Nix, so a path is judged
        again under its lock before it goes.
        """
        lost = await self._drop_lost()
        if lost is None:
            return None
        removed, kept = lost
        paths = await self.engine.db.unsynced.paths(since)
        progress(0, len(paths))
        for done, path in enumerate(paths, start=1):
            if path not in kept:
                await self._recover_path(path, removed, kept)
            progress(done, len(paths))
        return removed, kept

    async def _recover_path(self, path: str, removed: list[str], kept: list[str]) -> None:
        engine = self.engine
        if await self._readable_and_good(path):
            return
        async with self.hold(path):
            if not await engine.is_valid_path_uncached(path):
                return
            good = await self._readable_and_good(path)
            if good:
                return
            referrers = {referrer.path for referrer in await engine.query_referrers(path)} - {path}
            if good is None or referrers:
                kept.append(path)
                return
            await engine.invalidate_path(path)
            await anyio.to_thread.run_sync(add.delete_path, self.layout.real_path(path))
            removed.append(path)

    async def _readable_and_good(self, path: str) -> bool | None:
        """:meth:`StoreEngine.contents_good`, and ``None`` for a path that cannot be read.

        Raised, the error would end this start, and each one after it the same way.
        """
        try:
            # `contents_good` asks `os.path.lexists`, which answers False for an I/O error too.
            with contextlib.suppress(FileNotFoundError):
                await anyio.to_thread.run_sync(os.lstat, self.engine.files_of(path))
            return await self.engine.contents_good(path)
        except (OSError, ValueError):
            log.exception("unclean_stop_path_unreadable", path=path)
            return None

    async def _drop_lost(self) -> tuple[list[str], list[str]] | None:
        """Drop the row of each valid path that the store directory lacks, whatever its age: the removed and the kept.

        A collection commits the delete of a row and then unlinks the files. The commit is not on the disk when it
        returns (``synchronous = NORMAL``), so a stop of the machine can lose it and keep the unlink
        (nixidae/nixidae#2344). A lost path that a path with files refers to stays, as in :meth:`verify_store`.

        ``None`` where the directory has none of the valid paths: its file system is not mounted, most likely, and
        each row would go.
        """
        engine = self.engine
        # The rows first: a path that another process adds in between has its files in the listing.
        valid = await engine.query_all_valid_paths()
        in_dir = await self.present()
        lost = {path.path for path in valid if path.name not in in_dir}
        if lost and len(lost) == len(valid):
            log.error("unclean_stop_store_directory_empty", store_dir=str(self.layout.real_store_dir), paths=len(lost))
            return None
        removed: list[str] = []
        progress = True
        while progress:
            progress = False
            for path in sorted(lost):
                if {referrer.path for referrer in await engine.query_referrers(path)} - {path}:
                    continue
                lost.discard(path)
                progress = True
                async with self.hold(path):
                    # Another process may have collected or repaired it since.
                    back = await anyio.to_thread.run_sync(os.path.lexists, self.layout.real_path(path))
                    if back or not await engine.is_valid_path_uncached(path):
                        continue
                    await engine.invalidate_path(path)
                removed.append(path)
        return removed, sorted(lost)

    async def collected(self, report: Report) -> None:
        del report

    async def optimise(
        self, *, hold: Callable[[str], Awaitable[None]], report: Report | None = None
    ) -> hard_links.OptimiseStats:
        """Hard-link identical files of every valid path into ``.links`` (``optimise-store.cc``)."""
        engine = self.engine
        real_store_dir, links_dir = self.layout.real_store_dir, self.layout.links_dir
        # `LocalStore`'s constructor makes `.links`; a bare chroot store has none yet.
        await anyio.to_thread.run_sync(lambda: links_dir.mkdir(parents=True, exist_ok=True))
        stats = hard_links.OptimiseStats()
        paths = await engine.query_all_valid_paths()
        inode_hash = await anyio.to_thread.run_sync(hard_links.load_inode_hash, links_dir)
        shared: hard_links.SharedFiles | None = None
        if engine.db.synchronous != "OFF":
            # One `syncfs` for each entry and each path there is now, in place of 9 ms for each file that this pass links.
            await engine.sync_files()
            shared = hard_links.SharedFiles(inode_hash)
        for path in paths:
            await hold(path.path)
            if not await engine.is_valid_path_uncached(path.path):
                continue  # a collector took the path before the hold landed
            await anyio.to_thread.run_sync(
                partial(
                    hard_links.optimise_path,
                    real_store_dir / path.name,
                    inode_hash,
                    real_store_dir=real_store_dir,
                    links_dir=links_dir,
                    stats=stats,
                    shared=shared,
                )
            )
            await engine.db.links.record(stats.created)
            stats.created.clear()
        if report is not None:
            await report(
                Verbosity.INFO,
                f"{hard_links.render_size(stats.bytes_freed)} freed by hard-linking {stats.files_linked} files",
            )
        return stats
