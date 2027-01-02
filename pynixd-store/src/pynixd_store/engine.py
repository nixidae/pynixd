"""pynixd's local store, apart from the daemon: Nix's ``LocalStore`` (``docs/design/store-engine.md``).

The engine owns the store's layout, its database, the settings it reads and
its temporary roots. Its methods take plain types: a store path, a
:class:`ValidPathInfo`, a :class:`Source`. It reads no wire request and holds no daemon
connection; what it needs of the daemon (its settings) and of the cache
above it (a path that changed) come in as callables.
"""

from __future__ import annotations

import contextlib
import os
from functools import partial
from typing import TYPE_CHECKING, Final

import anyio.to_thread
import structlog

from nix_daemon_protocol.protocol import GCAction, Verbosity
from nix_daemon_protocol.signature import Signature
from nix_daemon_protocol.store_path import StorePath
from nix_daemon_protocol.valid_path_info import ValidPathInfo

from . import add, collect, manifest, nar_fs, optimise, register, roots, verify
from .active_builds import ActiveBuilds
from .asked import AskedPaths
from .collector import Collection
from .content import DiskContent, PutOptions, dump_tree
from .content_address import parse_any_sha256
from .database import DatabaseError
from .drv_hash import Known
from .errors import BucketObjectDamaged, BucketObjectGone, CollectedElsewhere, CollectionsWait, NoFiles
from .framed_dump import add_framed_dump
from .gc import sync_filesystem
from .hintfmt import WARNING_PREFIX, magenta, show_error
from .liveness import unlink_stale_auto_roots, walk_roots
from .local_store_db import LocalStoreDB
from .lower import Lower, LowerKind, LowerPathNeedsSync
from .nix_config import nix_at_least
from .nix_tables import path_info
from .open_delta import OpenDelta, open_delta
from .payload import Nar
from .temp_roots import GC_SOCKET_PATH, RootWriter, TempRoots
from .utils import nix32_encode

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Awaitable, Callable, Iterable, Mapping, Sequence
    from pathlib import Path
    from typing import Any

    from .background_sync import BackgroundSync
    from .bucket_nar_tables import BucketNar
    from .content import Content, Progress
    from .content_address import Method
    from .deferred_optimise import DeferredOptimiser
    from .drv_parser import Derivation
    from .local_store_db import SyncReader
    from .payload import Payload
    from .source import Source
    from .store_layout import StoreLayout

    # Explicit: `framed_dump` and this module import each other, and a bare assignment read first is a variable.
    type Report = Callable[[Verbosity, str], Awaitable[None]]
    type Repair = Callable[[str], Awaitable[None]]

log = structlog.get_logger(__name__)

_DELETES: Final = frozenset({GCAction.DELETE_DEAD, GCAction.DELETE_SPECIFIC})


def hashes_self_reference_positions(nix_version: str) -> bool:
    """Whether a Nix of *nix_version* hashes the offset of each self-reference: from 2.35 (:class:`add.HashModulo`).

    A version that does not parse counts as a new one.
    """
    return nix_at_least(nix_version, 2, 35)


async def _release_gc_lock(gc_lock: int) -> None:
    """Release the collector's lock, whatever cancelled the caller.

    A cancelled caller that skips it leaves the lock held for the life of this process, and every later collection
    waits for it (nixidae/nixidae#1593).
    """
    with anyio.CancelScope(shield=True):
        await anyio.to_thread.run_sync(verify.release_gc_lock, gc_lock)


class StoreEngine:
    """The operations of a local store that pynixd runs itself, with Nix's names."""

    def __init__(
        self,
        layout: StoreLayout,
        *,
        writes: bool,
        read_config: Callable[[], Awaitable[Mapping[str, Any]]],
        on_change: Callable[[StorePath], None],
        name: str,
        roots: RootWriter | None = None,
        content: Content | None = None,
        lower: Lower | None = None,
        gc_elsewhere: bool = False,
    ) -> None:
        self.layout = layout
        #: Another process collects this store. This one may not see what its roots name, so it deletes no path and
        #: no root, whoever asks.
        self.gc_elsewhere = gc_elsewhere
        #: What a collection that deletes waits for, each in words for the client. Who knows roots from outside the store
        #: adds its own text before the store serves, and discards it once it has given them all.
        self.gc_waits: set[str] = set()
        #: Where the store's bytes are; a store directory on this machine unless the owner passes another.
        self.content: Content = content if content is not None else DiskContent(layout)
        self.content.attach(self)
        #: A read-only store under this one, consulted after this store's own catalog (:class:`Lower`).
        self.lower = lower
        #: The thread that writes the store's temporary roots; its owner runs it (:class:`LocalHost`).
        self.roots = roots if roots is not None else RootWriter(layout.state_dir)
        #: Whether this engine may change the store. A substituter's engine and a sync reader's do not.
        self.writes = writes
        self._config: Mapping[str, Any] | None = None
        # The owner replaces it at start. A start that fails before then still reaches `close`.
        self.db = LocalStoreDB.inactive(layout)
        self._read_config = read_config
        self._on_change = on_change
        self._name = name
        self._settings: add.ImportSettings | None = None
        #: Whether the store's Nix hashes the offset of each self-reference (:class:`add.HashModulo`); not Nix 2.34.
        self.hashes_self_reference_positions = True
        #: The pass that links a built output after its build answers; ``None`` links it before (:mod:`deferred_optimise`).
        self.optimiser: DeferredOptimiser | None = None
        #: The steps that sync new paths; with ``None`` each path syncs before its row (:mod:`background_sync`).
        self.background_sync: BackgroundSync | None = None
        #: The builds of pynixd's own builder that run now (``QueryActiveBuilds``, op 48).
        self.active_builds = ActiveBuilds()
        #: What clients were told of (:attr:`GCOptions.spare <collect.GCOptions>`).
        self.asked = AskedPaths(new_file=self._asked_file)

    @property
    def name(self) -> str:
        """The store's name in a message."""
        return self._name

    @property
    def keeps_files(self) -> bool:
        """Whether the store's paths are files on this machine; a store whose NARs are in a bucket has none."""
        return self.content.keeps_files

    @property
    def db(self) -> LocalStoreDB:
        """The store's database. Settings read before it opens reach it when it is set: a store with no daemon reads them first."""
        return self._db

    @db.setter
    def db(self, db: LocalStoreDB) -> None:
        self._db = db
        if self._config is not None:
            self._apply_db_settings(self._config)

    async def nix_config(self) -> Mapping[str, Any]:
        """The store's Nix settings, ``nix config show --json``. Read once, as the daemon reads them."""
        if self._config is None:
            self._config = await self._read_config()
            self._apply_db_settings(self._config)
            if "use-case-hack" in self._config:
                nar_fs.archive_settings.use_case_hack = bool(self._config["use-case-hack"]["value"])
        return self._config

    def _apply_db_settings(self, config: Mapping[str, Any]) -> None:
        if "fsync-metadata" in config:
            self.db.synchronous = "NORMAL" if config["fsync-metadata"]["value"] else "OFF"

    async def settings(self) -> add.ImportSettings:
        """What ``addToStore`` reads of the store's Nix settings."""
        if self._settings is None:
            self._settings = add.ImportSettings.from_nix_config(await self.nix_config())
        return self._settings

    async def gc_settings(self, overrides: Mapping[str, str]) -> collect.GCSettings:
        """What ``collectGarbage`` reads of the settings, the session's overrides applied. Read per call: a collection is rare."""
        config = await self._read_config()
        self._apply_db_settings(config)
        return collect.GCSettings.from_nix_config(config, overrides)

    @property
    def writable(self) -> bool:
        return self.db.active and not self.db.read_only

    @property
    def read_only(self) -> bool:
        """A read-only store (:attr:`StoreLayout.read_only`): each write goes on until SQLite refuses its first change."""
        return self.layout.read_only

    def files_of(self, path: StorePath | str) -> Path:
        """Where the files of valid *path* are, to read: a store over a lower store reads some there.

        A write goes to :meth:`layout.real_path <StoreLayout.real_path>`, always this store's own directory.
        """
        if not self.keeps_files:
            raise NoFiles(f"store {self._name} keeps no files on this machine, so '{magenta(path)}' has none here")
        if self.lower is not None and self.lower.holds_files_of(path):
            return self.lower.files_of(path)
        return self.layout.real_path(path)

    async def outgoing(self, path: StorePath | str) -> manifest.Outgoing:
        """The manifest of valid *path* with its files, for a peer that takes deltas (``docs/design/delta-transfer.md``).

        Each file is named by the ``.links`` index when the index and the entry agree, and hashed otherwise. The
        caller holds the path, as for :meth:`nar_pieces`.
        """
        root = self.files_of(path)

        def scanned_and_inodes() -> tuple[tuple[manifest.Scanned, ...], set[int]]:
            scanned = manifest.scan(root)
            return tuple(scanned), manifest.file_inodes(scanned)

        # A path can hold millions of files: every step that visits each one runs off the loop.
        scanned, inodes = await anyio.to_thread.run_sync(scanned_and_inodes)
        named = await self.db.links.named(inodes)
        found = await anyio.to_thread.run_sync(
            partial(manifest.manifest, scanned, links_dir=self.layout.links_dir, named=named)
        )
        return manifest.Outgoing(found, scanned)

    async def scanned(self, path: StorePath | str) -> tuple[manifest.Scanned, ...]:
        """The nodes of valid *path* in the order of its manifest, with no file read: what a peer's positions name."""
        root = self.files_of(path)
        return await anyio.to_thread.run_sync(lambda: tuple(manifest.scan(root)))

    async def open_delta(self, info: ValidPathInfo, found: manifest.Manifest) -> OpenDelta:
        """*info*'s tree from *found*, with each file this store's ``.links`` holds linked, held open for the files a
        peer then sends (:mod:`~pynixd_store.open_delta`). The caller closes it.

        The hits come from the store's own ``.links`` whatever a session asks of ``auto-optimise-store``: that option
        decides how the add places the files it writes, and a store takes deltas only when it optimises.
        """
        if not self.keeps_files:
            raise NoFiles(f"store {self._name} keeps no files on this machine, so '{magenta(info.path)}' has none here")
        settings = await self.settings()
        links_dir = self.layout.links_dir if settings.auto_optimise_store else None
        return await open_delta(self.layout.real_store_dir, links_dir, info, found)

    async def nar_pieces(self, path: StorePath | str) -> AsyncGenerator[bytes]:
        """The NAR of valid *path* (``Store::narFromPath``, ``store-api.cc:385``): the lower store's files, or the content's."""
        if self.lower is not None and self.lower.holds_files_of(path):
            pieces = dump_tree(self.lower.files_of(path))
        else:
            pieces = self.content.nar(path)
        async with contextlib.aclosing(pieces):
            async for piece in pieces:
                yield piece

    async def is_valid_path_uncached(self, path: str) -> bool:
        """``isValidPathUncached`` (``local-overlay-store.cc:143`` over a lower store): the table, never the cache."""
        if await self.db.nix.is_valid_path(path):
            return True
        return self.lower is not None and await self._sync_from_lower([path]) == {path}

    async def query_path_info(self, path: str, *, reader: SyncReader | None = None) -> ValidPathInfo | None:
        """``queryPathInfoUncached``: the info of a valid path, or ``None``.

        A session's *reader* answers first when it can. It skips a thread hop
        per query, and a closure query sends thousands of these.
        """
        found = reader.query_path_info(path) if reader is not None else None
        if found is not None:
            row, references = found
            own = None if row is None else path_info(row, references, self.db.sql.codec)
        else:
            own = await self.db.nix.path_info(path)
        if own is None and self.lower is not None:
            # `LocalOverlayStore::queryPathInfoUncached` (`local-overlay-store.cc:92`): the upper store, then the lower.
            return await self.lower.engine.query_path_info(path)
        return own

    async def read_derivation(self, drv_path: str) -> Derivation | None:
        """``Store::readDerivation``: the parsed ``.drv`` file, or ``None`` when the content holds none."""
        if self.lower is not None and self.lower.holds_files_of(drv_path):
            return await self.lower.engine.read_derivation(drv_path)
        return await self.content.read_derivation(drv_path)

    async def is_valid_path(self, path: str, *, reader: SyncReader | None = None) -> bool:
        """``isValidPathUncached``, through a session's *reader* when it can answer."""
        valid = reader.is_valid_path(path) if reader is not None else None
        if valid is None:
            valid = await self.db.nix.is_valid_path(path)
        if valid:
            return True
        return self.lower is not None and await self._sync_from_lower([path]) == {path}

    async def query_all_valid_paths(self) -> set[StorePath]:
        """``LocalStore::queryAllValidPaths`` (``local-store.cc:822``)."""
        return await self.db.nix.all_valid_paths()

    async def query_valid_paths(self, paths: Iterable[str]) -> set[StorePath]:
        """The valid ones of *paths*, without substitution (``Store::queryValidPaths``).

        Over a lower store it is ``isValidPath`` of each (``local-store.cc:844``), so it syncs too.
        """
        if self.lower is None:
            return await self.db.nix.valid_paths(paths)
        paths = list(paths)
        upper = await self.db.nix.valid_paths(paths)
        rest = [path for path in paths if StorePath(path=path) not in upper]
        return upper | {StorePath(path=path) for path in await self._sync_from_lower(rest)}

    async def _sync_from_lower(self, paths: list[str]) -> set[str]:
        """Copy the info of each of *paths* the lower store holds, with its closure, into this store's catalog.

        Answers the paths the lower store holds. Nix registers one path at a
        time, references first; pynixd registers the closure in one
        transaction, which leaves the same rows.

        Nix skips the sync when its path-info cache already holds the path
        (``Store::isValidPath``, ``store-api.cc:520``). pynixd syncs whenever the
        upper database lacks the path.
        """
        if self.lower is None or not paths:
            return set()
        held = {str(path) for path in await self.lower.engine.query_valid_paths(paths)}
        if not held:
            return held
        if not (self.writes and self.writable):
            raise LowerPathNeedsSync(sorted(held)[0])
        closure = await self.lower.engine.query_closure_with_info(sorted(held))
        upper = await self.db.nix.valid_paths(str(info.path) for info in closure)
        if missing := [info for info in closure if info.path not in upper]:
            await self._register(await self.prepare_registrations(missing), synced=True)
        return held

    async def _split(self, paths: Iterable[str]) -> tuple[list[str], list[str]]:
        """*paths* this store's own catalog holds, and the rest."""
        paths = list(paths)
        upper = {str(path) for path in await self.db.nix.valid_paths(paths)}
        return [path for path in paths if path in upper], [path for path in paths if path not in upper]

    async def query_referrers(self, path: str) -> set[StorePath]:
        """``LocalStore::queryReferrers``: the paths whose references name *path*; both stores over a lower store.

        ``LocalOverlayStore::queryReferrers`` (``local-overlay-store.cc:161``).
        """
        own = await self.db.nix.referrers(path)
        return own if self.lower is None else own | await self.lower.engine.query_referrers(path)

    async def query_gc_referrers(self, path: str) -> set[StorePath]:
        """``queryGCReferrers``, and the referrers ``invalidatePathChecked`` reads: this store's own database alone.

        An overlay store's :meth:`query_referrers` adds the lower store's; this never does (``local-overlay-store.cc:167``).
        """
        return await self.db.nix.referrers(path)

    async def store_dir_entries(self) -> list[str]:
        """The names in the store directory, as the collector's walk reads them (``gc.cc:829``)."""
        return await self.content.entries()

    async def delete_store_path(self, base_name: str, shared: dict[int, int] | None = None) -> int:
        """``LocalStore::deleteStorePath`` (``local-store.cc:408``): delete one name of the store directory; the bytes freed.

        A farm path's files are the farm's: this store frees nothing of them.
        *shared* gets the inode of each deleted file with more than one link.
        """
        if self.lower is not None and self.lower.holds_name(base_name):
            return 0
        return await self.content.remove(base_name, shared)

    async def query_valid_derivers(self, path: str) -> set[StorePath]:
        """``LocalStore::queryValidDerivers``: the valid derivations that name *path* as an output; both stores."""
        own = await self.db.nix.valid_derivers(path)
        return own if self.lower is None else own | await self.lower.engine.query_valid_derivers(path)

    async def query_path_from_hash_part(self, hash_part: str) -> StorePath | None:
        """``LocalStore::queryPathFromHashPart`` (``local-store.cc:958``): the valid path with this hash part."""
        prefix = f"{self.layout.store_dir}/{hash_part}"
        found = await self.db.nix.path_in_range(prefix, prefix[:-1] + chr(ord(prefix[-1]) + 1))
        if found is None and self.lower is not None:
            return await self.lower.engine.query_path_from_hash_part(hash_part)
        return found

    async def query_path_from_nar_hash(self, nar_hash: str) -> StorePath | None:
        """A valid path whose NAR has this base-16 SHA-256 hash, or ``None`` when *nar_hash* is not base-16."""
        try:
            digest = bytes.fromhex(nar_hash)
        except ValueError:
            return None
        found = await self.db.nix.path_from_nar_hash(digest)
        if found is None and self.lower is not None:
            return await self.lower.engine.query_path_from_nar_hash(nar_hash)
        return found

    async def query_closure(self, paths: Iterable[str]) -> set[StorePath]:
        """``computeFSClosure`` of *paths* over the references."""
        if self.lower is None:
            return await self.db.nix.closure(paths)
        upper, rest = await self._split(paths)
        return await self.db.nix.closure(upper) | await self.lower.engine.query_closure(rest)

    async def query_closure_sizes(self, paths: Iterable[str]) -> dict[StorePath, int]:
        """The closure of *paths*, each with its NAR size, 0 where Nix knows none."""
        if self.lower is None:
            return await self.db.nix.closure_sizes(paths)
        upper, rest = await self._split(paths)
        return await self.lower.engine.query_closure_sizes(rest) | await self.db.nix.closure_sizes(upper)

    async def query_closure_with_info(self, paths: Iterable[str]) -> list[ValidPathInfo]:
        """The closure of *paths*, each with its info.

        Over a lower store: the upper closure, then the rest of the lower closure, each part in registration
        order. A lower path refers to lower paths only, and an upper one to upper paths only, so the order keeps
        each reference ahead of its referrer.
        """
        if self.lower is None:
            return await self.db.nix.closure_with_info(paths)
        upper, rest = await self._split(paths)
        found = await self.db.nix.closure_with_info(upper)
        held = {info.path for info in found}
        lower = await self.lower.engine.query_closure_with_info(rest)
        upper_lower = await self.db.nix.valid_paths(str(info.path) for info in lower)
        # The upper database holds the closure of each of these, so its order keeps references first too.
        merged = await self.db.nix.closure_with_info(sorted(str(path) for path in upper_lower - held))
        return [
            *found,
            *(info for info in merged if info.path not in held),
            *(info for info in lower if info.path not in upper_lower),
        ]

    async def query_path_infos(self, paths: Iterable[str]) -> list[ValidPathInfo]:
        """The info of each valid one of *paths*."""
        if self.lower is None:
            return await self.db.nix.path_infos(paths)
        upper, rest = await self._split(paths)
        return [*await self.db.nix.path_infos(upper), *await self.lower.engine.query_path_infos(rest)]

    async def query_realisation(
        self, drv: str, output_name: str, *, by_path: bool
    ) -> tuple[StorePath, list[Signature]] | None:
        """One realisation: its output path, and its signatures in Nix's order.

        *drv* keys the table this store's Nix reads: with *by_path*
        (``realisation-with-path-not-hash``) the derivation's base name, else
        the derivation's hash (``sha256:<hex>``).
        """
        found = await self.db.nix.realisation(drv, output_name, by_path=by_path)
        if found is None:
            # `LocalOverlayStore::queryRealisationUncached` (`local-overlay-store.cc:117`): the upper store, then
            # the lower, when the lower store holds a table of this keying.
            if self.lower is not None and by_path in self.lower.realisations:
                return await self.lower.engine.query_realisation(drv, output_name, by_path=by_path)
            return None
        output, texts = found
        # Nix orders a `std::set<Signature>` by key name, then signature.
        return output, sorted((Signature(text) for text in texts), key=lambda s: (s.name, s.signature))

    async def query_static_derivation_outputs(self, drv_path: str) -> dict[str, StorePath] | None:
        """The outputs of a derivation whose path is known statically, or ``None`` when the derivation is not valid."""
        return await self.db.nix.derivation_outputs(drv_path)

    async def query_derivation_output_maps(self, drv_paths: Iterable[str]) -> dict[StorePath, dict[str, StorePath]]:
        """The static outputs of each valid one of *drv_paths*."""
        return await self.db.nix.derivation_output_maps(drv_paths)

    async def find_roots(self, *, tidy: bool) -> list[tuple[str, str]]:
        """``LocalStore::findRoots`` (``gc.cc:319``): each ``(link, target)``, ordered by target, then link.

        With *tidy*, the walk removes stale automatic roots and dead temporary
        roots files, as Nix does. The answer is the same either way. With :attr:`gc_elsewhere` it removes nothing: an
        automatic root looks stale where its target cannot be seen.

        Without :attr:`asked`: the client that asks for the roots of a path names it, and Nix lists no such root.
        """
        tidy = tidy and not self.gc_elsewhere
        state_dir, store_dir = self.layout.state_dir, str(self.layout.store_dir)
        but = self.asked.files()

        def walk() -> tuple[dict[str, set[str]], dict[str, set[str]]]:
            if tidy:
                unlink_stale_auto_roots(state_dir, store_dir, host_root=self.layout.host_root)
            return walk_roots(state_dir, store_dir, reap=tidy, host_root=self.layout.host_root, but=but)

        checked, temporary = await anyio.to_thread.run_sync(walk)
        valid = await self.query_valid_paths(sorted(checked))
        entries = {(link, str(path)) for path in valid for link in checked[str(path)]}
        entries |= {(link, path) for path, links in temporary.items() for link in links}
        return sorted(entries, key=lambda entry: (entry[1], entry[0]))

    def invalidate_path_info_cache_for(self, path: StorePath | str) -> None:
        """``Store::invalidatePathInfoCacheFor``: the cache above the engine forgets *path*."""
        self._on_change(StorePath(path=str(path)))

    async def add_indirect_root(self, path: str) -> None:
        """``LocalStore::addIndirectRoot`` of the client's path, as ``daemon.cc`` passes it through ``absPath``."""
        await anyio.to_thread.run_sync(roots.add_indirect_root, self.layout.state_dir, roots.abs_path(path))

    async def add_perm_root(self, store_path: str, gc_root: str, *, hold: Callable[[str], Awaitable[None]]) -> str:
        """``IndirectRootStore::addPermRoot``: link *gc_root* to *store_path*, and answer the root it made.

        *hold* is the session's ``addTempRoot``, which Nix takes before it links.
        """
        root = roots.abs_path(gc_root)
        roots.check_perm_root(root, self.layout.store_dir)
        await hold(store_path)
        await anyio.to_thread.run_sync(
            roots.add_perm_root, store_path, root, self.layout.store_dir, self.layout.state_dir
        )
        return root

    def temp_roots(self) -> TempRoots:
        """A roots file of its own, for an import no client session holds."""
        return self.roots.session()

    def _asked_file(self) -> TempRoots | None:
        """The roots file of one session's :attr:`asked` paths; none where no other process can delete a path."""
        return self.temp_roots() if self.writes and self.keeps_files and not self.read_only else None

    def check_signatures(
        self, info: ValidPathInfo, settings: add.ImportSettings, overrides: Mapping[str, str], warnings: list[str]
    ) -> None:
        """``pathInfoIsUntrusted`` and its refusal (``local-store.cc:1048``)."""
        add.check_import_signatures(self, info, settings, overrides, warnings)

    async def add_to_store(
        self,
        info: ValidPathInfo,
        payload: Payload,
        *,
        repair: bool,
        ignored_acls: frozenset[str] = add.IGNORED_ACLS,
        auto_optimise: bool | None = None,
        fsync: bool | None = None,
        report: Report | None = None,
    ) -> None:
        """``LocalStore::addToStore`` (``local-store.cc:1046``) after the signature check, for a path the caller roots.

        It reads the path's bytes from *payload*, or nothing when the path is valid. What is left is the caller's:
        the rest of the frames (``FramedSource``, ``daemon.cc:946``), or the rest of a ``Bounded`` path
        (``EnsureRead::finish``, ``daemon.cc:564``). *auto_optimise* and *fsync* are the session's overrides;
        ``None`` reads the store's setting. *report* gets each warning Nix prints while it registers the path.
        """
        path = str(info.path)
        try:
            self.layout.real_path(info.path)
        except ValueError as error:
            raise add.AddError(str(error)) from error
        if not repair and await self.is_valid_path_uncached(path):
            return
        async with self.content.hold(path):
            valid = await self.is_valid_path_uncached(path)
            if valid and not repair:
                return
            options = PutOptions(ignored_acls, auto_optimise, fsync)
            await self._put_held(info, payload, repair=repair, valid=valid, options=options, report=report)

    async def _put_held(
        self,
        info: ValidPathInfo,
        payload: Payload,
        *,
        repair: bool,
        valid: bool,
        options: PutOptions,
        report: Report | None,
    ) -> None:
        """The add under the path's lock: the bytes, the checks of registration, the publish, then the rows."""
        async with self.content.put(info, payload, repair=repair, valid=valid, options=options) as placed:
            # A repair has replaced the bytes of a valid path: a client that leaves now would leave them under the old hash.
            with anyio.CancelScope(shield=valid):
                await self._register_lower_first([placed.info])
                registrations = await self.prepare_registrations([placed.info], report, placed.read)
                await self.content.publish(placed)
                # The readers of a bucket see a published path, valid or not.
                with anyio.CancelScope(shield=not self.keeps_files):
                    moved = None if placed.moved is None else {str(placed.info.path): placed.moved}
                    await self._register(registrations, synced=placed.synced, moved=moved, links=placed.links)

    async def import_nar(
        self,
        info: ValidPathInfo,
        payload: Payload,
        *,
        dont_check_sigs: bool,
        repair: bool = False,
    ) -> None:
        """AddToStoreNar for pynixd's own callers: the substitution queue and the HTTP cache's upload.

        A store with no files takes a :class:`~pynixd_store.payload.Nar` alone.

        No client session holds the path, so the import holds its own temporary
        root, as the daemon worker of a transfer connection did.
        """
        if not isinstance(payload, Nar) and not self.keeps_files:
            raise NoFiles(f"store {self._name} takes no tree of files for '{magenta(info.path)}': only a NAR")
        settings = await self.settings()
        if not dont_check_sigs and settings.require_sigs:
            warnings: list[str] = []
            try:
                add.check_import_signatures(self, info, settings, {}, warnings)
            finally:
                for warning in warnings:
                    log.warning("import_signature_warning", path=str(info.path), warning=warning)
        roots = self.temp_roots()
        try:
            if not await roots.add(info.path):
                raise add.AddError(f"pynixd cannot write a temporary root for '{magenta(info.path)}'")
            await self.add_to_store(info, payload, repair=repair, ignored_acls=settings.ignored_acls)
        finally:
            with anyio.CancelScope(shield=True):
                await roots.close()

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
        ignored_acls: frozenset[str] = add.IGNORED_ACLS,
        scan: bool = False,
        auto_optimise: bool | None = None,
        fsync: bool | None = None,
        report: Report | None = None,
        reader: SyncReader | None = None,
    ) -> str:
        """``LocalStore::addToStoreFromDump`` (``local-store.cc:1151``); *scan* is ``filterReferences``.

        A content with no files takes the dump as a NAR (:mod:`framed_dump`).
        """
        if not self.keeps_files:
            return await add_framed_dump(
                self,
                name,
                method,
                algo,
                references,
                source,
                root=root,
                repair=repair,
                provenance=provenance,
                scan=scan,
                report=report,
            )
        return await add.add_dump(
            self,
            name,
            method,
            algo,
            references,
            source,
            root=root,
            repair=repair,
            provenance=provenance,
            ignored_acls=ignored_acls,
            scan=scan,
            auto_optimise=auto_optimise,
            fsync=fsync,
            report=report,
            session_reader=reader,
        )

    async def register_valid_paths(
        self,
        infos: Iterable[ValidPathInfo],
        report: Report | None = None,
        read: register.DrvReader | None = None,
        *,
        optimise: Sequence[str] = (),
        synced: bool = False,
        links: Sequence[tuple[int, str]] = (),
    ) -> None:
        """Make *infos* valid in Nix's own tables, as ``LocalStore::registerValidPaths`` does.

        The files must already be in the store, unless *read* gives each ``.drv`` and its inputs. :exc:`RegistrationError` carries
        Nix's reason for a path Nix would refuse. *report* gets each warning of
        ``checkInvariants``, before the write, where Nix prints it.

        Over a lower store (``local-overlay-store.cc:189``), a path the lower store holds and this one does not
        takes the lower info first, so the request updates that row.

        *optimise* names the paths that :attr:`optimiser` links later, queued in the same transaction. It wakes then.

        *synced* says that the caller has the files on the disk. It decided that before it moved them: a step of
        :attr:`background_sync` can fail in between, which changes the answer for the next path.

        *links* has each ``.links`` entry that their files made, with its inode.
        """
        infos = list(infos)
        await self._register_lower_first(infos)
        registrations = await self.prepare_registrations(infos, report, read)
        await self._register(registrations, optimise, synced=synced, links=links)

    async def _register_lower_first(self, infos: list[ValidPathInfo]) -> None:
        """Copy up the lower store's info of each of *infos* it holds and this store does not."""
        if self.lower is None:
            return
        _upper, rest = await self._split(str(info.path) for info in infos)
        held = sorted(str(path) for path in await self.lower.engine.query_valid_paths(rest))
        if held:
            infos = await self.lower.engine.query_path_infos(held)
            await self._register(await self.prepare_registrations(infos), synced=True)

    async def prepare_registrations(
        self, infos: Iterable[ValidPathInfo], report: Report | None = None, read: register.DrvReader | None = None
    ) -> list[register.Registration]:
        """The checks of :meth:`register_valid_paths`, with nothing written: each refusal comes before the write.

        A store that commits other objects first (a bucket's narinfo) runs these before that commit.
        """
        if not self.writes:
            raise RuntimeError(f"store {self._name}: this engine only reads the store, so pynixd registers no path")
        # A read-only store goes on: SQLite refuses the insert with Nix's message (`read-only-store.sh:32`).
        if not self.writable and not self.read_only:
            raise RuntimeError(f"store {self._name}: pynixd cannot write the store database")
        features = (await self.settings()).experimental_features
        reader = read or register.on_disk(self.layout)
        store_dir = str(self.layout.store_dir)
        registrations = [
            await register.prepare(info, store_dir, features, reader, Known(self.db.drv_hashes)) for info in infos
        ]
        if report is not None:
            for registration in registrations:
                for warning in registration.warnings:
                    await report(Verbosity.WARN, warning)
        return registrations

    async def add_placed(self, files: Iterable[add.PlacedFile]) -> None:
        """Make the staged *files* valid, in one registration. The caller roots them."""
        if not self.keeps_files:
            raise NoFiles(f"store {self._name} keeps no files on this machine, so it takes no placed files: only a NAR")

        async def register_all(
            registrations: list[register.Registration], synced: bool, links: Sequence[tuple[int, str]]
        ) -> None:
            await self._register(registrations, synced=synced, links=links)

        await add.add_placed(self, files, register_all)

    async def sync_files(self) -> None:
        """``syncfs`` on the store's file system. An :exc:`OSError` also ends :attr:`background_sync`.

        Linux tells of the lost write only here: a pynixd that opens the store directory later does not hear of it.
        """
        try:
            await anyio.to_thread.run_sync(sync_filesystem, self.layout.real_store_dir)
        except OSError:
            if self.background_sync is not None:
                try:
                    await self.background_sync.fail()
                except DatabaseError:
                    # The next step tries again.
                    log.warning("background_sync_not_blocked", store=self._name, exc_info=True)
            raise

    async def _register(
        self,
        registrations: list[register.Registration],
        optimise: Sequence[str] = (),
        *,
        synced: bool,
        moved: Mapping[str, BucketNar] | None = None,
        links: Sequence[tuple[int, str]] = (),
    ) -> None:
        settings = await self.settings()
        # With `fsync-metadata = false` a crash can damage the database itself, so no row in it proves anything.
        remembered = not synced and self.keeps_files and settings.fsync_metadata
        unsynced = [registration.path for registration in registrations] if remembered else []
        if unsynced and not self.db.unsynced.usable:
            # Nothing would remember them, so they are on the disk before their row.
            await self.sync_files()
            unsynced = []
        if settings.sync_before_registering:
            # `registerValidPaths` (`local-store.cc:964`): the files reach the disk before SQLite says they are valid.
            await anyio.to_thread.run_sync(os.sync)

        def committed(_answer: None) -> None:
            for registration in registrations:
                self._on_change(StorePath(path=registration.path))
            if optimise and self.optimiser is not None:
                self.optimiser.wake()
            self.db.drv_hashes.note(register.remember_hashes(registrations))

        rows = await self.db.links.beside(links)
        await self.db.nix.register_valid_paths(registrations, optimise, unsynced, committed, moved, rows)

    async def add_signatures(self, path: str, sigs: Iterable[Signature]) -> None:
        """``LocalStore::addSignatures`` (``local-store.cc:1583``): merge *sigs* into the path's signature set.

        NIX-DEFECT (#23): Nix reads the path with ``queryPathInfoInternal``, which
        returns a null pointer for an invalid path (``local-store.cc:772``), and
        ``addSignatures`` dereferences it at ``local-store.cc:1592``. The daemon
        worker segfaults and the connection dies with no error. pynixd raises
        :exc:`RegistrationError` instead; Lillecarl/nix holds the report.
        """
        if not self.writes:
            raise RuntimeError(f"store {self._name}: this engine only reads the store, so pynixd signs no path")
        if not self.writable:
            raise RuntimeError(f"store {self._name}: pynixd cannot write the store database")
        sigs = list(sigs)

        def committed(is_valid: bool) -> None:
            if is_valid:
                self.invalidate_path_info_cache_for(path)

        async def merge() -> bool:
            return await self.db.nix.add_signatures(path, sigs, committed)

        if not await self.content.signed(path, sigs, merge):
            raise register.RegistrationError(
                f"cannot add signatures to '{magenta(path)}': it is not a valid store path"
            )

    async def register_drv_output(
        self, drv: str, output_name: str, out_path: str, sigs: Iterable[Signature], *, by_path: bool
    ) -> None:
        """``LocalStore::registerDrvOutput`` (``local-store.cc:664``): record one build-trace entry.

        *drv* keys the table this store's Nix reads: with *by_path* the
        derivation's base name in ``BuildTraceV3``, else the derivation's hash in
        ``Realisations``. An id already present with another output path raises,
        as Nix does. A realisation carries no path info, so nothing is forgotten.
        """
        self._require_trace_writes()
        if self.lower is not None and by_path in self.lower.realisations:
            # `LocalOverlayStore::registerDrvOutput` (`local-overlay-store.cc:82`): the lower realisation first.
            found = await self.lower.engine.query_realisation(drv, output_name, by_path=by_path)
            if found is not None:
                lower_path, lower_sigs = found
                await self.db.nix.register_drv_output(drv, output_name, str(lower_path), lower_sigs, by_path=by_path)
        await self.db.nix.register_drv_output(drv, output_name, out_path, sigs, by_path=by_path)

    def _require_trace_writes(self) -> None:
        if not self.writes:
            raise RuntimeError(
                f"store {self._name}: this engine only reads the store, so pynixd registers no realisation"
            )
        if not self.writable:
            raise RuntimeError(f"store {self._name}: pynixd cannot write the store database")

    async def build_trace_after(self, row: int, limit: int, *, by_path: bool) -> list[register.TraceEntry]:
        """The next *limit* entries of this store's own table after the id *row*, and none of :attr:`lower`'s."""
        return await self.db.nix.traces_after(row, limit, by_path=by_path)

    async def sign_build_trace(self, signed: Sequence[register.TraceEntry], *, by_path: bool) -> int:
        """Merge the signatures of *signed* into their rows; how many were still there, with the same path."""
        self._require_trace_writes()
        return await self.db.nix.sign_traces(signed, by_path=by_path)

    async def add_build_log(self, drv: str, log: bytes | Iterable[bytes]) -> None:
        """``LocalStore::addBuildLog`` (``local-store.cc:1645``): record *drv*'s build log under ``logDir``.

        *drv* is the derivation's base name, as the wire carries it. The write
        touches no database, so it reads no :attr:`writable`: like a root, it needs
        the file system, and the router gates the route. *log* may come in pieces, which the worker thread reads
        and compresses one at a time.
        """
        await self.content.put_log(drv, log)

    async def optimise_store(
        self, *, hold: Callable[[str], Awaitable[None]], report: Report | None = None
    ) -> optimise.OptimiseStats:
        """``LocalStore::optimiseStore`` (``optimise-store.cc``): hard-link identical store files into ``.links``.

        *hold* is the session's ``addTempRoot``. Nix takes a temporary root on
        each path before it reads it, so a concurrent collector does not remove
        a path mid-walk. The daemon's collector (op 20) reads the same temproots
        files, so the hold protects against it too. *report* gets the summary
        line Nix prints (``optimise-store.cc:328``).
        """
        if not self.writes:
            raise RuntimeError(f"store {self._name}: this engine only reads the store, so pynixd optimises no store")
        if not self.writable:
            raise RuntimeError(f"store {self._name}: pynixd cannot write the store")
        return await self.content.optimise(hold=hold, report=report)

    async def contents_good(self, path: str) -> bool:
        """``Worker::pathContentsGood`` (``worker.cc:553``) without its cache and its lines.

        A path whose files are gone answers ``False``, as the null accessor does there. A null ``narHash`` is good.
        """
        info = await self.query_path_info(path)
        if info is None:
            return False
        return await self.content.contents_good(path, parse_any_sha256(str(info.info.nar_hash)))

    async def check_after_unclean_stop(
        self, since: int | None = None, progress: Progress = lambda _done, _total: None
    ) -> tuple[list[str], list[str]] | None:
        """Repair what a stop part way through a write left (:meth:`Content.recover`): the removed and the kept paths."""
        return await self.content.recover(since, progress)

    async def verify_store(self, *, check_contents: bool, report: Report, repair: Repair | None = None) -> bool:
        """``LocalStore::verifyStore`` (``local-store.cc:1380``): cross-check the database and the store directory.

        It holds the big garbage-collector lock for reading, so the collector
        cannot remove a path mid-walk. A valid path the directory lost is
        removed from the database when its referrers can go too. With
        *check_contents* each ``.links`` entry and each valid path is re-hashed.
        It returns whether it found an error. *report* gets each line Nix
        prints, at Nix's level, in Nix's order.

        It writes without *check_contents* (it invalidates a lost path), so it
        needs a writable store. *repair* is ``Store::repairPath``, which raises
        :exc:`RepairError`; with it, a modified link goes, and a lost or modified
        path is repaired.
        """
        if not self.writes:
            raise RuntimeError(f"store {self._name}: this engine only reads the store, so pynixd verifies no store")
        if not self.writable:
            raise RuntimeError(f"store {self._name}: pynixd cannot write the store database")
        await report(Verbosity.INFO, "reading the Nix store...")
        gc_lock = await anyio.to_thread.run_sync(verify.open_gc_lock, self.layout.state_dir)
        try:
            if not await anyio.to_thread.run_sync(verify.try_gc_lock_shared, gc_lock):
                await report(Verbosity.INFO, "waiting for the big garbage collector lock...")
                await anyio.to_thread.run_sync(verify.wait_gc_lock_shared, gc_lock)
            in_dir = await self.content.present()
            await report(Verbosity.INFO, "checking path existence...")
            done: set[str] = set()
            valid: set[str] = set()
            errors = False
            for path in await self.query_all_valid_paths():
                errors = await self._verify_path(path, in_dir, done, valid, report, repair) or errors
            if check_contents:
                errors = await self.content.check_links(report, repair=repair is not None) or errors
                errors = await self._check_store_hashes(valid, report, repair) or errors
            return errors
        finally:
            await _release_gc_lock(gc_lock)

    @property
    def gc_waits_for(self) -> str | None:
        """All of :attr:`gc_waits`, or ``None`` when a collection may delete."""
        return " and ".join(sorted(self.gc_waits)) or None

    async def collect_garbage(
        self, options: collect.GCOptions, *, settings: collect.GCSettings, report: Report
    ) -> collect.GCResults:
        """``LocalStore::collectGarbage`` (``gc.cc:356``): the lock, the roots socket, then the walk.

        A process that adds a temporary root while the lock is held gives it
        to the socket, pynixd's own sessions included, so the socket serves
        for the whole walk. *report* gets each line Nix prints.
        """
        if not self.writes:
            raise RuntimeError(f"store {self._name}: this engine only reads the store, so pynixd collects no garbage")
        if not self.writable:
            raise RuntimeError(f"store {self._name}: pynixd cannot write the store database")
        if self.gc_elsewhere:
            raise CollectedElsewhere(self._name)
        if self.gc_waits_for is not None and options.action in _DELETES:
            raise CollectionsWait(self._name, self.gc_waits_for)
        results = await self._collect(options, settings=settings, report=report)
        await self.content.collected(report)
        return results

    async def _collect(
        self, options: collect.GCOptions, *, settings: collect.GCSettings, report: Report
    ) -> collect.GCResults:
        if options.paths is not None and not options.paths:
            return collect.GCResults()
        state_dir = self.layout.state_dir
        if options.action in _DELETES:
            await anyio.to_thread.run_sync(collect.delete_path, state_dir / "db" / "reserved", None)
        gc_lock = await anyio.to_thread.run_sync(verify.open_gc_lock, state_dir)
        try:
            if not await anyio.to_thread.run_sync(collect.try_gc_lock_exclusive, gc_lock):
                await report(Verbosity.INFO, "waiting for the big garbage collector lock...")
                await anyio.to_thread.run_sync(collect.wait_gc_lock_exclusive, gc_lock)
            await anyio.to_thread.run_sync(collect.sync_point, collect.SYNC_AFTER_LOCK)
            server = collect.RootsServer(str(self.layout.store_dir), report)
            outcome: collect.GCResults | Exception
            async with anyio.create_task_group() as tg:
                await tg.start(server.serve, state_dir / GC_SOCKET_PATH)
                try:
                    outcome = await Collection(self, options, settings, server, report).run()
                # Raised outside the group, so a caller sees Nix's error and not a group around it.
                except Exception as exc:  # noqa: BLE001 -- re-raised below
                    outcome = exc
                tg.cancel_scope.cancel()
            if isinstance(outcome, Exception):
                raise outcome
            return outcome
        finally:
            await _release_gc_lock(gc_lock)

    async def _verify_path(
        self,
        path: StorePath,
        in_dir: set[str],
        done: set[str],
        valid: set[str],
        report: Report,
        repair: Repair | None = None,
    ) -> bool:
        """``LocalStore::verifyPath`` (``local-store.cc:1518``): one path, its referrers first, then itself."""
        key = path.path
        if key in done:
            return False
        done.add(key)
        if path.name in in_dir:
            valid.add(key)
            return False
        # The path is gone from the directory. Invalidate it only when every
        # referrer can go too; a valid referrer keeps it, and that is an error.
        errors = False
        can_invalidate = True
        for referrer in await self.query_referrers(key):
            if referrer.path == key:
                continue
            errors = await self._verify_path(referrer, in_dir, done, valid, report, repair) or errors
            if referrer.path in valid:
                can_invalidate = False
        if can_invalidate:
            await report(Verbosity.INFO, f"path '{key}' disappeared, removing from database...")
            await self.content.lost(key, partial(self.invalidate_path, key))
            return errors
        await report(Verbosity.ERROR, f"path '{key}' disappeared, but it still has valid referrers!")
        if repair is None:
            return True
        try:
            await repair(key)
        except verify.RepairError as e:
            await report(Verbosity.WARN, f"{WARNING_PREFIX}{e}")
            return True
        return errors

    async def invalidate_path(self, path: str) -> None:
        """Remove *path*'s row, and tell the cache above the engine."""
        await self.db.nix.invalidate_path(path, lambda _: self.invalidate_path_info_cache_for(path))

    async def _check_store_hashes(self, valid: set[str], report: Report, repair: Repair | None = None) -> bool:
        """The store-hash pass of ``verifyStore`` (``local-store.cc:1415``): a modified path is an error.

        A path whose hash matches gets a missing hash or a zero size filled in,
        as Nix does. A read that fails on a still-valid path is an error.
        """
        await report(Verbosity.INFO, "checking store hashes...")
        errors = False
        # `StorePathSet` order: by base name.
        for key in sorted(valid, key=lambda p: p.rsplit("/", 1)[-1]):
            try:
                info = await self.query_path_info(key)
                if info is None:
                    errors = True
                    continue
                await report(Verbosity.TALKATIVE, f"checking contents of '{key}'")
                current_hex, current_size = await self.content.hash_of(key)
            except (OSError, BucketObjectGone, BucketObjectDamaged) as exc:
                # Nix logs its own `Error` here (`logError`); an OSError's text
                # is not Nix's, so only the level and the prefix match.
                if await self.is_valid_path_uncached(key):
                    await report(Verbosity.ERROR, f"error: {exc}")
                else:
                    await report(Verbosity.WARN, f"warning: {exc}")
                errors = True
                continue
            stored = str(info.info.nar_hash)
            if stored != verify.NULL_SHA256_HEX and stored != current_hex:
                expected, got = (f"sha256:{nix32_encode(bytes.fromhex(h))}" for h in (stored, current_hex))
                await report(Verbosity.ERROR, f"path '{key}' was modified! expected hash '{expected}', got '{got}'")
                if repair is None:
                    errors = True
                    continue
                try:
                    await repair(key)
                except verify.RepairError as e:
                    # `logError` of the `Error` the store-hash loop catches (`local-store.cc:1468`).
                    await report(Verbosity.ERROR, show_error(str(e)))
                    errors = True
                continue
            final_hash, final_size = stored, info.info.nar_size
            if stored == verify.NULL_SHA256_HEX:
                await report(Verbosity.INFO, f"fixing missing hash on '{key}'")
                final_hash = current_hex
            if info.info.nar_size == 0:
                await report(Verbosity.INFO, f"updating size field on '{key}' to {current_size}")
                final_size = current_size
            if (final_hash, final_size) != (stored, info.info.nar_size):
                await self._fill_hashes(key, nar_hash=bytes.fromhex(final_hash), nar_size=final_size)
        return errors

    async def _fill_hashes(self, path: str, *, nar_hash: bytes, nar_size: int) -> None:
        await self.db.nix.update_path_hashes(
            path, nar_hash=nar_hash, nar_size=nar_size, committed=lambda _: self.invalidate_path_info_cache_for(path)
        )


def _forget_nothing(_path: StorePath) -> None:
    """A lower store changes no path the cache above the engine holds."""


def lower_store(
    layout: StoreLayout,
    kind: LowerKind,
    *,
    read_config: Callable[[], Awaitable[Mapping[str, Any]]],
    name: str,
) -> Lower:
    """The read-only store at *layout*, read with the upper store's settings."""
    engine = StoreEngine(layout, writes=False, read_config=read_config, on_change=_forget_nothing, name=name)
    return Lower(engine, kind)
