"""EngineStore: pynixd's engine as a store, with its parts, their lifetime and their one writer.

`LocalDBStore` holds one and routes each operation between it and the daemon
(`docs/design/store-architecture.md`, step 9).
"""

from __future__ import annotations

import contextlib
import functools
import os
import time
from typing import TYPE_CHECKING, Any

import anyio
import anyio.to_thread
import structlog

from nix_daemon_protocol.protocol import GCAction, Verbosity
from pynixd_store import collect, unclean
from pynixd_store.autogc import AutoGC, free_space
from pynixd_store.bucket_content import BucketContent
from pynixd_store.create_store import check_read_only_store, open_local_store
from pynixd_store.drv_parser import drv_bytes
from pynixd_store.engine import StoreEngine, hashes_self_reference_positions, lower_store
from pynixd_store.errors import PynixdError
from pynixd_store.local_store_db import LocalStoreDB
from pynixd_store.lower import LowerKind
from pynixd_store.nix_config import nix_environment, read_nix_config
from pynixd_store.overlay import OverlayContent, check_mount
from pynixd_store.source import Pieces

from .. import store as store_package
from ..exceptions import OpNotImplementedError
from ..session import current, detached
from ..write_router import Dump, Write, WriteClient, WriteRouter
from .abilities import Unsupported
from .base import Store
from .daemon_writes import DaemonWrites
from .local_daemon import LocalStore
from .no_daemon import NoDaemonStore

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, AsyncIterator, Awaitable, Iterable, Mapping, Set as AbstractSet

    from nix_daemon_protocol.signature import Signature
    from nix_daemon_protocol.valid_path_info import ValidPathInfo
    from nix_daemon_protocol.wire_ops import WireRequest
    from pynixd_store.add import ImportSettings
    from pynixd_store.drv_parser import Derivation
    from pynixd_store.local_store_db import SyncReader
    from pynixd_store.source import Source
    from pynixd_store.temp_roots import RootWriter

    from ..config import LocalSocketStoreSpec
    from ..connection import Connection
    from ..op_routes import OpRoute
    from ..serde import StorePath

log = structlog.get_logger(__name__)


async def _auto_gc_report(level: Verbosity, text: str) -> None:
    """An auto-GC has no client to tell: its lines go to the log."""
    log.debug("auto_gc_line", level=level.name, text=text)


class EngineStore(Store):
    """The engine of one store (`StoreEngine`): its catalog, its content, its lower part, and the writer over them.

    The host (`LocalHost`) is this machine's side of the store: its nix.conf, its Nix version, its temporary roots,
    its path-info cache, and the daemon client when the mode runs a daemon. The engine store holds the host's
    lifetime, and the engine opens inside it: the daemon creates the database, and `open_local_store` reads the
    Nix version that the host learns as it starts.
    """

    def __init__(self, spec: LocalSocketStoreSpec, routes: Mapping[int, OpRoute]) -> None:
        super().__init__(spec)
        #: Who answers, and whether the storage may change (`pynixd/store_mode.py`).
        self.mode = spec.mode
        self.host: LocalStore | NoDaemonStore = (LocalStore if self.mode.has_daemon else NoDaemonStore)(spec)
        # One cache: an engine write forgets the entry that a daemon answer reads.
        self.path_info_cache = self.host.path_info_cache
        self.layout = self.host.layout
        self._postgres = spec.postgres
        #: The binary cache that holds the NARs of a bucket store (`LocalSocketStoreSpec.bucket`).
        self.bucket = spec.bucket.to_store(f"{self.store_id}-bucket") if spec.bucket is not None else None

        def read_config() -> Awaitable[Mapping[str, Any]]:
            return read_nix_config(spec.nix_bin, nix_environment(self.layout, spec.environment))

        if self.bucket is not None:
            self.engine: StoreEngine = StoreEngine(
                self.layout,
                writes=self.mode.pynixd_writes,
                read_config=read_config,
                on_change=self.forget_path_info,
                name=str(self.store_id),
                roots=self.host.root_writer,
                content=BucketContent(self.layout, self.bucket, name=str(self.store_id)),
            )
        else:
            lower = None
            content = None
            if self.layout.overlay is not None:
                lower = lower_store(
                    self.layout.overlay.lower, LowerKind.OVERLAY, read_config=read_config, name=f"{self.store_id} lower"
                )
                content = OverlayContent(self.layout)
            elif self.layout.lower is not None:
                lower = lower_store(
                    self.layout.lower, LowerKind.FARM, read_config=read_config, name=f"{self.store_id} lower"
                )
            self.engine = StoreEngine(
                self.layout,
                writes=self.mode.pynixd_writes,
                read_config=read_config,
                on_change=self.forget_path_info,
                name=str(self.store_id),
                roots=self.host.root_writer,
                content=content,
                lower=lower,
            )
        #: Each layer's big lock (`open_local_store`), held shared while a store with no daemon is open.
        self._big_locks: list[int] = []
        #: Held for each write of `unclean.MARKER`; `None` while this store keeps no marker.
        self._marker_lock: anyio.Lock | None = None
        #: Who writes: the engine or the daemon (`write_router.py`).
        self.router = WriteRouter(
            routes,
            self.engine,
            DaemonWrites(self.host),
            str(self.store_id),
            self.add_path_info,
            # `min-free` measures this machine's disk, which holds none of a bucket store's paths.
            new_auto_gc=None
            if self.bucket is not None
            else lambda: AutoGC(free=self._free_space, collect=self._auto_collect, spawn=self._background.spawn),
        )

    async def _free_space(self) -> int:
        return await anyio.to_thread.run_sync(free_space, str(self.layout.real_store_dir))

    async def _auto_collect(self, max_freed: int, overrides: Mapping[str, str]) -> None:
        """The collection of `autoGC` (`gc.cc:1077`): the dead paths, until *max_freed* bytes are gone."""
        await self.engine.collect_garbage(
            collect.GCOptions(GCAction.DELETE_DEAD, max_freed=max_freed),
            settings=await self.engine.gc_settings(overrides),
            report=_auto_gc_report,
        )

    @property
    def root_writer(self) -> RootWriter:
        """The host's writer, which the engine shares: one per state directory."""
        return self.host.root_writer

    @property
    def db(self) -> LocalStoreDB:
        """The engine's database. `start` replaces it; a start that fails before then still reaches `close`."""
        return self.engine.db

    async def read_derivation(self, drv_store_path: StorePath | str) -> Derivation | None:
        """The engine's parse of the file; the daemon reads one the engine cannot, when the mode runs one."""
        parsed = await self.engine.read_derivation(str(drv_store_path))
        if parsed is not None or not self.mode.has_daemon:
            return parsed
        return await self.host.read_derivation(drv_store_path)

    # ── Nix's store methods, over the engine ─────────────────────────

    def _session_reader(self) -> SyncReader | None:
        """The session's synchronous reader when it reads this store's database, else `None`.

        A session opens its reader on the local store. A backend that answers for that session, a path
        `ctx.output_locations` maps to it, reads its own database through the pool (nixidae/nixidae#1358).
        """
        client = current().client
        reader = client.sync_reader if client is not None else None
        return reader if reader is not None and reader.db_path == self.db.db_path else None

    async def is_valid_path(self, path: StorePath) -> bool:
        """`isValidPath`. The session's synchronous reader answers when it can: it skips the `aiosqlite` thread
        hop, which is most of the cost, and one build asks once for each derivation of its closure."""
        return await self.engine.is_valid_path(str(path), reader=self._session_reader())

    async def query_path_info(self, path: StorePath) -> ValidPathInfo | None:
        """`queryPathInfo`: the engine's database, never the path-info cache.

        Another process writes the same database: the host's daemon on a node
        that shares the host's `/nix`, and its collector deletes paths this
        process never hears of. A cached entry then answers valid for up to
        300 s for a path that is gone (nixkube's `ciStoreServer` guest test,
        2026-11-28). The session reader answers in microseconds, so the cache
        buys nothing here.
        """
        return await self.engine.query_path_info(str(path), reader=self._session_reader())

    async def query_path_infos(self, paths: Iterable[StorePath]) -> list[ValidPathInfo]:
        """The info of each of *paths* the store holds: the database, never the path-info cache."""
        names = [str(path) for path in paths]
        return await self.engine.query_path_infos(names) if names else []

    async def query_valid_paths(self, paths: Iterable[StorePath], *, substitute: bool = False) -> set[StorePath]:
        """`queryValidPaths` without substitution: the engine holds no substituter, the goals do."""
        if substitute:
            raise Unsupported(f"store {self.store_id} substitutes nothing itself: the goals substitute")
        return await self.engine.query_valid_paths(str(path) for path in paths)

    async def query_path_from_hash_part(self, hash_part: str) -> StorePath | None:
        """`queryPathFromHashPart` (`local-store.cc:958`)."""
        return await self.engine.query_path_from_hash_part(hash_part)

    async def query_all_valid_paths(self) -> set[StorePath]:
        """`queryAllValidPaths`."""
        return await self.engine.query_all_valid_paths()

    async def query_referrers(self, path: StorePath) -> set[StorePath]:
        """`queryReferrers`."""
        return await self.engine.query_referrers(str(path))

    async def query_valid_derivers(self, path: StorePath) -> set[StorePath]:
        """`queryValidDerivers`."""
        return await self.engine.query_valid_derivers(str(path))

    async def query_closure(self, paths: Iterable[StorePath]) -> set[StorePath]:
        return await self.engine.query_closure(str(path) for path in paths)

    async def query_closure_with_info(self, paths: Iterable[StorePath]) -> list[ValidPathInfo]:
        return await self.engine.query_closure_with_info(str(path) for path in paths)

    async def query_closure_sizes(self, paths: Iterable[StorePath]) -> dict[StorePath, int]:
        """From the database alone: a placement asks once per build, and needs no info but the size."""
        return await self.engine.query_closure_sizes([str(path) for path in paths])

    async def query_path_from_nar_hash(self, nar_hash: str) -> StorePath | None:
        """The database's index, or `None` when pynixd reads no database."""
        if not self.engine.db.active:
            return None
        return await self.engine.query_path_from_nar_hash(nar_hash)

    async def find_roots(self) -> list[tuple[str, str]]:
        """`findRoots`, uncensored (`gc.cc:319`): each link and the path it names.

        As on the daemon route (`find_roots` of `DaemonStore`), the host's idle
        pooled workers go first: each holds a temporary root for each path it
        took, which no client holds. Nix tidies in the walk; pynixd only with `pynixd_writes`.
        """
        await self.host.retire_idle_connections()
        return await self.engine.find_roots(tidy=self.mode.pynixd_writes)

    async def contents_good(self, path: str) -> bool:
        """`Worker::pathContentsGood` (`worker.cc:553`) without its cache and its lines."""
        return await self.engine.contents_good(path)

    async def import_settings(self) -> ImportSettings:
        """What `addToStore` reads of this store's Nix settings. Read once, as the daemon reads them."""
        return await self.engine.settings()

    async def nar_pieces(self, path: StorePath) -> AsyncGenerator[bytes]:
        """The NAR of *path*, as the engine holds it (`StoreEngine.nar_pieces`)."""
        async with contextlib.aclosing(self.engine.nar_pieces(path)) as pieces:
            async for piece in pieces:
                yield piece

    # ── Writes, through the router ─────────────────────────────────

    async def add_to_store(
        self, info: ValidPathInfo, source: Source, *, repair: bool = False, dont_check_sigs: bool = False
    ) -> None:
        """Op 39 on the route the router picks: the engine or the daemon."""
        write = Write(op="AddToStoreNar", repair=repair, info=info)
        with detached():
            await self.router.add_to_store(write, source, dont_check_sigs=dont_check_sigs, client=WriteClient())

    async def add_multiple_to_store(
        self,
        count: int,
        paths: AsyncIterator[tuple[ValidPathInfo, Source]],
        *,
        repair: bool = False,
        dont_check_sigs: bool = False,
    ) -> None:
        """Op 44 on the route the router picks: the engine, the daemon, or the engine with the daemon per path."""
        write = Write(op="AddMultipleToStore", repair=repair)
        with detached():
            await self.router.add_multiple_to_store(
                write, count, paths, dont_check_sigs=dont_check_sigs, client=WriteClient()
            )

    async def add_text_to_store(self, name: str, text: str, references: AbstractSet[str]) -> str:
        """`Store::addTextToStore`: an AddToStore of `text:sha256`, on that op's route."""

        async def body() -> AsyncIterator[bytes]:
            yield drv_bytes(text)

        async def unsigned(info: ValidPathInfo, conn: Connection | None) -> ValidPathInfo:
            return info

        with detached():
            async with Pieces(body()) as source:
                info = await self.router.add_to_store_from_dump(
                    Write(op="AddToStore", dump=Dump(name, "text:sha256", frozenset(references))),
                    source,
                    client=WriteClient(),
                    sign=unsigned,
                )
        return str(info.path)

    async def add_signatures(self, path: StorePath, sigs: Iterable[Signature]) -> None:
        """AddSignatures (op 37) on the route the router picks."""
        await self.router.add_signatures(str(path), sigs)

    async def register_valid_paths(self, infos: Iterable[ValidPathInfo]) -> None:
        """Make *infos* valid in Nix's own tables, as `LocalStore::registerValidPaths` does.

        Only a store with `pynixd_writes` on may call this (`StoreEngine.register_valid_paths`).
        """
        await self.engine.register_valid_paths(infos)

    # The wire of an engine store: `LocalDBStore` routes each operation, and sends the daemon's to the host.

    async def create_conn(self) -> Connection:
        return await self.host.create_conn()

    async def call(
        self,
        request: WireRequest,
        suppress_last: bool = False,
        raise_on_error: bool = False,
        skip_probe: bool = False,
    ) -> Any:
        return await self.host.call(
            request, suppress_last=suppress_last, raise_on_error=raise_on_error, skip_probe=skip_probe
        )

    async def execute(self, request: WireRequest, suppress_last: bool = False, skip_probe: bool = False) -> Any:
        """Not served: `LocalDBStore.execute` routes each operation to the engine or to the daemon."""
        raise OpNotImplementedError(f"{type(self).__name__} does not serve {type(request).__name__}")

    # ── The lifetime ───────────────────────────────────────────────

    def refuses_a_database(self) -> str | None:
        """Why this store must not use SQLite, or `None` when it may.

        Only the store URI can answer this, and pynixd builds the managed
        daemon's URI itself -- `StoreLayout.daemon_arguments` passes `--store
        <root>` for a chroot store and nothing at all for a relocated one, and
        both are a plain local store. `extra_args` is the one way a different
        store reaches the daemon, because it is appended after those arguments
        and a later `--store` wins.
        """
        overlay = next((arg for arg in self.host.extra_args if "local-overlay" in arg), None)
        if overlay is not None:
            return (
                f"the daemon is started with {overlay!r}; the store spec's `overlay` names an overlay "
                f"store, so that pynixd reads the lower store too"
            )
        return None

    @contextlib.asynccontextmanager
    async def _run(self) -> AsyncIterator[None]:
        """The host's lifetime holds the engine's: the database opens after the daemon creates it.

        An overlay's mount is checked first, as Nix checks it when it opens the store
        (`local-overlay-store.cc:49`). The daemon checks it per connection, so it starts, and each probe of
        its socket fails until `_DAEMON_START_TIMEOUT`: measured 30 s.
        """
        await anyio.to_thread.run_sync(check_mount, self.layout)
        async with self.host, super()._run():
            yield

    async def start(self, sync_paths: bool = True) -> None:
        """Open the store database. The host is running."""
        if self.bucket is not None:
            await self.bucket.start()
        refusal = self.refuses_a_database()
        if refusal is not None:
            log.warning("local_store_db_refused", store_id=str(self.store_id), reason=refusal)
            self.engine.db = LocalStoreDB.inactive(self.layout)
        else:
            if self.mode.read_only:
                await anyio.to_thread.run_sync(check_read_only_store, self.layout)
            elif not self.mode.has_daemon:
                # A daemon opens its store when it starts; with none, pynixd opens it. An overlay
                # opens its lower store as a plain local store, which makes it (`local-overlay-store.cc:50`).
                config = await self.engine.nix_config()
                layouts = [self.layout]
                if self.engine.lower is not None and self.engine.lower.makes_store:
                    layouts.append(self.engine.lower.layout)
                sqlite = self._postgres is None
                for layout in layouts:
                    self._big_locks.append(
                        await anyio.to_thread.run_sync(
                            functools.partial(open_local_store, layout, config, self.host.nix_version, sqlite=sqlite)
                        )
                    )
            if self._postgres is not None:
                self.engine.db = await store_package.open_postgres_db(self._postgres, self.layout)
            else:
                self.engine.db = await LocalStoreDB.open(self.layout)
            lower = self.engine.lower
            if lower is not None and self.engine.db.active:
                if await lower.open():
                    if lower.kind is LowerKind.FARM:
                        log.info("lower_store_loaded", store_id=str(self.store_id), paths=len(lower.names))
                elif lower.kind is LowerKind.FARM:
                    raise PynixdError(f"store {self.store_id}: the lower store's database does not open")
                else:
                    # The upper database alone would call each lower path invalid.
                    log.warning("lower_store_db_unavailable", store_id=str(self.store_id))
                    await self.engine.db.close()
                    self.engine.db = LocalStoreDB.inactive(self.layout)
        self.engine.hashes_self_reference_positions = hashes_self_reference_positions(self.host.nix_version)
        if self.engine.writes and self.engine.writable and self.engine.db.active and not self.mode.read_only:
            await self._check_unclean_stop()
            self._marker_lock = anyio.Lock()
            self._background.spawn(self._heartbeat)
        self.db.start(self._background)

    async def _check_unclean_stop(self) -> None:
        """After a run with no clean stop, the paths it registered last are hashed again (`pynixd_store.unclean`)."""
        state_dir = self.layout.state_dir
        last = await anyio.to_thread.run_sync(unclean.last_heartbeat, state_dir)
        if last is not None:
            since = max(0, last - unclean.WRITEBACK_MARGIN)
            started = time.monotonic()
            removed, kept = await self.engine.check_after_unclean_stop(since)
            log.warning(
                "unclean_stop_checked",
                store_id=str(self.store_id),
                since=since,
                removed=removed,
                kept=kept,
                seconds=round(time.monotonic() - started, 2),
            )
            for path in kept:
                log.error("unclean_stop_damaged_path_kept", store_id=str(self.store_id), path=path)
        await anyio.to_thread.run_sync(unclean.beat, state_dir, int(time.time()))

    async def _heartbeat(self) -> None:
        while True:
            await anyio.sleep(unclean.HEARTBEAT_SECONDS)
            lock = self._marker_lock
            if lock is None:
                return
            async with lock:
                if self._marker_lock is None:
                    return
                try:
                    await anyio.to_thread.run_sync(unclean.beat, self.layout.state_dir, int(time.time()))
                except OSError:
                    log.exception("unclean_marker_not_written", store_id=str(self.store_id))

    async def close(self) -> None:
        """Close the SQLite databases, and let go of the big lock. A clean stop: the marker goes."""
        lock, self._marker_lock = self._marker_lock, None
        if lock is not None:
            with anyio.CancelScope(shield=True):
                async with lock:
                    await anyio.to_thread.run_sync(unclean.clear, self.layout.state_dir)
        await self.db.close()
        if self.engine.lower is not None:
            await self.engine.lower.close()
        if self.bucket is not None:
            await self.bucket.close()
        # The lock file is a regular file: its close may flush on a network mount. Teardown, so shielded.
        with anyio.CancelScope(shield=True):
            while self._big_locks:
                await anyio.to_thread.run_sync(os.close, self._big_locks.pop())
