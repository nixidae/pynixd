"""pynixd's queries of the local Nix store database.

A caller reads with :meth:`fetchone` and :meth:`fetchall`, and writes with :meth:`execute`,
:meth:`executemany` and :meth:`run_write`. None of them hands out the connection of the writes. The backend
(:class:`sqlite_db.SqliteBackend`) holds the connections; no driver is imported here.

Reference updates are batched writes into pynixd's own access table:
heads only, never closures. Marking one path used to touch its whole
transitive closure -- tens of thousands of rows in one write transaction
against the daemon's own database, every few seconds -- for paths nobody
observed. A row now means exactly "named in traffic"; anything untouched
resolves its age from ``registrationTime`` instead. The access tracker never
writes Nix's own tables: not even ``registrationTime``, which Nix writes once at
registration and ``nix path-info`` reports as the entry age. The one writer of
Nix's tables is ``store/register.py``, in an engine that writes.

If the database can't be opened (permissions, missing file, wrong schema),
logs a warning and becomes unavailable — callers fall back to the daemon.

pynixd also keeps tables of its own in this file. :mod:`db_migrations` owns their
schema and their version, and :meth:`~LocalStoreDB.open` migrates them. The two answers are
separate: :attr:`~LocalStoreDB.active` says that Nix's tables are readable, and :attr:`schema.usable`
says that pynixd's tables are at the version this pynixd knows. A store can
give the first and refuse the second, and then every fast path that reads
``ValidPaths`` still works.
"""

from __future__ import annotations

import os
import time
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass
from functools import partial
from itertools import batched
from typing import TYPE_CHECKING, Any, Final, Literal, Self

import anyio
import anyio.to_thread
import structlog

from .bucket_id_tables import BucketIdTables
from .bucket_nar_tables import BucketNarTables
from .database import READS_AT_ONCE, Backend, DatabaseBusy, DatabaseError, Params, Row, Session
from .db_migrations import SchemaState, apply_migrations
from .drv_hash_table import CLOSING_S, DrvHashTable
from .held_by_tables import HeldByTables
from .links_tables import LinkTables
from .nix_tables import NixTables
from .optimise_queue_tables import OptimiseQueueTables
from .soon_writes import SoonWrites
from .sql import SQLITE
from .sqlite_db import SQLITE_DEFAULTS, SqliteBackend, SqliteConnections, SyncReader as SyncReader
from .store_layout import StoreLayout
from .store_path import StorePath
from .uncut import cut_after
from .unsynced_tables import UnsyncedTables
from .write_lock import caller

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Awaitable, Callable, Collection, Coroutine, Iterable, Sequence
    from contextlib import AbstractAsyncContextManager, AbstractContextManager
    from pathlib import Path

    from nix_daemon_protocol.aliases import StorePathSet

    from .background import Background
    from .database import SyncSession, Write
    from .db_slots import DatabaseSlots
    from .root_labels import LabeledRoot
    from .sql import Statements

log = structlog.get_logger(__name__)

_TOUCH_CHUNK: Final = 200
"""The paths :meth:`LocalStoreDB.flush_references` touches in one transaction."""
_OUTDATED_CHUNK: Final = 5_000
"""The paths it asks about at once, with no lock held."""
TOUCH_RESOLUTION_S: Final = 300
"""How old the access time of a used path may get before a flush writes it again (:attr:`LocalStoreDB.touch_resolution_s`).

A client that builds names the same closure in every flush. With a write per flush, dynhetz wrote each page of the table
32 times in 25 s: 70 to 90 % of all it wrote to the database."""
_PRUNE_CHUNK: Final = 100
"""The rows :meth:`LocalStoreDB.prune_path_access` deletes in one transaction. 500 held the lock for up to 2 s on
dynhetz's disk, and 100 for up to 0.14 s."""
_PRUNE_PAUSE_S: Final = 0.1
"""Between two of them. A writer that waits for the lock asks SQLite every 100 ms at most, so a shorter gap can pass it by."""

_LAST_FLUSH_S: Final = 30.0
"""How long the flush of a stop may take, with its reads, its tries and the hashes of derivations."""
_LAST_WRITES_S: Final = 28.0
"""How long its writes wait for others: less, so that their error still names who has the lock."""

__all__ = ["DatabaseError", "LocalStoreDB", "RootStorage", "RootsReport", "Session", "SyncReader"]


MarkKind = Literal["runtime", "build"]
"""Which seed set a mark joins, and so which closure the flush expands.

``runtime`` is observed use: a path a client names. ``build`` is a decided
build: the derivation plus the inputs its request names. Both expand to
path lists at flush and upsert the same freshness column -- kind lives
only at gather time, in which CTE runs, never in what is stored. The
runtime walk stops at derivation boundaries, so pushing a derivation
around refreshes its head and never its build closure. Issue #65.
"""


@dataclass(frozen=True, slots=True)
class RootStorage:
    """The storage of a root, or of several together: full and exclusive path counts and bytes.

    Full counts everything the root keeps alive, shared or not;
    exclusive counts what no other root reaches. Both close over the
    same edges the liveness query walks, so the report reconciles with
    collection decisions instead of telling a second story.
    """

    full_paths: int = 0
    full_bytes: int = 0
    exclusive_paths: int = 0
    exclusive_bytes: int = 0


@dataclass(frozen=True, slots=True)
class RootAttribution:
    root: LabeledRoot
    storage: RootStorage


@dataclass(frozen=True, slots=True)
class GroupAttribution:
    """The storage of the roots of one group together."""

    name: str
    roots: int
    since: int | None
    """When its oldest root appeared."""
    storage: RootStorage


@dataclass(frozen=True, slots=True)
class RootsReport:
    roots: list[RootAttribution]
    groups: list[GroupAttribution]
    selected: RootStorage
    """What goes dead without the selected roots: the exclusive counts alone."""


_DEFAULT_REFERENCE_FLUSH_INTERVAL = 5.0


async def _touch(session: Session, *, paths: object) -> None:
    await session.execute(session.sql.path_access.touch, (paths,))


class LocalStoreDB:
    """The store database: pynixd's queries over the connections of its backend.

    Operation types implement their own DB logic via ``execute_db(db)``.
    :attr:`backend` holds the connections and everything that knows the engine.

    Use the async factory ``await LocalStoreDB.open(layout)`` to create. A
    caller that holds it for one block writes ``async with await
    LocalStoreDB.open(layout) as db:``, so it is closed on every way out.
    One left open keeps an aiosqlite thread alive, and the interpreter
    then cannot exit.
    """

    def __init__(
        self,
        db_path: Path | None,
        store_path: Path | None,
        read_only: bool,
        reference_flush_interval: float,
        *,
        immutable: bool = False,
        connections: SqliteConnections = SQLITE_DEFAULTS,
        backend: Backend | None = None,
    ) -> None:
        """*backend* holds a database that is not a file; without it, *db_path* names the SQLite file."""
        self.store_path = store_path
        self.read_only: bool = read_only or immutable
        self._backend: Backend | None = (
            backend
            if backend is not None or db_path is None
            else SqliteBackend(db_path, read_only=self.read_only, immutable=immutable, connections=connections)
        )
        self._synchronous: str | None = None
        self.reference_flush_interval = reference_flush_interval
        self.touch_resolution_s = TOUCH_RESOLUTION_S
        """The flush leaves an access time that is at most this old. The store lowers it for a short ``gc_max_age``."""
        self.flush_retry_seconds = 1.0
        """The first backoff of a flush the database refused; it doubles.

        A test sets 0. Patching :func:`anyio.sleep` instead hung CI: the loop is
        shared, and a leaked :meth:`flush_loop` spun on the patched sleep without
        yielding. nixidae/nixidae#1019."""

        self.pending_references: set[str] = set()
        """Seeds for runtime-closure expansion: full store paths named in
        traffic since the last flush.

        Seeds, not paths: the flush expands each seed over the runtime
        closure -- references transitively, never crossing a derivation
        boundary -- and upserts the union. A burst of queries names
        hundreds of seeds, not hundreds of thousands of paths, so
        queueing stays an in-memory set insert no matter the burst size.

        Plain strings, because two :class:`StorePath` classes reach this set and
        the SQL statement wants the text. :class:`pynixd_store.store_path.StorePath`
        keeps the path without the ``/nix/store/`` prefix and adds it back
        in :meth:`__str__`, and the wire :class:`StorePath` is a :class:`str` of the whole path.
        """
        self.pending_build_references: set[str] = set()
        """Seeds for build-closure expansion: decided derivations plus the
        inputs their requests name. The flush expands them over the build
        closure into the same access table runtime seeds reach: kind lives
        in which closure runs, never in what is stored. See :class:`MarkKind`.
        """

        self.flush_scope: anyio.CancelScope | None = None
        self._checkpoint_scope: anyio.CancelScope | None = None
        self._flush_ended: anyio.Event | None = None
        self._checkpoint_ended: anyio.Event | None = None

        self.schema: SchemaState = SchemaState(version=0, usable=False, reason="the schema was never checked")
        """The state of the tables pynixd owns. :meth:`~LocalStoreDB.open` replaces it.

        It starts unusable, so a :class:`LocalStoreDB` built by hand answers no query
        that needs one of those tables. :attr:`active` alone cannot say: it reports
        that Nix's own tables are readable, which is a different question.
        """

        self.soon = SoonWrites(self)
        """The statements of :meth:`execute_soon`."""

        self.nix = NixTables(self)
        """The queries and writes of Nix's own tables."""

        self.held_by = HeldByTables(self)
        """The paths a cold tier or a stable substituter holds."""

        self.bucket_nar = BucketNarTables(self)
        """Where a bucket store keeps the NAR of each path."""

        self.bucket_id = BucketIdTables(self)
        """The id of the bucket this catalog wrote."""

        self.links = LinkTables(self)
        """The ``.links`` entry of each inode."""

        self.optimise_queue = OptimiseQueueTables(self)
        """The valid paths the deferred optimise pass has still to link."""

        self.unsynced = UnsyncedTables(self)
        """The valid paths whose files may not be on the disk yet."""

        self.drv_hashes: DrvHashTable = DrvHashTable(self)
        """The proved hashes of the derivations, behind the memos of :mod:`drv_hash`."""

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.close()

    @classmethod
    def inactive(
        cls,
        layout: StoreLayout,
        *,
        reference_flush_interval: float = _DEFAULT_REFERENCE_FLUSH_INTERVAL,
    ) -> LocalStoreDB:
        """An instance that answers no query, for a store with no usable database.

        Three callers want this and each built it by hand: no database file,
        a database that would not open, and a store this class must not read
        at all (:obj:`EngineStore.refuses_a_database`).
        """
        return cls(
            db_path=None,
            store_path=layout.real_store_dir,
            read_only=True,
            reference_flush_interval=reference_flush_interval,
        )

    @property
    def backend(self) -> Backend:
        """The engine of this database; :exc:`DatabaseError` when the store has none."""
        if self._backend is None:
            raise DatabaseError("the store has no database")
        return self._backend

    @property
    def active(self) -> bool:
        return self._backend is not None

    @property
    def db_path(self) -> Path | None:
        """The SQLite file, or ``None`` for a database that is not one."""
        return self._backend.db_path if isinstance(self._backend, SqliteBackend) else None

    @property
    def slots(self) -> DatabaseSlots | None:
        """The connection slots of the SQLite file, or ``None`` for a database that is not one."""
        return self._backend.slots if isinstance(self._backend, SqliteBackend) else None

    @property
    def queues(self) -> dict[str, DatabaseSlots]:
        """What callers of the SQLite file wait for: ``pool``, a connection, and ``write``, the turn to write. Else empty."""
        backend = self._backend
        return {"pool": backend.slots, "write": backend.writers} if isinstance(backend, SqliteBackend) else {}

    @property
    def reads_at_once(self) -> int:
        """How many reads one pass may make at the same time (:attr:`Backend.reads_at_once`)."""
        # Without a database each read answers at once, and that is no reason to stop a pass.
        return READS_AT_ONCE if self._backend is None else self._backend.reads_at_once

    @property
    def sql(self) -> Statements:
        """The statements of this database, which the backend picks when it opens."""
        return SQLITE if self._backend is None else self._backend.sql

    @property
    def synchronous(self) -> str | None:
        """``pragma synchronous`` for a writing connection: ``NORMAL``, or ``OFF`` without ``fsync-metadata``
        (``local-store.cc:536``). ``None`` until the engine reads its settings; SQLite's default stands until then."""
        return self._synchronous

    @synchronous.setter
    def synchronous(self, mode: str | None) -> None:
        self._synchronous = mode
        if self._backend is not None:
            self._backend.synchronous = mode

    def sync_reader(self) -> SyncReader | None:
        """A read-only connection for one client session, or ``None`` when none.

        The caller owns it and closes it when the session ends. A store with
        no readable database gets ``None``, and every caller then keeps the
        pooled :mod:`aiosqlite` path. The connection is opened by the first query,
        and :class:`SyncReader` refuses and reports ``None`` from there if the store
        will not give one, so a store that only :mod:`aiosqlite` can read still
        answers every query over the pool.
        """
        return None if self._backend is None else self._backend.sync_reader()

    @asynccontextmanager
    async def connection(self) -> AsyncIterator[Session]:
        """A pooled connection for one block; a refusal of the database raises :exc:`DatabaseError`.

        For reads. A write goes in :meth:`execute` or :meth:`run_write`, after this block: it waits for the other
        writers.
        """
        async with self.backend.connection() as session:
            yield session

    async def run_write[T](
        self, name: str, write: Write[T], until: float | None = None, committed: Callable[[T], None] | None = None
    ) -> T:
        """:meth:`Backend.run_write`. The caller has no connection: it would wait for itself."""
        return await self.backend.run_write(name, write, until, committed)

    def execute(
        self, sql: str, params: Params = (), *, name: str | None = None, until: float | None = None
    ) -> Coroutine[Any, Any, int]:
        """Run one statement in a transaction of its own; the number of rows it changed.

        *name* is what the logs call the write, by default the caller's function. *until* as in :meth:`Backend.run_write`.
        A statement that has SQLite's write lock runs to its end, also for a cancelled caller: so a small one.
        """
        return self.run_write(name or caller(), lambda session: session.execute(sql, params), until)

    def executemany(
        self, sql: str, rows: Sequence[Params], *, name: str | None = None, until: float | None = None
    ) -> Coroutine[Any, Any, None]:
        """:meth:`execute` with each of *rows*, all in one transaction."""
        return self.run_write(name or caller(), lambda session: session.executemany(sql, rows), until)

    def execute_soon(self, sql: str, params: Params = (), *, name: str | None = None) -> None:
        """Run one statement later, behind the writes that somebody waits for. Its loss must be no error, nor a second run.

        It answers nothing, and says no error. The statements run in their order, each in a transaction of its own.
        *name* as in :meth:`execute`.
        """
        if self.active and not self.read_only:
            self.soon.put(name or caller(), sql, params)

    def snapshot(self) -> AbstractAsyncContextManager[Session]:
        """One read transaction on a connection of its own (:meth:`Database.snapshot`)."""
        return self.backend.database().snapshot()

    def sync_session(
        self, *, write: bool = False, answers_within_s: float | None = None
    ) -> AbstractContextManager[SyncSession]:
        """A worker thread's own connection (:meth:`Database.sync_session`)."""
        return self.backend.database().sync_session(write=write, answers_within_s=answers_within_s)

    def confirm_writer(self) -> None:
        """:meth:`Database.confirm_writer`."""
        self.backend.database().confirm_writer()

    async def fetchone(self, sql: str, params: Params = ()) -> Row | None:
        async with self.connection() as session:
            return await session.fetchone(sql, params)

    async def fetchall(self, sql: str, params: Params = ()) -> list[Row]:
        async with self.connection() as session:
            return await session.fetchall(sql, params)

    @classmethod
    async def open(
        cls,
        layout: StoreLayout,
        reference_flush_interval: float = _DEFAULT_REFERENCE_FLUSH_INTERVAL,
        *,
        read_only: bool = False,
        migrate: bool = True,
        connections: SqliteConnections = SQLITE_DEFAULTS,
    ) -> LocalStoreDB:
        """Open the Nix store database. Returns an instance (possibly with no DB).

        This never raises. A store whose database pynixd cannot read gets an
        inactive instance, and every fast path of the engine store declines.

        *read_only* opens a database pynixd must not change even where it
        can, such as the lower store of an overlay: no migration writes to it.

        With *migrate* false, a schema that is too old stays as it is, and :attr:`schema` says
        :attr:`~SchemaState.older`.
        """
        db_path = await anyio.to_thread.run_sync(resolve_db_path, layout)
        if db_path is None:
            return cls.inactive(layout, reference_flush_interval=reference_flush_interval)

        read_only = (
            read_only or layout.read_only or not await anyio.to_thread.run_sync(os.access, db_path.parent, os.W_OK)
        )

        instance = cls(
            db_path=db_path,
            store_path=layout.real_store_dir,
            read_only=read_only,
            reference_flush_interval=reference_flush_interval,
            immutable=layout.immutable,
            connections=connections,
        )
        try:
            await instance.backend.probe()
        except DatabaseError as e:
            log.warning(
                "nix_db_open_failed",
                db_path=db_path,
                error=e,
            )
            # The probe above already opened pool connections, and each one
            # holds a worker thread: returning with them open leaks threads
            # that keep short-lived processes from exiting, the same class
            # of failure as issue #61 one level up. Close what the probe
            # opened, then report the store as having no database.
            with suppress(Exception):
                await instance.close_db_pool()
            return cls.inactive(layout, reference_flush_interval=reference_flush_interval)

        instance.schema = await instance.backend.migrate() if migrate or read_only else await unmigrated_schema(db_path)
        if not instance.schema.usable:
            log.warning(
                "pynixd_tables_unavailable",
                db_path=db_path,
                version=instance.schema.version,
                reason=instance.schema.reason,
                detail="the fast paths that read Nix's own tables are not affected",
            )
        log.info(
            "local_store_db_active",
            db_path=db_path,
            mode="read-write" if not read_only else "read-only",
            pynixd_schema_version=instance.schema.version,
            pynixd_tables=instance.schema.usable,
            provenance=instance.sql.nix.provenance,
        )
        return instance

    @classmethod
    async def open_backend(
        cls,
        backend: Backend,
        layout: StoreLayout,
        reference_flush_interval: float = _DEFAULT_REFERENCE_FLUSH_INTERVAL,
    ) -> LocalStoreDB:
        """Open the store database that *backend* holds, or raise :exc:`DatabaseError`.

        Not :meth:`open`, which never raises: a store whose database is a server has no daemon to fall back to,
        so a server that refuses stops the start. The backend is closed before the error goes out.
        """
        instance = cls(
            db_path=None,
            store_path=layout.real_store_dir,
            read_only=False,
            reference_flush_interval=reference_flush_interval,
            backend=backend,
        )
        try:
            await backend.probe()
            instance.schema = await backend.migrate()
        except BaseException:
            await instance.close_db_pool()
            raise
        if not instance.schema.usable:
            log.warning(
                "pynixd_tables_unavailable",
                engine=type(backend).__name__,
                version=instance.schema.version,
                reason=instance.schema.reason,
            )
        log.info(
            "local_store_db_active",
            engine=type(backend).__name__,
            pynixd_schema_version=instance.schema.version,
            pynixd_tables=instance.schema.usable,
        )
        return instance

    # ── Internal utility queries ──────────────────────────────────────
    # These are not operation dispatches but internal helpers used by
    # non-operation code (GC, build planner, http cache).

    async def query_paths_not_referenced_since(self, max_age_seconds: int) -> StorePathSet | None:
        """The paths nothing has referenced for *max_age_seconds*, for an LRU collector.

        This replaces ``query_stale_paths``, which asked the same question of
        ``ValidPaths.registrationTime``. Nothing called it, and the column it
        read answers two questions at once. ``PynixdPathAccess`` answers one,
        and ``registrationTime`` answers for the paths the tracker never saw:
        the effective time is the access row when one exists, else the
        registration time.

        The fallback changes who is exposed. A path pynixd never saw, with an
        old registration time, is now reported when dead -- before, no row
        meant never eligible. That is the whole point (an unwatched buildup
        must age out), and the cost is stated plainly: for such a path the
        only evidence of age is Nix's column, and the only evidence of death
        is the mirror.
        """
        if not self.active or not self.schema.usable:
            return None
        try:
            cutoff = int(time.time()) - max_age_seconds
            rows = await self.fetchall(self.sql.path_access.unreferenced_since, (cutoff,))
            return {StorePath(r[0]) for r in rows}
        except DatabaseError:
            log.debug("query_paths_not_referenced_since_failed", exc_info=True)
            return None

    async def query_roots_report(
        self,
        roots: Sequence[LabeledRoot],
        *,
        selected: Collection[LabeledRoot] = (),
        progress: Callable[[int, int], Awaitable[None]] | None = None,
    ) -> RootsReport | None:
        """Full and exclusive storage per root and per group, and what only *selected* roots keep; exact.

        Roots sharing a seed set compute one closure. A temp table holds, per
        valid path, the one root and the one group that reached it, or that
        several did; it drops with the connection, and nothing else is
        written. A root's exclusive bytes are what no other root reaches, a
        group's what no root outside it reaches. *progress* gets how many
        closures of how many are done. ``None`` when the database cannot
        answer.
        """
        if not self.active:
            return None
        by_seeds: dict[frozenset[str], list[int]] = {}
        for index, root in enumerate(roots):
            if root.seeds:
                by_seeds.setdefault(root.seeds, []).append(index)
        names = sorted({root.group for root in roots if root.seeds})
        numbers = {name: number for number, name in enumerate(names, start=1)}
        if not by_seeds:
            return RootsReport([], [], RootStorage())
        chosen = set(selected)
        steps = len(by_seeds) + len(names)
        try:
            # Not a connection of the pool: *progress* waits for the client.
            async with self.snapshot() as db:
                await db.execute(self.sql.liveness.create_root_hits)
                await db.execute(self.sql.liveness.fill_root_hits)
                full: dict[int, tuple[int, int]] = {}
                for done, (seeds, sharing) in enumerate(by_seeds.items()):
                    if progress is not None:
                        await progress(done, steps)
                    path_set = self.sql.codec.path_set(sorted(seeds))
                    full |= dict.fromkeys(sharing, await self._root_full(db, seeds))
                    # A number for one owner; 0 when the roots that share these seeds differ.
                    owner = sharing[0] + 1 if len(sharing) == 1 else 0
                    groups = {numbers[roots[index].group] for index in sharing}
                    group = groups.pop() if len(groups) == 1 else 0
                    alone = int(all(roots[index] in chosen for index in sharing))
                    await db.execute(
                        self.sql.liveness.mark_root_hits, (owner, owner, group, group, alone, alone, path_set)
                    )
                own = await self._exclusive(db, self.sql.liveness.exclusive_by_root)
                together = await self._exclusive(db, self.sql.liveness.exclusive_by_group)
                only = await self._exclusive(db, self.sql.liveness.exclusive_to_selected)
                rows = [
                    RootAttribution(roots[index], RootStorage(*full[index], *own.get(index + 1, (0, 0))))
                    for index in sorted(full)
                ]
                grouped: list[GroupAttribution] = []
                for done, name in enumerate(names, start=len(by_seeds)):
                    if progress is not None:
                        await progress(done, steps)
                    members = [root for root in roots if root.seeds and root.group == name]
                    union = frozenset[str]().union(*(root.seeds for root in members))
                    storage = RootStorage(*await self._root_full(db, union), *together.get(numbers[name], (0, 0)))
                    dated = [root.since for root in members if root.since is not None]
                    grouped.append(GroupAttribution(name, len(members), min(dated, default=None), storage))
                freed = only.get(1, (0, 0))
                return RootsReport(rows, grouped, RootStorage(exclusive_paths=freed[0], exclusive_bytes=freed[1]))
        except DatabaseError:
            log.warning("query_roots_report_failed", exc_info=True)
            return None

    async def _root_full(self, db: Session, seeds: Iterable[str]) -> tuple[int, int]:
        """The paths and bytes the closure of *seeds* holds."""
        counts = await db.fetchone(self.sql.liveness.root_full_counts, (self.sql.codec.path_set(sorted(seeds)),))
        return (0, 0) if counts is None else (int(counts[0]), int(counts[1]))

    @staticmethod
    async def _exclusive(db: Session, statement: str) -> dict[int, tuple[int, int]]:
        """An ``exclusive_*`` statement's paths and bytes, by number."""
        return {int(number): (int(paths), int(size)) for number, paths, size in await db.fetchall(statement)}

    async def query_closure(
        self, paths: Iterable[str], *, keep_derivations: bool, keep_outputs: bool, keep_produced: bool
    ) -> set[str]:
        """The valid paths Nix's ``markAlive`` keeps for *paths* (``gc.cc:598``), in one query.

        *keep_produced* adds pynixd's edge to each ``.drv`` a derivation produced (:attr:`LivenessSql.produced_edge`).
        """
        sql = self.sql.liveness
        async with self.connection() as db:
            reads = keep_outputs or keep_produced
            trace = reads and bool((row := await db.fetchone(sql.has_build_trace)) and row[0])
            edges = sql.edges(
                keep_derivations=keep_derivations,
                keep_outputs=keep_outputs,
                keep_produced=keep_produced,
                build_trace=trace,
            )
            rows = await db.fetchall(sql.closure.format(edges=edges), (self.sql.codec.path_set(sorted(paths)),))
        return {row[0] for row in rows}

    async def query_referrer_closure(self, paths: Iterable[str]) -> set[str] | None:
        """The paths that reference *paths*, transitively, seeds included.

        The planner closes its delete set under this, because Nix refuses a
        named path whose referrer is not named in the same request
        (``gc.cc:653``). A referrer of a dead path is itself dead: a live
        referrer would keep its references alive. ``None`` when the database
        cannot answer, and the planner plans nothing on that.
        """
        if not self.active or not self.schema.usable:
            return None
        try:
            path_set = self.sql.codec.path_set(sorted(set(paths)))
            rows = await self.fetchall(self.sql.path_access.referrer_closure, (path_set,))
            return {r[0] for r in rows}
        except DatabaseError:
            log.debug("query_referrer_closure_failed", exc_info=True)
            return None

    async def query_weights(self, paths: Iterable[str]) -> dict[str, tuple[int, int | None]] | None:
        """``(nar_size, last_referenced)`` for each of *paths* the store holds.

        The planner weighs its candidates by size and age, and this is the
        one read of both per pass: indexed, and bounded by the candidate set.
        Not path infos: those carry every reference, and a 105k-path plan
        loaded 9.2M reference rows to read one column (nixidae#1133).
        The date is the later of the access row and the registration
        time -- the same resolution the staleness query uses, so the planner
        and the weigher never disagree about a path's age. A path neither
        table dates carries ``None``, which the caller treats as age zero
        rather than as old. Paths outside ``ValidPaths`` are absent. ``None``
        when the database cannot answer.
        """
        if not self.active or not self.schema.usable:
            return None
        try:
            path_set = self.sql.codec.path_set(sorted(set(paths)))
            rows = await self.fetchall(self.sql.path_access.weights, (path_set,))
            return {r[0]: (r[1] or 0, None if r[2] is None else int(r[2])) for r in rows}
        except (DatabaseError, ValueError):
            log.debug("query_weights_failed", exc_info=True)
            return None

    async def checkpoint_wal(self) -> bool:
        """Checkpoint the WAL (:meth:`SqliteBackend.checkpoint_wal`). ``False`` when this store has no database to checkpoint."""
        if self._backend is None or self.read_only:
            return False
        return await self._backend.checkpoint_wal()

    async def prune_path_access(self) -> int:
        """Drop the rows for paths the store no longer holds. Returns the count.

        This is the join that keeping pynixd's tables inside Nix's database
        buys: ``PynixdPathAccess`` against ``ValidPaths``. Without it the table
        grows for ever, because a path that the garbage collector deletes
        leaves its access time behind.

        In chunks: dynhetz had 2.2 million such rows, and one transaction over
        them would keep every other writer out for minutes.
        """
        sql = self.sql.path_access
        return await self._prune(
            "LocalStoreDB.prune_path_access", sql.prune_candidates, sql.prune, "", self.sql.codec.path_set
        )

    async def prune_drv_hashes(self) -> int:
        """Drop the rows of :attr:`drv_hashes` for paths the store no longer holds. Returns the count."""
        sql = self.sql.drv_hash
        return await self._prune(
            "LocalStoreDB.prune_drv_hashes", sql.prune_candidates, sql.prune, 0, self.sql.codec.integers
        )

    async def _prune[K](
        self, name: str, candidates: str | None, prune: str | None, last: K, bind: Callable[[list[K]], object]
    ) -> int:
        """*candidates* gives the keys after *last*, in order, and *prune* deletes the ones that *bind* binds."""
        if candidates is None or prune is None or not self.active or self.read_only or not self.schema.usable:
            return 0
        removed = 0
        try:
            while True:
                async with self.connection() as db:
                    rows = await db.fetchall(candidates, (last, _PRUNE_CHUNK))
                gone: list[K] = [row[0] for row in rows]
                if gone:
                    removed += max(await self.execute(prune, (bind(gone),), name=name), 0)
                if len(gone) < _PRUNE_CHUNK:
                    break
                last = gone[-1]
                await anyio.sleep(_PRUNE_PAUSE_S)
        except DatabaseError:
            log.warning("prune_failed", name=name, removed=removed, exc_info=True)
        if removed:
            log.info("rows_pruned", name=name, removed=removed)
        return removed

    # ── Last reference times ──────────────────────────────────────────

    def mark_path(self, path: StorePath | str, kind: MarkKind = "runtime") -> None:
        """Note that something referenced *path* just now."""
        self.mark_paths((path,), kind=kind)

    def mark_paths(self, paths: Iterable[StorePath | str], kind: MarkKind = "runtime") -> None:
        """Queue each of *paths* as a seed for the next flush.

        Seeds only: the flush expands each seed over its closure -- the
        runtime closure for ``runtime`` seeds, the build closure for ``build``
        seeds -- and upserts the union. A burst of queries names hundreds
        of seeds, not hundreds of thousands of paths, so queueing stays
        an in-memory set insert no matter the burst size.

        *kind* picks the seed set. Serving a path queues it for runtime
        expansion; the scheduler queues a decided build's derivation plus
        its declared inputs for build expansion. The default keeps every
        existing caller on the runtime queue.

        The write happens later. :meth:`flush_loop` drains the queues every few
        seconds, so a burst of queries costs two closure reads and
        small chunked writes, not one write per path.
        """
        if self.active and not self.read_only:
            queue = self.pending_build_references if kind == "build" else self.pending_references
            queue.update(str(path) for path in paths)

    async def flush_references(self, until: float | None = None) -> None:
        """Expand the pending seeds over their closures and touch the union. No write waits, and no try begins, after *until*.

        The queues hold seeds, not paths: runtime seeds expand over the
        runtime closure, build seeds over the build closure, both through
        read-only walks, and one table takes the union. ``ValidPaths``
        ``registrationTime`` is read, never written: Nix writes it once at
        registration, stock ``nix-collect-garbage --delete-older-than``
        reads it as entry age, and pynixd needs no code for either.
        ``PynixdPathAccess`` is the column that says what pynixd saw, and
        it is the only column pynixd writes. Issue
        nixidae/nixidae#205 has the whole argument; issue #65 picks
        the closure by context.
        """
        if not self.active or self.read_only:
            return
        # Snapshot the queues instead of draining them: only committed
        # work leaves, so a failure — or a cancellation, which skips any
        # merge-back entirely — loses no reference. Seeds that arrive
        # mid-flush stay queued for the next one.
        runtime_seeds = set(self.pending_references)
        build_seeds = set(self.pending_build_references)
        if not runtime_seeds and not build_seeds:
            return

        for attempt in range(3):
            try:
                t0 = time.monotonic()
                touched: set[str] = set()
                rows: list[Row] = []
                if self.schema.usable:
                    async with self.connection() as db:
                        if runtime_seeds:
                            touched.update(
                                await self._expand_closure(db, self.sql.path_access.runtime_closure, runtime_seeds)
                            )
                        if build_seeds:
                            touched.update(
                                await self._expand_closure(db, self.sql.path_access.build_closure, build_seeds)
                            )
                        for asked in batched(sorted(touched), _OUTDATED_CHUNK, strict=False):
                            rows += await db.fetchall(
                                self.sql.path_access.outdated,
                                (self.sql.codec.path_set(asked), self.touch_resolution_s),
                            )
                # In the order of the table, so one transaction changes few pages and no other changes them
                # again. By path, which is random there, five minutes on dynhetz wrote 5,784 pages, not 3,143.
                rows.sort(key=lambda row: (row[1] is None, row[1] or 0, row[0]))
                # One short transaction for each chunk: other writers get in between, and a failed one rolls back alone.
                for chunk in batched(rows, _TOUCH_CHUNK, strict=False):
                    paths = self.sql.codec.path_set([str(row[0]) for row in chunk])
                    try:
                        await self.run_write("LocalStoreDB.flush_references", partial(_touch, paths=paths), until)
                    except DatabaseError:
                        log.debug("db_flush_chunk_rolled_back", paths=len(chunk))
                        raise
                # Only flushed work leaves the queues. Rework on retry is
                # harmless: touching is an idempotent upsert.
                self.pending_references -= runtime_seeds
                self.pending_build_references -= build_seeds
                elapsed = time.monotonic() - t0
                log.debug(
                    "db_flush_complete",
                    runtime_seeds=len(runtime_seeds),
                    build_seeds=len(build_seeds),
                    touched=len(touched),
                    written=len(rows),
                    path_access=self.schema.usable,
                    elapsed_ms=elapsed * 1000,
                )
                break
            except DatabaseError:
                # Lock contention with the daemon or another writer: retry
                # with backoff. A failed flush used to close the whole
                # pool, which left every fast path erroring until a
                # restart; contention is transient, the pool is not the
                # problem, and the next interval retries anyway. Nothing
                # was popped, so no reference is lost, only delayed.
                pause = self.flush_retry_seconds * (1 << attempt)
                if attempt >= 2 or (until is not None and time.monotonic() + pause >= until):
                    log.exception("db_flush_failed")
                    break
                await anyio.sleep(pause)

    async def _expand_closure(self, db: Session, query: str, seeds: set[str]) -> set[str]:
        """The closure of *seeds* under *query*, as path strings."""
        return {str(row[0]) for row in await db.fetchall(query, (self.sql.codec.path_set(sorted(seeds)),))}

    def start(self, background: Background) -> None:
        """Run the loops of the store that owns this database in *background*: its late writes, and the checkpoint of SQLite's WAL."""
        if not self.active or self.flush_scope is not None or self.read_only:
            return
        self.flush_scope = background.spawn(self._loops, anyio.Event())
        if isinstance(self._backend, SqliteBackend):
            self._checkpoint_scope = background.spawn(self._checkpoints, self._backend, anyio.Event())

    async def _checkpoints(self, backend: SqliteBackend, ended: anyio.Event) -> None:
        self._checkpoint_ended = ended  # Here, as in :meth:`_loops`.
        try:
            await backend.checkpoint_loop()
        finally:
            ended.set()

    async def _loops(self, ended: anyio.Event) -> None:
        """The loops that write. :meth:`close` writes what they leave."""
        # Set here, not in `start`: a task cancelled before its first step never runs, and never sets *ended*.
        self._flush_ended = ended
        try:
            async with anyio.create_task_group() as tg:
                tg.start_soon(self.soon.run)
                tg.start_soon(self.flush_loop)
        finally:
            ended.set()

    async def flush_loop(self) -> None:
        while True:
            await anyio.sleep(self.reference_flush_interval)
            try:
                await self.flush_references()
            except DatabaseError:
                log.exception("db_flush_loop_iteration_failed")
            await self.drv_hashes.write()

    # ── Lifecycle ─────────────────────────────────────────────────────

    async def close(self) -> None:
        """Stop flush task, flush pending writes, close database.

        No cancellation of the caller keeps the pool open: a thread of it would keep the process alive. The shield does not
        stop a :meth:`asyncio.Task.cancel`, which a second signal at a stop sends to every task.
        """
        with anyio.CancelScope(shield=True):
            try:
                await self._end_loops_and_flush()
            finally:
                # Two connections that close at the same moment each find the other one still open. Then neither is the last,
                # and the WAL stays (:data:`FORGET_INTERRUPT <pynixd_store.wal_checkpoint.FORGET_INTERRUPT>`).
                try:
                    if self._checkpoint_ended is not None:
                        await self._checkpoint_ended.wait()
                        self._checkpoint_ended = None
                finally:
                    await self.close_db_pool()

    async def _end_loops_and_flush(self) -> None:
        if self.flush_scope is not None:
            self.flush_scope.cancel()
            self.flush_scope = None
        if self._checkpoint_scope is not None:
            self._checkpoint_scope.cancel()
            self._checkpoint_scope = None
        # A loop may be inside a write, on a connection the pool closes below.
        if self._flush_ended is not None:
            await self._flush_ended.wait()
            self._flush_ended = None
        until = time.monotonic() + _LAST_WRITES_S
        try:
            with cut_after(_LAST_FLUSH_S, TimeoutError):
                with suppress(DatabaseBusy):  # It had all the time there is, and the log names who has the lock.
                    await self.soon.drain(until)
                await self.flush_references(until)
                await self.drv_hashes.write(CLOSING_S, until)
        except TimeoutError:
            log.warning(
                "db_last_flush_cut",
                seconds=_LAST_FLUSH_S,
                soon=self.soon.waiting,
                references=len(self.pending_references) + len(self.pending_build_references),
                drv_hashes=self.drv_hashes.pending,
            )

    async def close_db_pool(self) -> None:
        if self._backend is not None:
            try:
                await self._backend.close()
            finally:
                self._backend = None


async def unmigrated_schema(db_path: Path) -> SchemaState:
    """The state of pynixd's tables in *db_path*, where another pynixd makes each schema step."""
    return await apply_migrations(db_path, read_only=False, migrate=False)


def resolve_db_path(layout: StoreLayout) -> Path | None:
    """The ``db.sqlite`` of a store, or ``None`` when there is none to use.

    Returns ``None`` rather than raising. :meth:`LocalStoreDB.open` is what decides
    whether the SQLite fast paths are available, so a store pynixd cannot
    read has to degrade and not stop the daemon.

    This used to ``mkdir(parents=True)`` the database directory whenever the
    file was missing, and let the :exc:`OSError` out. Two things went wrong with
    that. A store root pynixd may not write -- a read-only file system, or a
    store owned by another user -- raised straight out of :meth:`~LocalStoreDB.open` and took the
    daemon's startup with it. And a path that holds no Nix store at all got
    ``nix/var/nix/db/`` created inside it by a function named "resolve".

    The directory is still created, because pynixd creates the database
    there when it serves the store. A failure to create it means the fast
    paths are off, and nothing more.
    """
    # `StoreLayout` answers this for a chroot store and for a relocated one.
    # This used to build `<root>/nix/var/nix/db/db.sqlite` itself, which named
    # the wrong file for a store that `NIX_STORE_DIR` moved. Issue nixidae/nixidae#215.
    db_path = layout.db_path

    if db_path.exists():
        return db_path

    try:
        db_path.parent.mkdir(parents=True, exist_ok=True)
    except OSError as exc:
        log.warning(
            "nix_db_directory_unavailable",
            db_path=str(db_path),
            error=str(exc),
            detail="the SQLite fast paths are off for this store; every query uses the wire",
        )
        return None
    return db_path
