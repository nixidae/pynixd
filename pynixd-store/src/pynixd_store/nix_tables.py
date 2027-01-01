"""Nix's own tables in a local store's SQLite database: ``ValidPaths``, ``Refs``, ``DerivationOutputs`` and the realisations.

Each method answers with store paths and :class:`ValidPathInfo`, never with a row or
a cursor. The SQL is in ``sql/nix.py``, and the writes in ``register.py``. pynixd's own tables
are :class:`LocalStoreDB`'s.
"""

from __future__ import annotations

import time
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, Final

import anyio
import structlog

from nix_daemon_protocol.content_address import ContentAddress
from nix_daemon_protocol.nar_hash import NARHash
from nix_daemon_protocol.path_info import UnkeyedValidPathInfo
from nix_daemon_protocol.signature import Signature
from nix_daemon_protocol.store_path import StorePath
from nix_daemon_protocol.valid_path_info import ValidPathInfo
from nix_daemon_protocol.wire_time import Time

from . import register
from .bucket_nar_tables import stored_row
from .coalesce import CoalescedReads
from .database import DatabaseBusy

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Callable, Collection, Iterable, Mapping, Sequence

    from .bucket_nar_tables import BucketNar
    from .database import Params, Row, Session, Write
    from .local_store_db import LocalStoreDB
    from .sql import Codec


_LOCK_PATIENCE_S: Final = 300.0
"""How long a write of Nix's tables waits for its turn and for SQLite's write lock. Nix waits for an hour
(``sqlite3_busy_timeout`` in ``sqlite.cc``), and nobody learns in that time who has the lock."""
_LOCK_RETRY_S: Final = 0.1
"""Before the write runs again after a refused COMMIT: SQLite can refuse at once, without its busy timeout."""


def path_info(row: Row, references: Iterable[str], codec: Codec) -> ValidPathInfo:
    """A ``ValidPaths`` row and its references, as ``LocalStore::queryPathInfoInternal`` reads them (``local-store.cc:667``)."""
    path, deriver, nar_hash, registration_time, nar_size, ultimate, sigs, ca, provenance = row
    return ValidPathInfo(
        path=StorePath(path=path),
        info=UnkeyedValidPathInfo(
            deriver=StorePath(path=deriver or ""),
            nar_hash=NARHash(hash=codec.nar_hash_hex(nar_hash)),
            references={StorePath(path=reference) for reference in references},
            registration_time=Time(ts=registration_time),
            nar_size=nar_size or 0,
            ultimate=bool(ultimate),
            sigs={Signature(**Signature.from_str(sig)) for sig in codec.strings(sigs)},
            ca=ContentAddress(value=ca or ""),
            provenance=provenance or "",
        ),
    )


log = structlog.get_logger(__name__)

_DELETED_MAX: Final = 10_000
"""How many deleted paths wait in memory for a sync of the log."""


class NixTables:
    """The queries and writes of Nix's ``LocalStore`` over its own tables, on the pool of *db*."""

    def __init__(self, db: LocalStoreDB) -> None:
        self._db = db
        self._validity = CoalescedReads(self._valid)
        self._traces = {
            True: CoalescedReads(self._realisations_by_path),
            False: CoalescedReads(self._realisations_by_hash),
        }
        self._deleted: dict[str, object] = {}
        """The paths whose delete may not be on the disk yet, each with a token of its last delete."""

    async def is_valid_path(self, path: str) -> bool:
        return await self._validity.get(path) is not None

    async def _valid(self, paths: list[str]) -> dict[str, bool]:
        row = await self._db.fetchone(self._db.sql.nix.valid_paths, (self._db.sql.codec.path_set(paths),))
        return {} if row is None else dict.fromkeys(self._db.sql.codec.strings(row[0]), True)

    async def path_info(self, path: str) -> ValidPathInfo | None:
        rows = await self._db.fetchall(self._db.sql.nix.path_info_with_refs, (path,))
        if not rows:
            return None
        return path_info(rows[0][:9], {r[9] for r in rows if r[9] is not None}, self._db.sql.codec)

    async def _paths(self, query: str, params: Params = (), column: int = 0) -> set[StorePath]:
        return {StorePath(path=row[column]) for row in await self._db.fetchall(query, params)}

    async def all_valid_paths(self) -> set[StorePath]:
        return await self._paths(self._db.sql.nix.all_valid_paths)

    async def valid_paths(self, paths: Iterable[str]) -> set[StorePath]:
        row = await self._db.fetchone(self._db.sql.nix.valid_paths, (self._db.sql.codec.path_set(paths),))
        return set() if row is None else {StorePath(path=path) for path in self._db.sql.codec.strings(row[0])}

    async def referrers(self, path: str) -> set[StorePath]:
        return await self._paths(self._db.sql.nix.referrers, (path,))

    async def valid_derivers(self, path: str) -> set[StorePath]:
        return await self._paths(self._db.sql.nix.valid_derivers, (path,), column=1)

    async def closure(self, paths: Iterable[str]) -> set[StorePath]:
        row = await self._db.fetchone(self._db.sql.nix.closure, (self._db.sql.codec.path_set(paths),))
        return set() if row is None else {StorePath(path=path) for path in self._db.sql.codec.strings(row[0])}

    async def closure_sizes(self, paths: Iterable[str]) -> dict[StorePath, int]:
        row = await self._db.fetchone(self._db.sql.nix.closure_sizes, (self._db.sql.codec.path_set(paths),))
        if row is None:
            return {}
        pairs = (text.rpartition(":") for text in self._db.sql.codec.strings(row[0]))
        return {StorePath(path=path): int(size) for path, _, size in pairs}

    async def path_in_range(self, lower: str, upper: str) -> StorePath | None:
        """The first valid path *p* with ``lower <= p < upper``: the lookup of a hash part."""
        row = await self._db.fetchone(self._db.sql.nix.path_from_hash_part, (lower, upper))
        return None if row is None else StorePath(path=row[0])

    async def path_from_nar_hash(self, nar_hash: bytes) -> StorePath | None:
        """A valid path whose NAR has the SHA-256 digest *nar_hash*."""
        row = await self._db.fetchone(self._db.sql.nix.path_from_nar_hash, (self._db.sql.codec.nar_hash(nar_hash),))
        return None if row is None else StorePath(path=row[0])

    async def closure_with_info(self, paths: Iterable[str]) -> list[ValidPathInfo]:
        rows = await self._db.fetchall(self._db.sql.nix.closure_with_info, (self._db.sql.codec.path_set(paths),))
        codec = self._db.sql.codec
        return [path_info(row[:9], codec.strings(row[9]), codec) for row in rows]

    async def path_infos(self, paths: Iterable[str]) -> list[ValidPathInfo]:
        path_set = self._db.sql.codec.path_set(list(paths))
        rows = await self._db.fetchall(self._db.sql.nix.path_infos_batch, (path_set,))
        references: dict[str, set[str]] = {}
        for referrer, reference in await self._db.fetchall(self._db.sql.nix.references_batch, (path_set,)):
            references.setdefault(referrer, set()).add(reference)
        return [path_info(row, references.get(row[0], ()), self._db.sql.codec) for row in rows]

    async def realisation(self, drv: str, output_name: str, *, by_path: bool) -> tuple[StorePath, list[str]] | None:
        """One realisation's output path and its signatures as Nix stored them; *drv* keys the table *by_path* picks."""
        found = await self._traces[by_path].get((drv, output_name))
        if found is None:
            return None
        return StorePath(path=found[0]), self._db.sql.codec.strings(found[1])

    async def _realisations_by_path(self, keys: list[tuple[str, str]]) -> dict[tuple[str, str], tuple[str, object]]:
        return await self._realisations(self._db.sql.nix.realisations_by_path, keys)

    async def _realisations_by_hash(self, keys: list[tuple[str, str]]) -> dict[tuple[str, str], tuple[str, object]]:
        return await self._realisations(self._db.sql.nix.realisations_by_hash, keys)

    async def _realisations(self, query: str, keys: list[tuple[str, str]]) -> dict[tuple[str, str], tuple[str, object]]:
        """Every output of the derivations in *keys*, with its path and its signatures as the column holds them."""
        codec = self._db.sql.codec
        row = await self._db.fetchone(query, (codec.path_set({drv for drv, _ in keys}),))
        rows = [] if row is None else codec.json_rows(row[0])
        return {(drv, output): (path, signatures) for drv, output, path, signatures in rows}

    async def derivation_outputs(self, drv_path: str) -> dict[str, StorePath] | None:
        """The static outputs of a derivation, or ``None`` when the derivation is not valid."""
        rows = await self._db.fetchall(self._db.sql.nix.derivation_outputs, (drv_path,))
        if not rows:
            return None
        return {name: StorePath(path=path) for _drv, name, path in rows if name is not None}

    async def derivation_output_maps(self, drv_paths: Iterable[str]) -> dict[StorePath, dict[str, StorePath]]:
        rows = await self._db.fetchall(
            self._db.sql.nix.derivation_output_map_batch, (self._db.sql.codec.path_set(drv_paths),)
        )
        maps: dict[StorePath, dict[str, StorePath]] = {}
        # `DerivationOutputs.path` is NOT NULL in Nix's schema.
        for drv_path, output_name, output_path in rows:
            maps.setdefault(StorePath(path=drv_path), {})[output_name] = StorePath(path=output_path)
        return maps

    # Each write is one transaction of its own, in `register.py`. A caller never holds a connection. *committed* runs after
    # the COMMIT, also for a caller that is cancelled (:meth:`Backend.run_write <pynixd_store.database.Backend.run_write>`).

    async def _write[T](self, name: str, body: Write[T], committed: Callable[[T], None] | None = None) -> T:
        """Run *body* in one transaction, with much patience.

        The files are in the store by now: a client's whole evaluation, or a finished build, would fail for a lock
        that another writer frees soon. Without a WAL, SQLite can also refuse the COMMIT for a reader: *body* runs again.
        """
        until = time.monotonic() + _LOCK_PATIENCE_S
        while True:
            try:
                return await self._db.run_write(name, body, until, committed)
            except DatabaseBusy:
                if time.monotonic() + _LOCK_RETRY_S >= until:
                    raise
            await anyio.sleep(_LOCK_RETRY_S)

    async def register_valid_paths(
        self,
        registrations: list[register.Registration],
        optimise: Collection[str] = (),
        unsynced: Collection[str] = (),
        committed: Callable[[None], None] | None = None,
        moved: Mapping[str, BucketNar] | None = None,
        links: Sequence[Params] = (),
    ) -> None:
        """*optimise* names the paths the deferred optimise pass links later, and *unsynced* the ones whose files a
        later ``syncfs`` covers: a crash keeps both. *moved* is the new object of each path a bucket's repair moved.
        *links* has the rows of :meth:`LinkTables.beside <pynixd_store.links_tables.LinkTables.beside>`."""

        async def body(session: Session) -> None:
            await register.register_valid_paths(session, registrations)
            if optimise:
                at = int(time.time())
                await session.executemany(
                    session.sql.optimise_queue.enqueue, [{"path": path, "at": at} for path in optimise]
                )
            if unsynced:
                await session.executemany(session.sql.unsynced.add, [{"path": path} for path in unsynced])
            if moved:
                await session.executemany(
                    session.sql.bucket_nar.stored, [stored_row(path, nar) for path, nar in moved.items()]
                )
            if links:
                await session.executemany(session.sql.links.record, links)

        await self._write("register_valid_paths", body, committed)

    async def add_signatures(
        self, path: str, sigs: Iterable[Signature], committed: Callable[[bool], None] | None = None
    ) -> bool:
        """Merge *sigs* into the path's signatures; ``False`` when the path is not valid."""
        sigs = list(sigs)  # The write can run twice.
        return await self._write(
            "add_signatures", lambda session: register.add_signatures(session, path, sigs), committed
        )

    async def register_drv_output(
        self, drv: str, output_name: str, out_path: str, sigs: Iterable[Signature], *, by_path: bool
    ) -> None:
        sigs = list(sigs)  # The write can run twice.
        await self._write(
            "register_drv_output",
            lambda session: register.register_drv_output(session, drv, output_name, out_path, sigs, by_path=by_path),
        )

    async def traces_after(self, row: int, limit: int, *, by_path: bool) -> list[register.TraceEntry]:
        """The next *limit* entries of the build trace after the id *row*; none when the store has no such table."""
        sql, codec = self._db.sql, self._db.sql.codec
        there = await self._db.fetchone(sql.liveness.has_build_trace if by_path else sql.nix.has_realisations)
        if there is None or not there[0]:
            return []
        found = await self._db.fetchone(
            sql.nix.traces_after_by_path if by_path else sql.nix.traces_after_by_hash, (row, limit)
        )
        return [
            register.TraceEntry(at, drv, output, path, tuple(codec.strings(signatures)))
            for at, drv, output, path, signatures in ([] if found is None else codec.json_rows(found[0]))
        ]

    async def sign_traces(self, signed: Sequence[register.TraceEntry], *, by_path: bool) -> int:
        """Merge the signatures of *signed* into their rows; how many were still there, with the same path."""
        return await self._write("sign_traces", lambda session: register.sign_traces(session, signed, by_path=by_path))

    async def invalidate_path(self, path: str, committed: Callable[[None], None] | None = None) -> None:
        async with self._deleting(path):
            await self._write("invalidate_path", lambda session: register.invalidate_path(session, path), committed)

    async def invalidate_path_checked(self, path: str, committed: Callable[[set[str]], None] | None = None) -> set[str]:
        """Invalidate *path* unless another valid path refers to it; those referrers."""
        async with self._deleting(path):
            return await self._write(
                "invalidate_path_checked", lambda session: register.invalidate_path_checked(session, path), committed
            )

    @asynccontextmanager
    async def _deleting(self, path: str) -> AsyncIterator[None]:
        # Before the commit too: a task that finds the path gone must find it here. After it, because
        # `sync_deletes` may have emptied the set in between.
        self._deleted[path] = object()
        try:
            yield
        finally:
            self._deleted[path] = object()
        if len(self._deleted) >= _DELETED_MAX:
            try:
                await self._sync_deletes()
            except OSError:
                # The row is gone, so the caller goes on to the files. The next delete tries again.
                log.warning("deletes_not_synced", paths=len(self._deleted), exc_info=True)

    async def sync_deletes(self, paths: Iterable[str]) -> None:
        """Call it before the files of *paths* go into place: a delete of one by this process is then on the disk.

        Else a stop of the machine can lose both the delete and the new registration. The old row comes back, over new
        files that never reached the disk, and nothing tells the next start to look at them. A sync takes 9 ms, so not
        each delete does it: few paths come back that soon.
        """
        if any(path in self._deleted for path in paths):
            await self._sync_deletes()

    async def _sync_deletes(self) -> None:
        settled = dict(self._deleted)
        if self._db.backend.synchronous != "OFF":
            await self._db.backend.sync_log()
        for path, token in settled.items():
            if self._deleted.get(path) is token:
                del self._deleted[path]

    async def forget_dead_drv_traces(self) -> int:
        """Delete the rows :func:`register.dead_drv_traces` finds, and take the write lock only when it finds one."""
        async with self._db.connection() as session:
            dead = await register.dead_drv_traces(session)
        if not dead:
            return 0
        return await self._db.run_write(
            "NixTables.forget_dead_drv_traces", lambda session: register.forget_dead_drv_traces(session, dead)
        )

    async def update_path_hashes(
        self, path: str, *, nar_hash: bytes, nar_size: int, committed: Callable[[None], None] | None = None
    ) -> None:
        await self._write(
            "update_path_hashes",
            lambda session: register.update_path_hashes(session, path, nar_hash=nar_hash, nar_size=nar_size),
            committed,
        )
