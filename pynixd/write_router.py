"""Who writes a store: pynixd's engine (:class:`EngineWrites`) or a relay's Nix daemon (:class:`RelayWrites`).

A write states what is known before a byte of its body arrives (:class:`Write`):
a NAR or a dump has no replay, so the engine refuses it first. :data:`REASONS`
gives, in order, what the engine refuses. ``docs/design/store-engine.md``.
"""

from __future__ import annotations

import contextlib
from dataclasses import dataclass, field, replace
from enum import Enum, auto
from functools import partial
from typing import TYPE_CHECKING

import anyio
from anyio.lowlevel import checkpoint

from nix_daemon_protocol.add_build_log import AddBuildLogResponse
from nix_daemon_protocol.add_indirect_root import AddIndirectRootResponse
from nix_daemon_protocol.add_perm_root import AddPermRootResponse
from nix_daemon_protocol.add_signatures import AddSignaturesResponse
from nix_daemon_protocol.collect_garbage import CollectGarbageResponse
from nix_daemon_protocol.logs import LogNext
from nix_daemon_protocol.optimise_store import OptimiseStoreResponse
from nix_daemon_protocol.protocol import GCAction, Verbosity
from nix_daemon_protocol.verify_store import VerifyStoreResponse
from pynixd_store.add import AddError
from pynixd_store.collect import GCOptions, LinksCleanup, Spare
from pynixd_store.content_address import Method, parse_method_algo, text_needs_sha256
from pynixd_store.errors import PynixdError
from pynixd_store.payload import Delta, Nar, Tree
from pynixd_store.source import Metered

from . import metrics
from .session import current, detached
from .store.copied import as_copied
from .store.daemon_writes import DaemonWrites

if TYPE_CHECKING:
    from collections.abc import (
        AsyncGenerator,
        AsyncIterator,
        Awaitable,
        Callable,
        Hashable,
        Iterable,
        Mapping,
        Sequence,
    )
    from pathlib import Path

    from nix_daemon_protocol.collect_garbage import CollectGarbageRequest
    from nix_daemon_protocol.signature import Signature
    from nix_daemon_protocol.valid_path_info import ValidPathInfo
    from pynixd_store.add import ImportSettings
    from pynixd_store.collect import OnDelete
    from pynixd_store.engine import StoreEngine
    from pynixd_store.local_store_db import LocalStoreDB, SyncReader
    from pynixd_store.manifest import Manifest
    from pynixd_store.open_delta import OpenDelta
    from pynixd_store.payload import Payload
    from pynixd_store.source import Source

    from .connection import ClientConn, Connection


class Signatures(Enum):
    """What the store's settings and a client's keys make of a path's signatures."""

    TRUSTED = auto()
    UNTRUSTED = auto()
    UNCHECKED = auto()
    """A relay: its daemon checks the signatures when it imports the path."""


@dataclass(frozen=True)
class Dump:
    """The header of an AddToStore dump."""

    name: str
    method_algo: str
    references: frozenset[str]
    provenance: str = ""


@dataclass(frozen=True)
class Write:
    """One write as the router sees it. *op* names the route it follows.

    An op of several paths asks once with no *info*, and once per path with it.
    """

    op: str
    repair: bool = False
    info: ValidPathInfo | None = None
    dump: Dump | None = None


@dataclass(frozen=True)
class Facts:
    """What the reasons read of the store."""

    writable: bool
    settings: ImportSettings
    read_only: bool = False
    """A read-only store: the engine takes each write, and SQLite refuses the first change, as in Nix."""


def _database(write: Write, facts: Facts) -> str | None:
    return None if facts.writable or facts.read_only else "the store database is not writable"


def parse_dump_header(dump: Dump, features: frozenset[str]) -> tuple[Method, str]:
    """The method and algorithm of *dump*, or :exc:`ValueError` with Nix's refusal of its header.

    Nix refuses these before it reads the body (``daemon.cc:420``), so pynixd needs no daemon for them. A name
    or an address Nix cannot make a path of fails later, in :func:`content_addressed_path`, after the hash.
    """
    method, algo = parse_method_algo(dump.method_algo, features)
    if method is Method.TEXT and algo != "sha256":
        raise ValueError(text_needs_sha256(dump.name, algo))
    return method, algo


def nix_refusal(write: Write, features: frozenset[str]) -> str | None:
    """What Nix refuses of *write* before the body: a dump's header, or the method and algorithm of a NAR's address.

    ``ContentAddress::parseOpt`` reads a NAR's address off the wire (``daemon.cc:924``, ``worker-protocol.cc:380`` for
    AddMultipleToStore), so a feature it lacks fails there, as a dump's header does.
    """
    try:
        if write.dump is not None:
            parse_dump_header(write.dump, features)
        elif write.info is not None and write.info.info.ca is not None and str(write.info.info.ca):
            parse_method_algo(str(write.info.info.ca), features)
    except ValueError as error:
        return str(error)
    return None


def pynixd_import(info: ValidPathInfo, *, repair: bool = False) -> Write:
    """A NAR pynixd itself fetched or received: a substitution, or the HTTP cache's upload.

    It follows AddToStoreNar's route, so a deployment that keeps that op on
    the daemon keeps these imports there too.
    """
    return Write(op="AddToStoreNar", repair=repair, info=info)


REASONS: tuple[Callable[[Write, Facts], str | None], ...] = (_database,)
"""What the engine refuses of a write on the ``pynixd`` route, first match wins."""


def first_reason(
    write: Write, facts: Facts, reasons: Sequence[Callable[[Write, Facts], str | None]] = REASONS
) -> str | None:
    for reason in reasons:
        why = reason(write, facts)
        if why is not None:
            return why
    return None


async def _client_log(conn: ClientConn | None, level: Verbosity, text: str) -> None:
    """A line Nix prints in the daemon, sent to the client.

    ``TunnelLogger::log`` (``daemon.cc:89``) drops a line above the client's
    verbosity. Before SetOptions the daemon has its own, ``lvlInfo``
    (``logging.cc:161``).
    """
    if conn is None:
        return
    verbosity = conn.options.verbosity if conn.options is not None else Verbosity.INFO
    if level <= verbosity:
        await conn.send(LogNext(text=f"{text}\n"))


def _overrides() -> Mapping[str, str]:
    client = current().client
    return client.options.overrides if client is not None and client.options is not None else {}


def _override(name: str) -> bool | None:
    """The session's *name*: ``ClientSettings::apply`` (``daemon.cc:233``) sets it for the worker's adds too."""
    value = _overrides().get(name)
    return {"true": True, "false": False}.get(value) if value is not None else None


async def no_root(path: str) -> None:
    return None


@dataclass(frozen=True)
class WriteClient:
    """What a write needs of the client session it serves, besides the session's client."""

    #: Holds a path for the session (``local-store.cc:1052``). nixidae/nixidae#1007.
    root: Callable[[str], Awaitable[None]] = no_root
    metered: bool = False


def session_reader(db: LocalStoreDB) -> SyncReader | None:
    """The session's synchronous reader when it reads *db*, else ``None``.

    A session opens its reader on the local store. A backend that answers for that session, a path
    :attr:`PynixdContext.output_locations <pynixd.context.PynixdContext.output_locations>` maps to it, reads its own
    database through the pool (nixidae/nixidae#1358).
    """
    client = current().client
    reader = client.sync_reader if client is not None else None
    return reader if reader is not None and reader.db_path == db.db_path else None


def _add_meter(client: WriteClient) -> metrics.TransferMeter:
    return metrics.TransferMeter(
        enabled=client.metered,
        byte_counter=metrics.NAR_ADD_BYTES,
        path_counter=metrics.NAR_ADD_PATHS,
        duration=metrics.NAR_ADD_DURATION,
    )


async def _forward_metered(
    paths: AsyncIterator[tuple[ValidPathInfo, Source]], metered: bool
) -> AsyncGenerator[tuple[ValidPathInfo, Source]]:
    meter = metrics.TransferMeter(
        enabled=metered,
        byte_counter=metrics.NAR_FORWARD_BYTES,
        path_counter=metrics.NAR_FORWARD_PATHS,
        duration=metrics.NAR_FORWARD_DURATION,
    )
    async for info, nar in paths:
        yield info, Metered(nar, meter.on_bytes)
        meter.finish()


@dataclass
class EngineWrites:
    """pynixd's engine writes one store pynixd manages. Each write method has Nix's name.

    Each write is refused before its body as Nix refuses it, then by the first of *reasons*.
    """

    engine: StoreEngine
    store_id: str
    #: The store's path-info cache, told of each path the engine adds.
    remember: Callable[[ValidPathInfo], None]
    reasons: Sequence[Callable[[Write, Facts], str | None]] = field(default=REASONS)
    #: ``autoGC()`` before the engine writes an import's NAR: the store's AutoGC (``auto_gc.py``), when it has one.
    before_import: Callable[[], Awaitable[None]] | None = None

    async def why_not_the_engine(self, write: Write) -> str | None:
        """What the engine refuses of *write*, or ``None`` when it takes it."""
        facts = Facts(
            writable=self.engine.writable, settings=await self.engine.settings(), read_only=self.engine.read_only
        )
        return first_reason(write, facts, self.reasons)

    async def refuse(self, write: Write) -> None:
        """Raise Nix's refusal of *write*, or the first of the reasons; return when the engine takes it."""
        # The daemon refuses Nix's case before it reads the body and closes, and under load a forward then reads a
        # reset connection, not the error (nixidae/nixidae#1270).
        refusal = nix_refusal(write, (await self.engine.settings()).experimental_features)
        if refusal is not None:
            raise PynixdError(refusal)
        reason = await self.why_not_the_engine(write)
        if reason is not None:
            raise PynixdError(reason)

    async def signatures(self, info: ValidPathInfo, overrides: Mapping[str, str]) -> Signatures:
        """``LocalStore::pathInfoIsUntrusted`` (``local-store.cc:1036``) under a client's key *overrides*."""
        settings = await self.engine.settings()
        if not settings.require_sigs:
            return Signatures.TRUSTED
        try:
            self.engine.check_signatures(info, settings, overrides, [])
        except AddError:
            return Signatures.UNTRUSTED
        return Signatures.TRUSTED

    async def _check_signatures(self, info: ValidPathInfo, settings: ImportSettings) -> None:
        """``pathInfoIsUntrusted`` and its refusal (``local-store.cc:1048``), with the client's key overrides."""
        warnings: list[str] = []
        try:
            self.engine.check_signatures(info, settings, _overrides(), warnings)
        finally:
            # Nix prints each warning as it checks, before any refusal.
            conn = current().client
            if conn is not None:
                for warning in warnings:
                    await conn.send(LogNext(text=f"{warning}\n"))

    async def _engine_add(
        self,
        info: ValidPathInfo,
        payload: Payload,
        settings: ImportSettings,
        *,
        repair: bool,
        dont_check_sigs: bool,
        client: WriteClient,
        root: bool,
    ) -> None:
        """``LocalStore::addToStore`` (``local-store.cc:1046``): the signatures, then the root, then the bytes."""
        try:
            if not dont_check_sigs and settings.require_sigs:
                await self._check_signatures(info, settings)
            if root:
                await client.root(str(info.path))
            await self._before_import()
            await self.engine.add_to_store(
                info,
                payload,
                repair=repair,
                ignored_acls=settings.ignored_acls,
                auto_optimise=_override("auto-optimise-store"),
                fsync=_override("fsync-store-paths"),
                report=partial(_client_log, current().client),
            )
        finally:
            self.engine.invalidate_path_info_cache_for(info.path)

    async def add_to_store(self, write: Write, source: Source, *, dont_check_sigs: bool, client: WriteClient) -> None:
        """AddToStoreNar (op 39): ``Store::addToStore`` with a NAR. The client holds the path already."""
        info = write.info
        if info is None:
            raise ValueError("AddToStoreNar carries its info")
        await self.refuse(write)
        meter = _add_meter(client)
        await self._engine_add(
            info,
            Nar(Metered(source, meter.on_bytes)),
            await self.engine.settings(),
            repair=write.repair,
            dont_check_sigs=dont_check_sigs,
            client=client,
            root=False,
        )
        meter.finish()

    async def open_delta(self, write: Write, found: Manifest) -> OpenDelta | None:
        """The stage of a delta (:meth:`StoreEngine.open_delta <pynixd_store.engine.StoreEngine.open_delta>`), or
        ``None`` when the path is valid already. The client holds the path already, and closes what it gets."""
        info = write.info
        if info is None:
            raise ValueError("a delta carries its info")
        await self.refuse(write)
        if not write.repair and await self.engine.is_valid_path_uncached(str(info.path)):
            return None
        return await self.engine.open_delta(as_copied(info), found)

    async def add_delta(
        self, write: Write, opened: OpenDelta, source: Source, *, dont_check_sigs: bool, client: WriteClient
    ) -> None:
        """AddToStoreNar's route, with the tree *opened* holds and the files it lacks from *source*. *client* roots the
        path before its bytes, as for any add."""
        info = opened.info
        await self.refuse(write)
        await self._engine_add(
            info,
            Delta(opened, source),
            await self.engine.settings(),
            repair=write.repair,
            dont_check_sigs=dont_check_sigs,
            client=client,
            root=True,
        )

    async def add_to_store_from_dump(
        self,
        write: Write,
        source: Source,
        *,
        client: WriteClient,
        sign: Callable[[ValidPathInfo, Connection | None], Awaitable[ValidPathInfo]],
    ) -> ValidPathInfo:
        """AddToStore (op 7): ``Store::addToStoreFromDump``, then *sign*."""
        dump = write.dump
        if dump is None:
            raise ValueError("AddToStore carries its dump")
        await self.refuse(write)
        meter = _add_meter(client)
        settings = await self.engine.settings()
        method, algo = parse_dump_header(dump, settings.experimental_features)
        await self._before_import()
        reader = session_reader(self.engine.db)
        path = await self.engine.add_to_store_from_dump(
            dump.name,
            method,
            algo,
            dump.references,
            Metered(source, meter.on_bytes),
            root=client.root,
            repair=write.repair,
            provenance=dump.provenance,
            ignored_acls=settings.ignored_acls,
            auto_optimise=_override("auto-optimise-store"),
            fsync=_override("fsync-store-paths"),
            report=partial(_client_log, current().client),
            reader=reader,
        )
        meter.finish()
        # `invalidatePathInfoCacheFor`: a path valid before this op may hold a negative entry.
        self.engine.invalidate_path_info_cache_for(path)
        added = await self.engine.query_path_info(path, reader=reader)
        if added is None:
            raise RuntimeError(f"pynixd added '{path}', and the store database does not hold it")
        added = await sign(added, None)
        self.remember(added)
        return added

    async def add_multiple_to_store(
        self,
        write: Write,
        count: int,
        paths: AsyncIterator[tuple[ValidPathInfo, Source]],
        *,
        dont_check_sigs: bool,
        client: WriteClient,
    ) -> None:
        """AddMultipleToStore (op 44), the loop of ``daemon.cc:505``: ``addToStore`` per path, in stream order.

        Each NAR of *paths* is read to its end before the next path. The first
        error or refusal ends the op, and the paths before it stay valid.
        """
        await self.refuse(write)
        settings = await self.engine.settings()
        meter = _add_meter(client)
        async for info, nar in paths:
            await checkpoint()
            # `daemon.cc:515`: for every client, not only an untrusted one.
            copied = as_copied(info)
            await self.refuse(replace(write, info=copied))
            # `daemon.cc:518`: each path is added with the op's repair flag.
            await self._engine_add(
                copied,
                Nar(nar),
                settings,
                repair=write.repair,
                dont_check_sigs=dont_check_sigs,
                client=client,
                root=True,
            )
            if meter.on_bytes is not None:
                meter.on_bytes(copied.info.nar_size)
            meter.finish()

    async def _before_import(self) -> None:
        if self.before_import is not None:
            await self.before_import()

    async def add_indirect_root(self, path: str) -> AddIndirectRootResponse:
        """AddIndirectRoot (op 12): ``LocalStore::addIndirectRoot``."""
        await self.engine.add_indirect_root(path)
        return AddIndirectRootResponse.fast(value=1)

    async def add_perm_root(
        self, store_path: str, gc_root: str, *, hold: Callable[[str], Awaitable[None]]
    ) -> AddPermRootResponse:
        """AddPermRoot (op 47): ``IndirectRootStore::addPermRoot``. *hold* is the session's temporary root."""
        return AddPermRootResponse.fast(gc_root=await self.engine.add_perm_root(store_path, gc_root, hold=hold))

    async def add_signatures(self, path: str, sigs: Iterable[Signature]) -> AddSignaturesResponse:
        """AddSignatures (op 37): ``LocalStore::addSignatures``. The engine forgets the path's cached info itself."""
        await self.engine.add_signatures(path, sigs)
        return AddSignaturesResponse.fast(value=1)

    async def add_build_log(self, path: str, log: bytes) -> AddBuildLogResponse:
        """AddBuildLog (op 45): ``LocalStore::addBuildLog``. The log is read whole, as Nix drains it before writing."""
        await self.engine.add_build_log(path, log)
        return AddBuildLogResponse.fast(value=1)

    async def optimise_store(self, *, hold: Callable[[str], Awaitable[None]]) -> OptimiseStoreResponse:
        """OptimiseStore (op 34): ``LocalStore::optimiseStore``. *hold* is the session's temporary root.

        pynixd sends the summary line, as Nix's ``printInfo`` does
        (``optimise-store.cc:328``); the parity suite's :func:`_builds` reads it.
        """
        await self.engine.optimise_store(hold=hold, report=partial(_client_log, current().client))
        return OptimiseStoreResponse.fast(value=1)

    async def verify_store(
        self,
        *,
        check_contents: bool,
        repair: bool,
        repair_path: Callable[[str], Awaitable[None]] | None = None,
    ) -> VerifyStoreResponse:
        """VerifyStore (op 35): ``LocalStore::verifyStore``. Returns whether it found errors.

        A *repair* request needs *repair_path*, pynixd's ``Store::repairPath``.
        The handler refuses an untrusted repair before this. pynixd sends the
        lines Nix prints; the parity suite's :func:`_queries` reads them.
        """
        if repair and repair_path is None:
            raise ValueError(f"store {self.store_id}: a VerifyStore repair needs a goal engine to repair paths")
        errors = await self.engine.verify_store(
            check_contents=check_contents,
            report=partial(_client_log, current().client),
            repair=repair_path if repair else None,
        )
        return VerifyStoreResponse.fast(value=int(errors))

    async def collect_garbage(
        self,
        request: CollectGarbageRequest,
        *,
        censor: bool = False,
        links: LinksCleanup = LinksCleanup.SWEEP,
        on_delete: OnDelete | None = None,
        spare: Spare = Spare.NOTHING,
        asker: Hashable | None = None,
    ) -> CollectGarbageResponse:
        """CollectGarbage (op 20): ``LocalStore::collectGarbage``. The handler has refused what Nix refuses.

        pynixd sends the lines Nix prints, and the session's overrides reach
        ``keep-outputs`` and ``keep-derivations``.
        """
        gc_paths = request.with_both_shapes().gc_paths
        named = None if gc_paths is None or gc_paths.whole_store else gc_paths
        options = GCOptions(
            action=GCAction(request.action),
            paths=None if named is None else frozenset(path.path for path in named.paths),
            delete_referrers=named is not None and bool(named.delete_referrers),
            max_freed=request.max_freed,
            ignore_liveness=bool(request.ignore_liveness),
            censor=censor,
            links=links,
            on_delete=on_delete,
            spare=spare,
            asker=asker,
        )
        results = await self.engine.collect_garbage(
            options,
            settings=await self.engine.gc_settings(_overrides()),
            report=partial(_client_log, current().client),
        )
        return CollectGarbageResponse.fast(
            paths_deleted=set(results.paths), bytes_freed=results.bytes_freed, obsolete=0
        )

    async def import_nar(
        self,
        info: ValidPathInfo,
        source: Source,
        *,
        dont_check_sigs: bool,
        repair: bool = False,
        tree: Path | None = None,
    ) -> None:
        """A NAR pynixd itself fetched or received: a substitution, or the HTTP cache's upload.

        *tree* is the path's files in a store on this machine. The engine copies them and reads
        nothing from *source*. An engine that keeps no files, a bucket store's, reads *source* instead: the
        tree is a fast path the substitution queue offers for any local substituter.
        """
        await self.refuse(pynixd_import(info, repair=repair))
        await self.engine.import_nar(
            info,
            Tree(tree) if tree is not None and self.engine.keeps_files else Nar(source),
            dont_check_sigs=dont_check_sigs,
            repair=repair,
        )

    async def register_in_place(self, infos: Sequence[ValidPathInfo], *, dont_check_sigs: bool) -> None:
        """Paths whose files an in-place substituter already put in the store: registered, no file written or deleted.

        nixidae/nixidae#1975. The ones already valid stay as they are. Each needs its files, so a substituter that
        answered and did not place them fails here and registers nothing.
        """
        for info in infos:
            await self.refuse(pynixd_import(info))
        held = await self.engine.query_valid_paths(str(info.path) for info in infos)
        new = [info for info in infos if info.path not in held]
        if not new:
            return
        settings = await self.engine.settings()
        if not dont_check_sigs and settings.require_sigs:
            for info in new:
                try:
                    self.engine.check_signatures(info, settings, {}, [])
                except AddError as error:
                    raise PynixdError(
                        f"{error}; an in-place substituter's registration has no signatures, so its URL needs"
                        " `?trusted=1`"
                    ) from error
        files = self.engine.layout.real_store_dir
        if missing := [str(info.path) for info in new if not await anyio.Path(files / info.path.name).exists()]:
            raise PynixdError(f"pynixd cannot register '{missing[0]}': the substituter did not put its files in place")
        roots = self.engine.temp_roots()
        try:
            for info in new:
                if not await roots.add(info.path):
                    raise AddError(f"pynixd cannot write a temporary root for '{info.path}'")
            await self.engine.register_valid_paths(new)
        finally:
            with anyio.CancelScope(shield=True):
                await roots.close()
        for info in new:
            self.remember(info)


@dataclass(frozen=True)
class RelayWrites:
    """A relay's writes: each goes to the store's Nix daemon, which refuses what it refuses.

    The methods take the engine's arguments, so a handler calls either kind the same way.
    """

    daemon: DaemonWrites

    async def signatures(self, info: ValidPathInfo, overrides: Mapping[str, str]) -> Signatures:
        """The daemon checks the signatures when it imports the path."""
        return Signatures.UNCHECKED

    async def add_to_store(self, write: Write, source: Source, *, dont_check_sigs: bool, client: WriteClient) -> None:
        """AddToStoreNar (op 39). The daemon's logger is the tunnel during ``addToStore`` (``daemon.cc:943``).

        nixidae/nixidae#1161.
        """
        info = write.info
        if info is None:
            raise ValueError("AddToStoreNar carries its info")
        meter = _add_meter(client)
        await self.daemon.add_to_store(
            info, source, repair=write.repair, dont_check_sigs=dont_check_sigs, on_bytes=meter.on_bytes
        )
        meter.finish()

    async def add_to_store_from_dump(
        self,
        write: Write,
        source: Source,
        *,
        client: WriteClient,
        sign: Callable[[ValidPathInfo, Connection | None], Awaitable[ValidPathInfo]],
    ) -> ValidPathInfo:
        """AddToStore (op 7), then *sign* over the daemon connection."""
        dump = write.dump
        if dump is None:
            raise ValueError("AddToStore carries its dump")
        meter = _add_meter(client)
        info = await self.daemon.add_to_store_from_dump(
            dump.name,
            dump.method_algo,
            dump.references,
            source,
            repair=write.repair,
            provenance=dump.provenance,
            root=client.root,
            sign=sign,
            on_bytes=meter.on_bytes,
        )
        meter.finish()
        return info

    async def add_multiple_to_store(
        self,
        write: Write,
        count: int,
        paths: AsyncIterator[tuple[ValidPathInfo, Source]],
        *,
        dont_check_sigs: bool,
        client: WriteClient,
    ) -> None:
        """AddMultipleToStore (op 44). Each NAR of *paths* is read to its end before the next path."""
        async with contextlib.aclosing(_forward_metered(paths, client.metered)) as metered:
            infos = await self.daemon.add_multiple_to_store(
                count, metered, repair=write.repair, dont_check_sigs=dont_check_sigs
            )
        # The session holds each path, as Nix's worker does for its client. nixidae/nixidae#1007.
        for info in infos:
            await client.root(str(info.path))

    async def add_indirect_root(self, path: str) -> AddIndirectRootResponse:
        """AddIndirectRoot (op 12)."""
        return await self.daemon.add_indirect_root(path)

    async def add_perm_root(
        self, store_path: str, gc_root: str, *, hold: Callable[[str], Awaitable[None]]
    ) -> AddPermRootResponse:
        """AddPermRoot (op 47). The daemon holds the path itself."""
        return await self.daemon.add_perm_root(store_path, gc_root)

    async def add_signatures(self, path: str, sigs: Iterable[Signature]) -> AddSignaturesResponse:
        """AddSignatures (op 37)."""
        return await self.daemon.add_signatures(path, sigs)

    async def add_build_log(self, path: str, log: bytes) -> AddBuildLogResponse:
        """AddBuildLog (op 45)."""
        return await self.daemon.add_build_log(path, log)

    async def optimise_store(self, *, hold: Callable[[str], Awaitable[None]]) -> OptimiseStoreResponse:
        """OptimiseStore (op 34). The daemon's own summary line travels in the answer."""
        return await self.daemon.optimise_store()

    async def verify_store(
        self,
        *,
        check_contents: bool,
        repair: bool,
        repair_path: Callable[[str], Awaitable[None]] | None = None,
    ) -> VerifyStoreResponse:
        """VerifyStore (op 35). The daemon repairs; no goal engine repairs for a relay."""
        return await self.daemon.verify_store(check_contents=check_contents, repair=repair)

    async def collect_garbage(
        self,
        request: CollectGarbageRequest,
        *,
        censor: bool = False,
        links: LinksCleanup = LinksCleanup.SWEEP,
        on_delete: OnDelete | None = None,
        spare: Spare = Spare.NOTHING,
        asker: Hashable | None = None,
    ) -> CollectGarbageResponse:
        """CollectGarbage (op 20). The daemon always sweeps, names no size per path and knows no client of
        pynixd, so *links*, *on_delete*, *spare* and *asker* have no effect here."""
        return await self.daemon.collect_garbage(request)

    async def import_nar(
        self,
        info: ValidPathInfo,
        source: Source,
        *,
        dont_check_sigs: bool,
        repair: bool = False,
        tree: Path | None = None,
    ) -> None:
        """A NAR pynixd itself fetched or received. The daemon takes the NAR; *tree* is the engine's alone."""
        with detached():
            await self.daemon.add_to_store(info, source, dont_check_sigs=dont_check_sigs, repair=repair)

    async def register_in_place(self, infos: Sequence[ValidPathInfo], *, dont_check_sigs: bool) -> None:
        """A daemon has no op that registers files already in place: only pynixd's engine does it."""
        del dont_check_sigs
        paths = ", ".join(str(info.path) for info in infos[:1])
        raise PynixdError(f"pynixd cannot register '{paths}' in place: the store is a relay to a Nix daemon")


type StoreWrites = EngineWrites | RelayWrites
"""Who writes a store: the engine of a store pynixd manages, or a relay's daemon."""
