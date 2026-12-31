"""Scheduler-owned substitution queue and availability cache."""

from __future__ import annotations

import contextlib
import time
from collections import deque
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, cast

import anyio
import structlog
from cachetools import TTLCache

from nix_daemon_protocol.ids import LOCAL_STORE_ID
from nix_daemon_protocol.store_dir import store_dir
from nix_daemon_protocol.valid_path_info import ValidPathInfo
from pynixd_store.content_address import content_addressed_path, is_content_addressed, store_path_name
from pynixd_store.parts import Kind, Part, tell, timed
from pynixd_store.source import Pieces
from pynixd_store.url import display_url

from . import metrics
from .answer import Answer
from .exceptions import CacheFault, NarGone, OpNotImplementedError, UpstreamsUnanswered, leaves
from .operation_parts import TimedLimiter
from .serde import StorePath
from .session import NO_SESSION, SharedGroup, detached
from .store import is_binary_cache
from .store.abilities import InPlaceStore, LocalFSStore
from .store.engine_store import write_router
from .store_url import reference_key
from .substituters import ClientSubstituters, Substituter

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, AsyncIterator, Awaitable, Callable, Iterable

    from anyio.abc import TaskStatus

    from nix_daemon_protocol.ids import StoreId
    from pynixd_store.content_address import ContentAddress
    from pynixd_store.store_path import StorePath

    from .config import PynixdSettings
    from .connection import ClientConn
    from .context import PynixdContext
    from .store import Store
    from .store.binary_cache import BinaryCacheStore, NarInfo

log = structlog.get_logger(__name__)
_NAR_CHUNK_SIZE = 1024 * 256


def _split_asked_last(stores: Iterable[Substituter]) -> tuple[list[Substituter], list[Substituter]]:
    """*stores* in two groups: the ones asked at once, then the ones asked when all of those missed."""
    first = [store for store in stores if not store.asked_last]
    last = [store for store in stores if store.asked_last]
    return first, last


def path_in_store(path: StorePath, store: Store, ca: ContentAddress | None) -> StorePath | None:
    """The name *path* has in *store*, or ``None`` when Nix does not look for it there.

    ``querySubstitutablePathInfos`` (``store-api.cc:457``) makes a content-addressed path again for the substituter's
    store directory, and skips a substituter of another directory for any other path.
    """
    if store.store_dir == store_dir():
        return path
    if ca is None:
        return None
    there = content_addressed_path(ca, store_path_name(str(path)), (), store.store_dir)
    return StorePath.in_store(there, store.store_dir)


@dataclass(frozen=True)
class SubstitutionQueryResult:
    """Cached path-info query result for one path on one substituter."""

    store_id: StoreId
    path_info: ValidPathInfo | None
    query_succeeded: bool
    download_size: int = 0
    """The narinfo's ``FileSize``; 0 for a store that serves no narinfo, as ``misc.cc:139`` reads it."""
    store_path: StorePath | None = None
    """The name the substituter holds the path under, when its store directory gives another (:func:`path_in_store`)."""

    @property
    def found(self) -> bool:
        return self.path_info is not None


@dataclass(frozen=True)
class SubstitutionAvailability:
    """Fast availability answer for planning and graph traversal."""

    available: bool
    nar_size: int | None = None
    download_size: int | None = None
    references: frozenset[str] = frozenset()
    """What the path names, so a plan counts its closure (``misc.cc:318``)."""

    @classmethod
    def unavailable(cls) -> SubstitutionAvailability:
        return cls(available=False)

    @classmethod
    def from_query_result(cls, result: SubstitutionQueryResult) -> SubstitutionAvailability:
        if result.path_info is None:
            return cls.unavailable()
        info = result.path_info.info
        return cls(
            available=True,
            nar_size=info.nar_size,
            download_size=result.download_size,
            references=frozenset(str(reference) for reference in info.references),
        )


@dataclass(frozen=True)
class SubstitutionCandidate:
    """Selected substituter source for one path."""

    substituter: Substituter
    path_info: ValidPathInfo
    download_size: int = 0
    """The narinfo's ``FileSize``, as :attr:`SubstitutionQueryResult.download_size`."""
    store_path: StorePath | None = None
    """As :attr:`SubstitutionQueryResult.store_path`."""


@dataclass(frozen=True)
class SubstitutionImportResult:
    """Result of importing one path into the local store."""

    substituted: bool
    path: StorePath
    candidate: SubstitutionCandidate | None = None
    error: str = ""
    gone: bool = False
    """The substituter no longer has the NAR; Nix treats that as no substitute (``substitution-goal.cc:270``)."""


@dataclass(frozen=True)
class UpstreamNarinfo:
    """One upstream's ``.narinfo`` answer, raw text and winner attached.

    The HTTP cache serves the winner's text with only the URL line
    rewritten, so the race keeps the bytes the parse would throw away.
    Issue #85.
    """

    raw: str
    store: Store
    info: NarInfo


@dataclass
class _UpstreamNarinfoRace:
    """Settles once: first positive wins, stragglers keep recording.

    A waiter returns on the first answer without cancelling the rest, so
    a later NAR redirect still ranks every store that answered. Issue #85.
    """

    remaining: int
    event: anyio.Event = field(default_factory=anyio.Event)
    winner: UpstreamNarinfo | None = None
    unanswered: bool = False
    """Whether a store gave no answer, so that no winner is no proof of a miss."""
    lock: anyio.Lock = field(default_factory=anyio.Lock)


class SubstitutionHealthLog:
    """Fixed-size per-store substitution query health log."""

    def __init__(self, settings: PynixdSettings) -> None:
        self._entries: deque[bool] = deque(maxlen=settings.substitution_health_window)
        self._min_entries = max(
            1,
            int(settings.substitution_health_window * settings.substitution_health_min_fill_ratio),
        )
        self._min_success_ratio = settings.substitution_health_min_success_ratio

    def record(self, *, query_succeeded: bool) -> None:
        self._entries.append(query_succeeded)

    @property
    def is_healthy(self) -> bool:
        if len(self._entries) < self._min_entries:
            return True
        successes = sum(1 for entry in self._entries if entry)
        return successes / len(self._entries) > self._min_success_ratio


class SubstitutionQueue:
    """Owns substitution availability state for the scheduler singleton."""

    def __init__(self, ctx: PynixdContext) -> None:
        self.ctx = ctx
        self.stores_opened: anyio.Event | None = None
        """Set once the server's stores have opened; ``None`` where no start opens them. Each query waits for it."""
        settings = ctx.settings
        self.positive = cast(
            "TTLCache[StorePath, dict[StoreId, SubstitutionQueryResult], float]",
            TTLCache(maxsize=settings.substitution_cache_maxsize, ttl=settings.substitution_positive_ttl),
        )
        self.negative = cast(
            "TTLCache[StorePath, dict[StoreId, SubstitutionQueryResult], float]",
            TTLCache(maxsize=settings.substitution_cache_maxsize, ttl=settings.substitution_negative_ttl),
        )
        self.health: dict[StoreId, SubstitutionHealthLog] = {}
        self._probes = SharedGroup("SubstitutionQueue")
        """The probes that outlive their lookup: the stragglers of a race, and the unhealthy stores."""
        self._active_imports: dict[
            tuple[StorePath, tuple[StoreId, ...], bool, bool], Answer[SubstitutionImportResult]
        ] = {}
        """Each running import by path, stores, repair, and whether the caller checked the signatures."""
        """One import for each path, substituter set and repair flag: a client must not join an import from another's set."""
        # Created on first use: a limiter needs the running loop.
        self._import_limit: anyio.CapacityLimiter | None = None
        self._import_slots = 16
        self._http_races: dict[str, _UpstreamNarinfoRace] = {}
        self._http_hash_paths = cast(
            "TTLCache[str, StorePath, float]",
            TTLCache(maxsize=settings.substitution_cache_maxsize, ttl=settings.substitution_positive_ttl),
        )
        self._http_hash_negative = cast(
            "TTLCache[str, None, float]",
            TTLCache(maxsize=settings.substitution_cache_maxsize, ttl=settings.http_upstream_negative_ttl),
        )
        self._negative_hash_paths = cast(
            "TTLCache[str, StorePath, float]",
            TTLCache(maxsize=settings.substitution_cache_maxsize, ttl=settings.substitution_negative_ttl),
        )
        """The path behind each hash ``negative`` holds, so a ``.narinfo`` request can find it."""
        self.client_substituters = ClientSubstituters(settings)
        self._configured: dict[StoreId, Substituter] = {}
        """The substituter of each configured backend, made once, so the lists compare them by identity."""
        self.restarting: tuple[str, ...] = ()
        """The configured substituters whose backend failed its start."""

    def note_failed_start(self, store: Store) -> None:
        """*store*, a configured backend, failed its start: its URLs start again after a cooldown.

        The deviation of :meth:`ClientSubstituters._backend`: the queries answer
        without it until it starts.
        """
        if not store.no_schedule or store.reference_key is None:
            return
        urls = [url for url in self.ctx.trust.substituters if reference_key(url) == store.reference_key]
        for url in urls:
            retry_in = self.client_substituters.start_failed(url)
            log.warning("substituter_restarts_later", store_id=store.store_id, url=display_url(url), retry_in=retry_in)
        self.restarting = (*self.restarting, *(url for url in urls if url not in self.restarting))

    async def _opened(self) -> None:
        """Wait for the stores the server opens at its start, so a query in the first seconds misses none."""
        if self.stores_opened is not None:
            await self.stores_opened.wait()

    async def substituters_for(self, client: ClientConn | None) -> tuple[Substituter, ...]:
        """The backends that stand for the substituters *client* reaches, in its order.

        A client's ``substituters`` replaces the store's own list (``substituters.py``).
        A substituter with no backend is left out. ``use-substitutes`` off leaves none (``worker.cc:32``).
        """
        options = client.options if client is not None else None
        if options is not None and not options.use_substitutes:
            return ()
        await self._opened()
        overrides = options.overrides if options is not None else {}
        named = overrides.get("substituters", overrides.get("binary-caches"))
        if named is None:
            configured = tuple(self.substituters())
            if not self.restarting:
                return configured
            restarted = await self.client_substituters.resolve(self.restarting, self.configured_substituters())
            return (*configured, *(store for store in restarted if store not in configured and self._started(store)))
        # Resolved over every configured backend, started or not: one that still starts stands for its URL, so no
        # second backend opens for it; the query skips it until its start ends.
        resolved = tuple(
            store
            for store in await self.client_substituters.resolve(named.split(), self.configured_substituters())
            if self._started(store)
        )
        joining = tuple(store for store in self.substituters() if store.joins_every_client)
        if not joining:
            return resolved
        return (*resolved, *(store for store in joining if store not in resolved))

    @contextlib.asynccontextmanager
    async def running(self) -> AsyncIterator[None]:
        """Run the probes and hold the client's backends for the body of this block; a lookup outside it raises."""
        async with self.client_substituters.running(), self._probes.running():
            yield

    async def serve(self, *, task_status: TaskStatus[None]) -> None:
        """Run the probes until cancelled, for an owner's task group."""
        async with self.running():
            task_status.started()
            await anyio.sleep_forever()

    async def close(self) -> None:
        await self._probes.aclose()
        await self.client_substituters.close()

    async def can_substitute(
        self, path: StorePath, stores: Iterable[Substituter] | None = None, *, ca: ContentAddress | None = None
    ) -> SubstitutionAvailability:
        """Whether one of *stores*, the daemon's list without it, holds *path*: the first to say so wins.

        *ca* is the path's content address, which a substituter of another store directory needs.
        """
        await self._opened()
        stores = self._reaching(path, self.substituters() if stores is None else stores, ca)
        first, last = _split_asked_last(stores)
        found = await self._can_substitute_from(path, first, ca)
        if found.available or not last:
            return found
        return await self._can_substitute_from(path, last, ca)

    async def _can_substitute_from(
        self, path: StorePath, stores: list[Substituter], ca: ContentAddress | None
    ) -> SubstitutionAvailability:
        cached = self._cached_positive(path, stores)
        if cached is not None:
            return SubstitutionAvailability.from_query_result(cached)

        if not stores:
            return SubstitutionAvailability.unavailable()

        to_probe = [store for store in stores if not self._has_cached_result(path, store.store_id)]
        if not to_probe:
            return SubstitutionAvailability.unavailable()

        done = anyio.Event()
        lock = anyio.Lock()
        first_positive: SubstitutionQueryResult | None = None
        healthy_pending = {store.store_id for store in to_probe if self.should_wait_for(store.store_id)}

        async def probe_store(store: Substituter) -> None:
            nonlocal first_positive
            result = await self._query_store(path, store, ca)
            self.record_query_result(path, result)
            async with lock:
                if result.found and first_positive is None:
                    first_positive = result
                    done.set()
                healthy_pending.discard(result.store_id)
                if not healthy_pending:
                    done.set()

        for store in to_probe:
            self._spawn_probe(probe_store, store)

        if not healthy_pending:
            return SubstitutionAvailability.unavailable()

        await done.wait()
        if first_positive is not None:
            return SubstitutionAvailability.from_query_result(first_positive)
        return SubstitutionAvailability.unavailable()

    async def get_substituter(
        self, path: StorePath, stores: Iterable[Substituter] | None = None, *, ca: ContentAddress | None = None
    ) -> SubstitutionCandidate | None:
        """The highest-priority of *stores*, the daemon's list without it, that holds *path*; the first listed wins a tie.

        *ca* as for :meth:`can_substitute`.
        """
        await self._opened()
        stores = self._reaching(path, self.substituters() if stores is None else stores, ca)
        best = None
        for group in _split_asked_last(stores):
            if not group:
                continue
            stale_stores = [store for store in group if not self._has_cached_result(path, store.store_id)]
            if stale_stores:
                await self._query_stores_for_selection(path, stale_stores, ca)
            if (best := self._best_candidate_from_cache(path, group)) is not None:
                return best
        return best

    async def get_substituters(
        self, path: StorePath, stores: Iterable[Substituter], *, ca: ContentAddress | None = None
    ) -> list[SubstitutionCandidate]:
        """Each of *stores* that holds *path*, by priority; the first listed wins a tie. *ca* as for :meth:`can_substitute`."""
        await self._opened()
        reaching = self._reaching(path, stores, ca)
        for group in _split_asked_last(reaching):
            stale_stores = [store for store in group if not self._has_cached_result(path, store.store_id)]
            if stale_stores:
                await self._query_stores_for_selection(path, stale_stores, ca)
            if candidates := self._candidates_from_cache(path, group):
                return candidates
        return []

    async def substitute(
        self,
        path: StorePath,
        stores: Iterable[Substituter] | None = None,
        *,
        repair: bool = False,
        ca: ContentAddress | None = None,
        checked: bool = False,
    ) -> SubstitutionImportResult:
        """Import *path* from *stores*, the daemon's list without it, once for every caller that asks while it runs.

        The import runs in the queue's task group, so a caller that leaves cancels its own wait and not the
        import of the others. With *repair*, the import writes over a valid path (``substitution-goal.cc:236``).
        *checked* says the caller checked the signatures with the client's keys, which the import does not know.
        """
        await self._opened()
        chosen = tuple(self.substituters() if stores is None else stores)
        key = (path, tuple(store.store_id for store in chosen), repair, checked)
        answer = self._active_imports.get(key)
        if answer is None:
            answer = Answer()
            self._probes.spawn(self._answer_the_import, path, chosen, key, answer, ca, session=NO_SESSION)
            self._active_imports[key] = answer
            return await answer.wait()
        with timed("shared import", Kind.SHARED_IMPORT):
            return await answer.wait()

    async def _answer_the_import(
        self,
        path: StorePath,
        stores: tuple[Substituter, ...],
        key: tuple[StorePath, tuple[StoreId, ...], bool, bool],
        answer: Answer[SubstitutionImportResult],
        ca: ContentAddress | None,
    ) -> None:
        try:
            answer.set(await self._substitute_uncached(path, stores, repair=key[2], ca=ca, checked=key[3]))
        except Exception as e:
            answer.set_exception(e)
        finally:
            self._active_imports.pop(key, None)
            if not answer.done():
                answer.set_exception(RuntimeError("the substitution queue closed during the import"))

    def record_query_result(self, path: StorePath, result: SubstitutionQueryResult) -> None:
        cache = self.positive if result.found else self.negative
        if not result.found:
            self._negative_hash_paths[path.hash_part()] = path
        per_store = cache.setdefault(path, {})
        per_store[result.store_id] = result
        self.health_for(result.store_id).record(query_succeeded=result.query_succeeded)

    def forget_refused(self, path: StorePath, store_id: StoreId) -> None:
        """Drop *store_id*'s answer for *path*, whose signatures a client refused: the next request asks again.

        A signature added there later is then seen at once, not after :attr:`substitution_positive_ttl`. sg1,
        2026-11-28: ekn signed a path the nodes had asked about, and every node refused it until it restarted.
        nixidae/nixidae#1674.
        """
        if (per_store := self.positive.get(path)) is not None:
            per_store.pop(store_id, None)

    def health_for(self, store_id: StoreId) -> SubstitutionHealthLog:
        log = self.health.get(store_id)
        if log is None:
            log = SubstitutionHealthLog(self.ctx.settings)
            self.health[store_id] = log
        return log

    def should_wait_for(self, store_id: StoreId) -> bool:
        healthy = self.health_for(store_id).is_healthy
        metrics.SUBSTITUTER_WAITED_FOR.labels(store_id=store_id).set(1 if healthy else 0)
        return healthy

    def configured_substituters(self) -> Iterable[Substituter]:
        """Every substituter backend of the daemon's list, ordered by id; one that has not opened stands for its URL too."""
        return (
            self._substituter_of(store)
            for store_id, store in sorted(self.ctx.stores.items(), key=lambda item: str(item[0]))
            if store_id != LOCAL_STORE_ID and store.no_schedule
        )

    def _substituter_of(self, store: Store) -> Substituter:
        substituter = self._configured.get(store.store_id)
        if substituter is None or substituter.store is not store:
            substituter = self._configured[store.store_id] = store.spec.to_substituter(store)
        return substituter

    def substituters(self) -> Iterable[Substituter]:
        """The configured substituter backends that a query may ask: the ones whose start ended and that opened."""
        return (store for store in self.configured_substituters() if store.opened and self._started(store))

    def _started(self, substituter: Substituter) -> bool:
        """Whether *substituter*'s store has ended its start (:meth:`PynixdContext.started <pynixd.context.PynixdContext.started>`)."""
        return self.ctx.started(substituter.store)

    def stores_with_ids(self, ids: Iterable[str]) -> tuple[Substituter, ...]:
        """The substituter backends with *ids*, in that order: the daemon's and the ones clients named."""
        known = {str(store.store_id): store for store in self.substituters()}
        known |= {str(store.store_id): store for store in self.client_substituters.substituters()}
        return tuple(known[store_id] for store_id in ids if store_id in known)

    def http_substituters(self) -> list[Substituter]:
        """Binary cache substituters, HTTP or a directory: the only ones a narinfo race can ask.

        A daemon substituter answers the wire protocol, not ``.narinfo``,
        so the race leaves it out. Issue #85. So does a cache of another store
        directory: the race serves its narinfo text, which names paths there.
        """
        return [store for store in self._caches_by_hash() if store.opened and self._started(store)]

    def _caches_by_hash(self) -> list[Substituter]:
        """:meth:`http_substituters`, with the caches that are not open."""
        return [
            store
            for store in self.configured_substituters()
            if is_binary_cache(store.store) and store.store.store_dir == store_dir() and not store.asked_last
        ]

    async def race_http_narinfo(self, hash_part: str) -> UpstreamNarinfo | None:
        """Answer one ``.narinfo`` hash from the fastest HTTP substituter.

        Every HTTP substituter is asked at once. The first store with the
        path wins the answer; the rest keep running into the caches, so a
        later NAR redirect still ranks the whole field by priority. A hash
        no store has lands in a brief negative cache. Issue #85.
        """
        if hash_part in self._http_hash_negative:
            return None

        await self._opened()
        stores = self.http_substituters()
        if not stores:
            return None
        # The scheduler asks every substituter before it builds, and the local
        # nix-daemon then asks this cache for the same output. Raced again,
        # the miss cost a trivial local build 2 s, the query timeout, while a
        # remote build asks nothing (nixidae/nixidae#1125).
        if self._every_store_missed(hash_part, stores):
            return None

        cached = await self._cached_http_narinfo(hash_part, stores)
        if cached is not None:
            return cached

        race = self._http_races.get(hash_part)
        if race is None:
            race = _UpstreamNarinfoRace(
                remaining=len(stores),
                unanswered=any(not (store.opened and self._started(store)) for store in self._caches_by_hash()),
            )
            self._http_races[hash_part] = race
            for store in stores:
                self._spawn_probe(self._probe_http_narinfo, hash_part, store, race)

        await race.event.wait()
        self._http_races.pop(hash_part, None)
        if race.winner is None and not race.unanswered:
            self._http_hash_negative[hash_part] = None
        return race.winner

    async def upstream_nar_source(self, hash_part: str) -> tuple[BinaryCacheStore, NarInfo] | None:
        """Highest-priority upstream holding one NAR hash, with its narinfo.

        The hash is a store-path hash from a ``.narinfo`` this cache served.
        Stale stores are queried first so the choice ranks answers and not
        whoever answered fastest. Any upstream's file decompresses to the
        one NAR the served narinfo hashes, so the choice may differ from the
        store that answered the narinfo. Issue #85, nixidae/nixidae#1137.

        A client asks for a NAR that a narinfo offered, and Nix takes a 404 as final. So ``None`` says that every
        upstream was asked for this request and has no such path, and :exc:`UpstreamsUnanswered` is raised when one
        gave no answer. nixidae/nixidae#2359.
        """
        path = self._http_hash_paths.get(hash_part)
        if path is None:
            winner = await self.race_http_narinfo(hash_part)
            if winner is None:
                return None if hash_part in self._http_hash_negative else await self._ask_every_cache(hash_part)
            path = winner.info.path

        stores = self.http_substituters()
        # Read before the queries: an answer may expire while they run.
        holders = set(self.positive.get(path, {}))
        stale = [
            store
            for store in stores
            if not self._has_cached_result(path, store.store_id) and self.should_wait_for(store.store_id)
        ]
        if stale:
            await self._query_stores_for_selection(path, stale, None)
            holders.update(self.positive.get(path, {}))

        ranked = sorted((store for store in stores if store.store_id in holders), key=lambda store: store.priority)
        for substituter in ranked:
            store = substituter.store
            if not is_binary_cache(store):
                continue
            try:
                fetched = await store.fetch_narinfo(hash_part)
            except CacheFault:
                continue
            if fetched is not None and fetched[1].path == path:
                return store, fetched[1]
        return await self._ask_every_cache(hash_part)

    async def _ask_every_cache(self, hash_part: str) -> tuple[BinaryCacheStore, NarInfo] | None:
        """The highest-priority cache that holds *hash_part*, each asked now: no cached answer and no health counts.

        Raises :exc:`UpstreamsUnanswered` when none has it and one did not answer, a cache that is not open included.
        """
        found, unanswered = await self.ask_every_cache(hash_part)
        if found:
            _, store, narinfo = min(found, key=lambda each: each[0].priority)
            return store, narinfo
        if unanswered:
            raise UpstreamsUnanswered("; ".join(f"{store_id}: {why}" for store_id, why in sorted(unanswered.items())))
        return None

    async def ask_every_cache(
        self, hash_part: str
    ) -> tuple[list[tuple[Substituter, BinaryCacheStore, NarInfo]], dict[StoreId, str]]:
        """Each binary cache that holds *hash_part*, and why each other one gave no answer; one that lacks it is in neither."""
        found: list[tuple[Substituter, BinaryCacheStore, NarInfo]] = []
        unanswered: dict[StoreId, str] = {}

        async def ask(substituter: Substituter, store: BinaryCacheStore) -> None:
            try:
                with anyio.fail_after(self.ctx.settings.substitution_query_timeout):
                    fetched = await store.fetch_narinfo(hash_part)
            except (CacheFault, TimeoutError) as ex:
                unanswered[store.store_id] = str(ex) or type(ex).__name__
                return
            if fetched is not None:
                found.append((substituter, store, fetched[1]))

        async with anyio.create_task_group() as tg:
            for substituter in self._caches_by_hash():
                store = substituter.store
                if not is_binary_cache(store):
                    continue
                if not self._started(substituter):
                    unanswered[store.store_id] = "still starting"
                elif store.opened:
                    tg.start_soon(ask, substituter, store)
                else:
                    unanswered[store.store_id] = "not open"
        return found, unanswered

    async def _cached_http_narinfo(self, hash_part: str, stores: list[Substituter]) -> UpstreamNarinfo | None:
        path = self._http_hash_paths.get(hash_part)
        if path is None:
            return None
        positive = self.positive.get(path, {})
        ranked = sorted(
            (store for store in stores if positive.get(store.store_id) is not None),
            key=lambda store: store.priority,
        )
        for substituter in ranked:
            store = substituter.store
            if not is_binary_cache(store):
                continue
            try:
                fetched = await store.fetch_narinfo(hash_part)
            except Exception:
                log.debug("http_cache_narinfo_refetch_failed", store_id=store.store_id, exc_info=True)
                continue
            if fetched is None:
                continue
            raw, info = fetched
            return UpstreamNarinfo(raw=raw, store=store, info=info)
        return None

    async def _probe_http_narinfo(self, hash_part: str, substituter: Substituter, race: _UpstreamNarinfoRace) -> None:
        store = substituter.store
        if not is_binary_cache(store):
            return
        started = time.monotonic()
        try:
            with anyio.fail_after(self.ctx.settings.substitution_query_timeout):
                fetched = await store.fetch_narinfo(hash_part)
        except TimeoutError:
            metrics.SUBSTITUTER_QUERIES.labels(store_id=store.store_id, result="timeout").inc()
            log.warning("substitution_query_timeout", store_id=store.store_id, path=hash_part)
            self.health_for(store.store_id).record(query_succeeded=False)
            race.unanswered = True
        except CacheFault as ex:
            # The health log leaves it out: no build waits for a store that counts as unhealthy, and a cache that
            # fails now and then still holds paths.
            metrics.SUBSTITUTER_QUERIES.labels(store_id=store.store_id, result="error").inc()
            log.warning("substitution_query_failed", store_id=store.store_id, path=hash_part, error=str(ex))
            race.unanswered = True
        except Exception:
            metrics.SUBSTITUTER_QUERIES.labels(store_id=store.store_id, result="error").inc()
            log.warning("substitution_query_failed", store_id=store.store_id, path=hash_part, exc_info=True)
            self.health_for(store.store_id).record(query_succeeded=False)
            race.unanswered = True
        else:
            metrics.SUBSTITUTER_QUERY_DURATION.labels(store_id=store.store_id).observe(time.monotonic() - started)
            if fetched is None:
                metrics.SUBSTITUTER_QUERIES.labels(store_id=store.store_id, result="miss").inc()
            else:
                raw, info = fetched
                metrics.SUBSTITUTER_QUERIES.labels(store_id=store.store_id, result="hit").inc()
                self._http_hash_paths[hash_part] = info.path
                path_info = ValidPathInfo(path=StorePath(path=str(info.path)), info=info.valid_path_info.info)
                self.record_query_result(
                    info.path,
                    SubstitutionQueryResult(
                        store_id=store.store_id,
                        path_info=path_info,
                        query_succeeded=True,
                        download_size=info.file_size,
                    ),
                )
                async with race.lock:
                    if race.winner is None:
                        race.winner = UpstreamNarinfo(raw=raw, store=store, info=info)
                        race.event.set()
        finally:
            async with race.lock:
                race.remaining -= 1
                if race.remaining <= 0:
                    race.event.set()

    async def _query_store(
        self, path: StorePath, substituter: Substituter, ca: ContentAddress | None
    ) -> SubstitutionQueryResult:
        store = substituter.store

        # `store_id` is a label, and it comes from the configuration, so the
        # series count is the number of substituters. The path does not appear.
        def counted(result: str) -> None:
            metrics.SUBSTITUTER_QUERIES.labels(store_id=store.store_id, result=result).inc()

        there = path_in_store(path, store, ca)
        if there is None:
            return SubstitutionQueryResult(store_id=store.store_id, path_info=None, query_succeeded=True)
        started = time.monotonic()
        try:
            with anyio.fail_after(self.ctx.settings.substitution_query_timeout):
                with detached():
                    found = await store.query_path_info(there)
        except OpNotImplementedError:
            counted("unsupported")
            return SubstitutionQueryResult(store_id=store.store_id, path_info=None, query_succeeded=False)
        except TimeoutError:
            # Only with `substitution_query_timeout` set. Timed out and
            # refused are both "no" to the caller and a different fault to an
            # operator.
            counted("timeout")
            log.warning("substitution_query_timeout", store_id=store.store_id, path=str(path))
            return SubstitutionQueryResult(store_id=store.store_id, path_info=None, query_succeeded=False)
        except Exception:
            # NIX-DEVIATION (#27): `PathSubstitutionGoal::init` keeps a query's error (`substitution-goal.cc:82`)
            # and throws it when no substituter is left, unless `--fallback` is set (`:147`). pynixd counts the
            # failed query as "no substitute", so one dead substituter does not fail a build that needs none.
            # The warning and the store's health log stay. Count builds that ran after a failed query and then
            # found the path substitutable to reverse it. nixidae/nixidae#1262.
            counted("error")
            log.warning("substitution_query_failed", store_id=store.store_id, path=str(path), exc_info=True)
            return SubstitutionQueryResult(store_id=store.store_id, path_info=None, query_succeeded=False)
        finally:
            metrics.SUBSTITUTER_QUERY_DURATION.labels(store_id=store.store_id).observe(time.monotonic() - started)

        info = found.info if found is not None else None
        if info is not None and there != path:
            # `store-api.cc:481`: from another store directory, only a path its address gives, with no references.
            whole = f"{store.store_dir}/{there.base()}"
            if info.references or not is_content_addressed(whole, str(info.ca or ""), (), store.store_dir):
                info = None
        if info is None:
            counted("miss")
            return SubstitutionQueryResult(store_id=store.store_id, path_info=None, query_succeeded=True)

        counted("hit")

        path_info = ValidPathInfo(path=StorePath(path=str(path)), info=info)
        download_size = await store.download_size(there)
        return SubstitutionQueryResult(
            store_id=store.store_id,
            path_info=path_info,
            query_succeeded=True,
            download_size=download_size,
            store_path=None if there == path else there,
        )

    async def _query_stores_for_selection(
        self, path: StorePath, stores: list[Substituter], ca: ContentAddress | None
    ) -> None:
        healthy_stores = [store for store in stores if self.should_wait_for(store.store_id)]
        background_stores = [store for store in stores if store not in healthy_stores]

        async def query_and_record(store: Substituter) -> None:
            self.record_query_result(path, await self._query_store(path, store, ca))

        async with anyio.create_task_group() as tg:
            for store in healthy_stores:
                tg.start_soon(query_and_record, store)

        for store in background_stores:
            self._spawn_probe(query_and_record, store)

    @property
    def import_limit(self) -> anyio.CapacityLimiter:
        """The NAR imports that may stream at once, ``max-substitution-jobs`` of them."""
        if self._import_limit is None:
            self._import_limit = TimedLimiter(self._import_slots, Kind.IMPORT_SLOT)
        return self._import_limit

    def set_import_slots(self, jobs: int) -> None:
        """``max-substitution-jobs``; Nix runs one substitution even at 0 (``substitution-goal.cc:200``)."""
        self._import_slots = max(1, jobs)
        if self._import_limit is not None:
            self._import_limit.total_tokens = self._import_slots

    async def _substitute_uncached(
        self,
        path: StorePath,
        stores: tuple[Substituter, ...],
        *,
        repair: bool = False,
        ca: ContentAddress | None = None,
        checked: bool = False,
    ) -> SubstitutionImportResult:
        started = time.monotonic()
        with timed("cache answer", Kind.CACHE_ANSWER):
            candidate = await self.get_substituter(path, stores, ca=ca)
        if candidate is None:
            metrics.SUBSTITUTIONS.labels(result="no_candidate").inc()
            metrics.SUBSTITUTION_DURATION.observe(time.monotonic() - started)
            return SubstitutionImportResult(substituted=False, path=path, error=f"no substituter has path: {path}")

        try:
            # Every import at once took a 512 MB cache guest's harmonia out
            # with an OOM kill: ten megabytes per stream, and no limit.
            async with self.import_limit:
                await self._import_nar(path, candidate, repair=repair, checked=checked)
        except Exception as exc:
            metrics.SUBSTITUTIONS.labels(result="error").inc()
            log.warning(
                "substitution_import_failed", store_id=candidate.substituter.store_id, path=str(path), exc_info=True
            )
            gone = next((leaf for leaf in leaves(exc) if isinstance(leaf, NarGone)), None)
            return SubstitutionImportResult(
                substituted=False, path=path, candidate=candidate, error=str(gone or exc), gone=gone is not None
            )
        else:
            metrics.SUBSTITUTIONS.labels(result="ok").inc()
            metrics.SUBSTITUTED_BYTES.inc(candidate.path_info.info.nar_size)
            metrics.record_store_transfer(candidate.substituter.store_id, "in", candidate.path_info.info.nar_size)
            return SubstitutionImportResult(substituted=True, path=path, candidate=candidate)
        finally:
            # The whole attempt, the query for a candidate included. That
            # query is where a slow substituter costs a build its time, and
            # timing the import alone would hide it.
            metrics.SUBSTITUTION_DURATION.observe(time.monotonic() - started)

    async def _import_nar(
        self, path: StorePath, candidate: SubstitutionCandidate, *, repair: bool = False, checked: bool = False
    ) -> None:
        """Import *path* from *candidate*, checking its signatures unless the store is trusted or the caller *checked*.

        ``SubstitutePathGoal`` checks before the download, with the client's keys (``substitution-goal.cc:116``).
        """
        # A store on this machine gives its files, which the kernel copies: on btrfs and XFS that shares the
        # extents. The NAR stays the fallback and is read only when the daemon takes the import.
        source = candidate.substituter.store
        if isinstance(source, InPlaceStore):
            # The files are in place already (nixidae/nixidae#1975): an import would delete the path first.
            await write_router(self.ctx.local_store).register_in_place(
                await source.closure_infos(candidate.store_path or path),
                dont_check_sigs=candidate.substituter.trusted or checked,
            )
            return
        tree = source.files_of(candidate.store_path or path) if isinstance(source, LocalFSStore) else None
        async with Pieces(self._nar_pieces(path, candidate)) as nar:
            await write_router(self.ctx.local_store).import_nar(
                candidate.path_info,
                nar,
                dont_check_sigs=candidate.substituter.trusted or checked,
                repair=repair,
                tree=tree,
            )

    async def _nar_pieces(self, path: StorePath, candidate: SubstitutionCandidate) -> AsyncGenerator[bytes]:
        """The NAR of *path* from *candidate*, piece by piece."""
        there = candidate.store_path or path
        waited, asked = 0.0, time.monotonic()
        try:
            # Closed here, not at garbage collection: the read gives its connection back as it closes (#1604).
            async with contextlib.aclosing(
                candidate.substituter.store.read_nar(there, candidate.path_info.info.nar_size)
            ) as chunks:
                async for chunk in chunks:
                    waited += time.monotonic() - asked
                    yield chunk
                    asked = time.monotonic()
        finally:
            tell(Part("cache download", waited, {Kind.CACHE_DOWNLOAD: waited}))

    def _best_candidate_from_cache(self, path: StorePath, stores: list[Substituter]) -> SubstitutionCandidate | None:
        candidates = self._candidates_from_cache(path, stores)
        return candidates[0] if candidates else None

    def _candidates_from_cache(self, path: StorePath, stores: list[Substituter]) -> list[SubstitutionCandidate]:
        """The cached candidates of *stores*, by priority; :func:`sorted` keeps the listed order of a tie."""
        positive = self.positive.get(path, {})
        candidates = [
            SubstitutionCandidate(
                substituter=store,
                path_info=result.path_info,
                download_size=result.download_size,
                store_path=result.store_path,
            )
            for store in stores
            if (result := positive.get(store.store_id)) is not None and result.path_info is not None
        ]
        return sorted(candidates, key=lambda candidate: candidate.substituter.priority)

    @staticmethod
    def _reaching(path: StorePath, stores: Iterable[Substituter], ca: ContentAddress | None) -> list[Substituter]:
        """*stores* that may hold *path*: no negative answer is cached for a store Nix does not ask."""
        return [store for store in stores if path_in_store(path, store.store, ca) is not None]

    def _cached_positive(self, path: StorePath, stores: list[Substituter]) -> SubstitutionQueryResult | None:
        positive = self.positive.get(path, {})
        for store in stores:
            result = positive.get(store.store_id)
            if result is not None and result.found:
                return result
        return None

    def _every_store_missed(self, hash_part: str, stores: list[Substituter]) -> bool:
        path = self._negative_hash_paths.get(hash_part)
        if path is None or path in self.positive:
            return False
        missed = self.negative.get(path, {})
        return all(store.store_id in missed for store in stores)

    def _has_cached_result(self, path: StorePath, store_id: StoreId) -> bool:
        return store_id in self.positive.get(path, {}) or store_id in self.negative.get(path, {})

    def _spawn_probe(self, fn: Callable[..., Awaitable[None]], *args: object) -> None:
        self._probes.spawn(_best_effort, fn, *args, session=NO_SESSION)


async def _best_effort(fn: Callable[..., Awaitable[None]], *args: object) -> None:
    """A probe that raises costs its own answer, not the queue's other probes."""
    try:
        await fn(*args)
    except Exception:
        log.warning("substitution_probe_task_failed", exc_info=True)
