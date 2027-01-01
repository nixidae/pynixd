"""What placing a build reads: the local slots of each client, and what a delegation costs.

The slot rules read a :class:`BuildQueue` and the local store's id alone, so a test
passes a real queue and no fake. :class:`TransferEstimator` measures the cost.
"""

from __future__ import annotations

import contextlib
import functools
import math
import time
from collections import Counter
from dataclasses import dataclass, field
from itertools import batched, takewhile
from typing import TYPE_CHECKING, Protocol

import anyio
import structlog

from pynixd_store.build_stats import (
    BuildEstimate,
    ExpectedBytes,
    StoreEstimate,
    StoreLink,
    identity_of,
    slot_wait_seconds,
    transfer_seconds,
)
from pynixd_store.hintfmt import ANSI_NORMAL, ANSI_RED, magenta
from pynixd_store.store_path import StorePath

from ._lazy import ssh_errors
from .allocator import (
    NO_NODE_NOW,
    SHORT_OF_DISK,
    UNSEEN_SETTLES_SECONDS,
    Candidate,
    ExcludedStore,
    MemoryFit,
    PreferLocal,
    RankedStore,
    RankedStores,
    at_most,
    builds_externally,
    choose_cores,
    disk_wait,
    explore_store,
    fit_memory,
    incapable_reason,
    is_last_resort,
    may_leave_the_regular_stores,
    memory_room,
    never_fits,
    outside_its_reach,
    pick_store,
    prefer_room,
    reserved_memory,
    steered_features,
    takes_no_build_now,
    unseen_room,
)
from .blocked import ABSENT, ROOM_WAIT, Blocked, blocked_by, leaves_builds_nothing
from .coming_builders import matrix_supports
from .config import NoLocalJobs
from .exceptions import BackendError, BuilderGone, InfrastructureError, error_text
from .placement_trace import CandidateTrace, Outcome, PlacementDecision
from .serde import BuildMode, BuildResultStatus, LogNext
from .sharing import Sharing
from .small_lane import holds_the_lane, in_the_lane, is_small, lane_takes
from .staging import InputView
from .substitutes import PUBLIC_CACHE_KEY, Substitutes
from .system_features import effective_required_features, terms_of
from .terms import TERM_FEATURES

if TYPE_CHECKING:
    import random
    from collections.abc import Awaitable, Callable, Collection, Iterable, Iterator, Mapping, Sequence, Set

    from nix_daemon_protocol.ids import BuildId, RequestId, StoreId
    from pynixd_store.instance_state import InstanceState

    from .allocator import Monitor
    from .build_queue import BuildQueue, QueuedBuild
    from .builders import Builder
    from .config import StoreRankingSettings
    from .placement_trace import PlacementTrace
    from .store.base import Store
    from .substitutes import AnswersSubstitutes

log = structlog.get_logger(__name__)

_LINK_REREAD_SECONDS = 60.0
"""How long a store's measured link stands before the next read."""
_MISSING_BYTES_TIMEOUT = 5.0
"""Seconds a store has to say which inputs it holds, before its cost counts as unknown."""
_SILENT_SECONDS = 30.0
"""How long a store that did not say so in time is not asked. Asked for each build, a silent sg1 held a pass for 5 s a
build: 79 s for 22 builds. nixidae/nixidae#2337."""
_MOST_SILENT_SECONDS = 120.0
"""That time doubles with each further silence, up to this."""
_PRICED_TOGETHER = 64
"""The builds a pass prices together before it places them."""
_PATHS_A_QUESTION = 4000
"""The most paths in one question to a store about more than one build."""
EXPLORE_AFTER_SECONDS = 24 * 3600
"""An estimate younger than this needs no exploration. With no limit, half of dynhetz's explored builds went to a
store that had built the same shape less than 6 minutes before. nixidae/nixidae#2337."""
REACH_RECHECK_SECONDS = 5.0
"""Seconds after a build's wait for an unhealthy store ends until the next pass looks for the reconnect it asked
for. A reconnect that succeeds runs a pass by itself."""


def slot_wait(queue: BuildQueue, store_id: StoreId) -> float | None:
    """When the soonest running build on *store_id* is expected to end, or ``None`` when no estimate says.

    The end of a build in the lane frees no slot of the build limit, so those do not count.
    """
    now = time.monotonic()
    running = [
        (build.expected_duration, build.started_at)
        for build in queue.building
        if build.assigned_store_id == store_id and not holds_the_lane(build, now)
    ]
    return slot_wait_seconds(running, now)


def request_has_a_local_slot(queue: BuildQueue, local_id: StoreId, request_id: RequestId) -> bool:
    """Whether *request_id* runs fewer local builds than its ``max-jobs``.

    Counted from the queue on each call, not from the pass: a build that
    this pass assigned already has its task, so it counts as building.
    The walk covers the running builds only, not the whole queue.
    """
    jobs = queue.max_jobs_of(request_id)
    if jobs is None:
        return True
    running = sum(1 for b in queue.building if b.assigned_store_id == local_id and request_id in b.holders)
    if running < max(1, jobs):
        return True
    log.debug("request_waits_for_a_local_slot", request_id=int(request_id), running=running, max_build_jobs=jobs)
    return False


def local_slot_is_full(
    queue: BuildQueue,
    local_id: StoreId,
    build: QueuedBuild,
) -> bool:
    """Answer whether ``max-jobs`` of the client leaves no local slot.

    This is ``Worker::waitForBuildSlot`` at ``worker.cc:261``, which counts
    ``getNrLocalBuilds()`` against ``settings.maxBuildJobs`` and starts no
    further local build until one ends. A build on a backend costs no
    slot, and this function reaches only the local store for that reason.

    **The option set of the request decides, and not a setting of pynixd.**
    A build that no request wants is one that pynixd made itself, or a
    standalone ``BuildDerivation`` (below), and it takes no limit.

    ``main:build`` of the functional suite reads this. It builds four
    fixed-output derivations that give the wrong hash, with ``-j1``, and it
    asserts one ``error:`` line. :meth:`_build_slots` of ``goals/requests.py``
    limited the root goals of one request already, and that is not the
    whole fan-out: a root goal realises the input derivations of its
    derivation at the same time, and each one is a separate build. Three
    builds ran together under ``-j1`` for that reason. Issue nixidae/nixidae#235.

    **Each request counts its own builds.** ``getNrLocalBuilds()`` is the
    count of one worker, and Nix runs a worker per connection, so the
    builds of another client take none of this client's slots. A build
    that several requests want starts when any of them has a slot, as the
    first of two Nix workers would. Counting every local build against
    the first client's limit held an ``ekn render`` with ``-j2`` behind two
    hung test builds of other clients for 58 hours. Issue #89.

    A session runs one request at a time, so the goal request is the
    connection here. A standalone ``BuildDerivation`` is the only build of
    its connection, so it has its slot: a build that one wants
    (``QueuedBuild.standalone``) takes no client's limit, also when a
    goal request wants it too. A delegating client sends ``max-jobs = 1``
    with each one (``build-remote.cc:97``, :func:`~pynixd.execution.builder_options`):
    counted against every local build, one build of another client held
    seven runner builds on dynhetz. nixidae/nixidae#2376. A build that no
    live request wants (pynixd's own, a REAPI action, a nested build whose
    requests let go) takes no client's limit either; the build limit bounds it.
    """
    if build.standalone:
        return False
    wanters = queue.live_wanters(build)
    return bool(wanters) and not any(request_has_a_local_slot(queue, local_id, request_id) for request_id in wanters)


def client_forbids_local(queue: BuildQueue, build: QueuedBuild) -> bool:
    """Whether every client that wants *build* sent ``--max-jobs 0``.

    A build that several requests want may run locally when any of them
    allows it, as :func:`local_slot_is_full` counts.
    """
    wanters = queue.live_wanters(build)
    if wanters:
        return all(queue.max_jobs_of(request_id) == 0 for request_id in wanters)
    return build.options is not None and int(build.options.max_build_jobs) == 0


class SetsUp(Protocol):
    @property
    def setup_seconds(self) -> float | None: ...


def store_setup_seconds(store: SetsUp, settings: StoreRankingSettings) -> float:
    """What a build on *store* costs beyond its run and transfers: the store's measured figure, else the setting."""
    return settings.remote_setup_seconds if store.setup_seconds is None else store.setup_seconds


def shared_id(store: Builder) -> str:
    """Whose link and caches *store* has: those of its pool, as each machine of one has the same, or its own.

    Most machines of a pool build a few builds and end, so none learns enough alone. ``docs/design/link-speed.md``.
    """
    return str(store.store_id) if store.pool is None else f"pool:{store.pool}"


def in_questions[T](items: Iterable[T], paths_of: Callable[[T], Collection[StorePath]], most: int) -> Iterator[list[T]]:
    """*items* in groups whose paths together are at most *most*; one item with more is a group of its own."""
    group: list[T] = []
    paths: set[StorePath] = set()
    for item in items:
        its = paths_of(item)
        if group and len(paths) + sum(path not in paths for path in its) > most:
            yield group
            group, paths = [], set()
        group.append(item)
        paths.update(its)
    if group:
        yield group


@dataclass(frozen=True, slots=True)
class MissingInputs:
    """What a delegation sends of the input closure."""

    sent_bytes: int
    """The NAR bytes the store lacks and its substituters do not hold, by its answers or by the guess."""
    settled: bool
    """Whether the store answered for every lacking path; else :class:`Substitutes` asks, and a later pass prices again."""


def missing_inputs(
    store_id: StoreId,
    caches: str,
    answering: AnswersSubstitutes,
    sizes: Mapping[StorePath, int],
    valid: Set[StorePath],
    substitutes: Substitutes,
    published: Set[StorePath] = frozenset(),
) -> MissingInputs:
    """The NAR bytes of the input closure that delegating to a store that holds *valid* sends.

    *valid* is the answer to the same ``QueryValidPaths`` the transfer itself asks
    (:func:`stream_paths_store_to_store`). History was a guess: home-manager's
    ``man-paths`` had never run on sg1-n3, a round trip alone priced it
    under a second, and it sent 9.3 GB in 648 s for a 0.3 s build.
    The transfer asks the store to substitute first, so a path its
    substituters hold is not sent (:class:`Substitutes`).

    *published* are the paths of cache.nixos.org. Until the store answers for one, it counts as held: "sent" was
    wrong for 9 of 10 bytes, and a new machine lost the build whose input it held. ``docs/design/link-speed.md``.
    """
    lacking = sizes.keys() - valid
    known = substitutes.split(caches, lacking, time.monotonic())
    substitutes.want(store_id, caches, answering, known.ask)
    sent = lacking - known.held - (known.unknown & published)
    return MissingInputs(sum(sizes[path] for path in sent), settled=not known.unknown)


@dataclass(slots=True, eq=False)
class _Unpriced:
    """A build that lacks a price, and what was read for it so far."""

    build: QueuedBuild
    stores: list[Builder]
    """The remote stores to price it on."""
    local: bool
    """Whether its estimate on the local store is missing."""
    sizes: dict[StorePath, int] = field(default_factory=dict)
    history: dict[StoreId, tuple[ExpectedBytes, StoreLink, BuildEstimate]] = field(default_factory=dict)


class _NoAnswer(Exception):  # noqa: N818 -- no error: the pass goes on without the price
    """A store did not say what it holds."""


@dataclass(frozen=True, slots=True)
class _Silence:
    """A store that did not answer in time."""

    store: Builder
    """The store itself: one that joins again under its id is not silent."""
    until: float
    seconds: float


class TransferEstimator:
    """What delegating a build to each store is expected to cost, from the local store's measurements."""

    def __init__(
        self,
        local_store: Store,
        records: Callable[[], InstanceState | None],
        stores: Callable[[], Mapping[StoreId, Builder]],
        settings: StoreRankingSettings,
        trace: PlacementTrace,
    ) -> None:
        self.local_store = local_store
        self.records = records
        """The instance's measurements, read on each call: the database opens after the scheduler exists."""
        self.stores = stores
        """The stores a build may go to, read on each call: a builder can join or leave between passes."""
        self.settings = settings
        self.trace = trace
        self._links: dict[str, tuple[float, StoreLink]] = {}
        """The measured link of each store, and of each pool (:func:`shared_id`), and when it was read."""
        self._silent: dict[StoreId, _Silence] = {}
        """The stores whose last question got no answer in time, and until when nothing asks them for a price."""
        self.needs_build_estimates = False
        """Set by a provisioner whose pool claims long builds (:meth:`Provisioner.claim`): the claim reads the estimate."""
        self.substitutes = Substitutes()
        """What each builder's substituters hold; :meth:`Scheduler.start` runs its asks and is told when answers land."""

    async def transfer_seconds(self, build: QueuedBuild) -> dict[StoreId, float]:
        """Each remote store's expected delegation seconds for this build, where measured.

        Read once per build and store, and kept on the build: a pass ranks
        every pending build again. The input bytes are what the store lacks
        now (:func:`missing_inputs`); the pull bytes are the identity's
        history, since no output exists before the build.
        """
        for error in (await self._price([build])).values():
            raise error
        return {store_id: seconds for store_id, seconds in build.transfer_seconds.items() if seconds is not None}

    async def price(self, builds: Iterable[QueuedBuild]) -> None:
        """Price together the *builds* that lack a price, so that :meth:`transfer_seconds` of each reads memory alone.

        A build whose reads raise stays without a price: its own :meth:`transfer_seconds` meets the error again.
        ``docs/design/prices-in-groups.md``.
        """
        for build, error in (await self._price(builds)).items():
            log.warning("build_not_priced", build_id=build.build_id, error=error_text(error))

    async def _price(self, builds: Iterable[QueuedBuild]) -> dict[QueuedBuild, Exception]:
        """Price *builds*; answer the error of each one that has no price for it."""
        db = self.records()
        if db is None:
            return {}
        errors: dict[QueuedBuild, Exception] = {}

        @contextlib.contextmanager
        def failing(*builds: QueuedBuild) -> Iterator[None]:
            try:
                yield
            except Exception as error:  # noqa: BLE001 -- the caller logs or raises it
                errors.update(dict.fromkeys(builds, error))

        work: list[_Unpriced] = []
        for build in builds:
            with failing(build):
                if (one := self._unpriced(build)) is not None:
                    work.append(one)
        if not work:
            return errors
        limit = anyio.CapacityLimiter(db.reads_at_once)

        async def read(one: _Unpriced, step: Callable[[], Awaitable[None]]) -> None:
            async with limit:
                with failing(one.build):
                    await step()

        async def ask(store: Builder, asked: list[_Unpriced]) -> None:
            with failing(*(one.build for one in asked)):
                await self._price_on(store, asked)

        async with anyio.create_task_group() as tg:
            for one in work:
                for step in self._reads(db, one):
                    tg.start_soon(read, one, step)
        by_store: dict[StoreId, tuple[Builder, list[_Unpriced]]] = {}
        for one in work:
            if one.build not in errors:
                for store in one.stores:
                    by_store.setdefault(store.store_id, (store, []))[1].append(one)
        async with anyio.create_task_group() as tg:
            for store, asked in by_store.values():
                tg.start_soon(ask, store, asked)
        return errors

    def _unpriced(self, build: QueuedBuild) -> _Unpriced | None:
        """What *build* lacks a price for, or ``None``."""
        platform = build.request.derivation.platform
        features = effective_required_features(build.request)
        local_id = self.local_store.store_id
        stores = [
            store
            for store_id, store in self.stores().items()
            if store_id != local_id
            and (
                store_id not in build.transfer_seconds
                or (
                    (store_id in build.unanswered or self._substitutes_learned(build, store))
                    and not self._is_silent(store)
                )
            )
            and store.is_healthy
            and store.supports_derivation(platform, steered_features(store, build, features))
        ]
        local = self._wants_estimates and local_id not in build.estimates
        return _Unpriced(build, stores, local) if stores or local else None

    def _reads(self, db: InstanceState, one: _Unpriced) -> Iterator[Callable[[], Awaitable[None]]]:
        """The reads that price *one*: its input closure, and its history on each store. None waits for another."""
        identity = identity_of(one.build.request.derivation)
        local_id = self.local_store.store_id

        async def build_estimate(store_id: StoreId) -> BuildEstimate:
            # Only the trace and a time-aware ranking read a build estimate per
            # store; a pass pays no query for it otherwise.
            if not self._wants_estimates:
                return BuildEstimate()
            return await db.expected_build_ms_on(identity, str(store_id))

        async def closure() -> None:
            one.sizes = await self._input_closure(one.build, self.local_store)

        async def history(store: Builder) -> None:
            store_id = store.store_id
            one.history[store_id] = (
                await db.expected_bytes(identity, str(store_id), local_id=str(local_id)),
                await self._link(store),
                await build_estimate(store_id),
            )

        async def local() -> None:
            measured = await build_estimate(local_id)
            one.build.estimates[local_id] = StoreEstimate(
                inputs_bytes=0,
                pull_bytes=0,
                build_ms=measured.build_ms,
                build_source=measured.source,
                measured_at=measured.measured_at,
            )

        if one.stores:
            yield closure
        for store in one.stores:
            yield functools.partial(history, store)
        if one.local:
            yield local

    async def _price_on(self, store: Builder, asked: Sequence[_Unpriced]) -> None:
        """Ask *store* what it holds of the inputs of the *asked* builds, and price each of them on it."""
        for group in in_questions(asked, lambda one: one.sizes.keys(), _PATHS_A_QUESTION):
            generation = self.substitutes.generation(shared_id(store))
            paths = set[StorePath]().union(*(one.sizes for one in group))
            answered = True
            try:
                valid = await self._held_by(store, paths) if paths else set[StorePath]()
            except _NoAnswer:
                valid, answered = None, False
            published = set[StorePath]() if valid is None else await self._published(store, group, paths - valid)
            for one in group:
                if answered:
                    one.build.unanswered.discard(store.store_id)
                else:
                    one.build.unanswered.add(store.store_id)
                self._write_price(store, one, valid, generation, published)

    async def _published(self, store: Builder, group: Sequence[_Unpriced], lacking: Set[StorePath]) -> set[StorePath]:
        """The paths of *lacking* that cache.nixos.org signed, of those that *store* has not answered for.

        None for a store that refuses to answer: no answer would ever correct the guess.
        """
        unknown = self.substitutes.split(shared_id(store), lacking, time.monotonic()).unknown
        if not unknown or self.substitutes.refuses(store.store_id):
            return set()
        absent = {path: deferred for one in group for path, deferred in one.build.absent_inputs.items()}
        signed = {
            path
            for path in unknown & absent.keys()
            if any(sig.name == PUBLIC_CACHE_KEY for sig in absent[path].info.info.sigs)
        }
        return signed | await self.local_store.signed_by(PUBLIC_CACHE_KEY, unknown - absent.keys())

    async def _held_by(self, store: Builder, paths: Set[StorePath]) -> set[StorePath] | None:
        """Which of *paths* the store holds; ``None`` when it says that it cannot tell, as a farm pod's store does.

        Raises :exc:`_NoAnswer` for a store that is silent, or whose link broke.
        """
        if self._is_silent(store):
            raise _NoAnswer
        try:
            with anyio.fail_after(_MISSING_BYTES_TIMEOUT):
                # The store a builder builds into answers, not its daemon client, which has no answer of its own when
                # no daemon runs.
                valid = await store.builds_into.query_valid_paths(paths)
        except TimeoutError as error:
            self._silence(store)
            raise _NoAnswer from error
        except (OSError, EOFError, BuilderGone, *ssh_errors()) as error:
            log.debug("missing_input_bytes_unknown", store_id=store.store_id, exc_info=True)
            # No silence: the circuit breaker of the store counts it.
            self._silent.pop(store.store_id, None)
            raise _NoAnswer from error
        except (BackendError, InfrastructureError):
            log.debug("missing_input_bytes_unknown", store_id=store.store_id, exc_info=True)
            self._silent.pop(store.store_id, None)
            return None
        self._silent.pop(store.store_id, None)
        return valid

    def _write_price(
        self,
        store: Builder,
        one: _Unpriced,
        valid: set[StorePath] | None,
        generation: int,
        published: Set[StorePath],
    ) -> None:
        build, store_id = one.build, store.store_id
        inputs = (
            None
            if valid is None
            else missing_inputs(
                store_id, shared_id(store), store.builds_into, one.sizes, valid, self.substitutes, published
            )
        )
        if inputs is None or inputs.settled:
            build.substitutes_pending.pop(store_id, None)
        else:
            build.substitutes_pending[store_id] = generation
        expected, link, measured = one.history[store_id]
        missing = None if inputs is None else inputs.sent_bytes
        setup = store_setup_seconds(store, self.settings)
        build.transfer_seconds[store_id] = transfer_seconds(
            ExpectedBytes(inputs=missing, pull=expected.pull), link, setup
        )
        if missing is not None and (missing == 0 or link.send_seconds(missing) is not None):
            build.inputs_measured.add(store_id)
        else:
            build.inputs_measured.discard(store_id)
        build.estimates[store_id] = StoreEstimate(
            inputs_bytes=missing,
            pull_bytes=expected.pull,
            link=link,
            build_ms=measured.build_ms,
            build_source=measured.source,
            measured_at=measured.measured_at,
            setup_seconds=setup,
        )

    def _is_silent(self, store: Builder) -> bool:
        silence = self._silent.get(store.store_id)
        return silence is not None and silence.store is store and time.monotonic() < silence.until

    def _silence(self, store: Builder) -> None:
        """Ask *store* nothing for a while: longer each time it stays silent."""
        last = self._silent.get(store.store_id)
        seconds = min(last.seconds * 2, _MOST_SILENT_SECONDS) if last and last.store is store else _SILENT_SECONDS
        stores = self.stores()
        self._silent = {known: one for known, one in self._silent.items() if stores.get(known) is one.store}
        self._silent[store.store_id] = _Silence(store, time.monotonic() + seconds, seconds)
        log.warning("store_silent_for_prices", store_id=store.store_id, seconds=seconds)

    @property
    def _wants_estimates(self) -> bool:
        ranking = self.settings
        return (
            self.trace.enabled
            or self.needs_build_estimates
            or ranking.time_penalty_per_second is not None
            or ranking.cpu_reference_seconds is not None
        )

    def _substitutes_learned(self, build: QueuedBuild, store: Builder) -> bool:
        """Whether answers arrived since *build* was priced on *store* with unknown paths."""
        priced_at = build.substitutes_pending.get(store.store_id)
        return priced_at is not None and self.substitutes.generation(shared_id(store)) > priced_at

    @staticmethod
    async def _input_closure(build: QueuedBuild, local: Store) -> dict[StorePath, int]:
        """The NAR size of each path in the closure of the build's inputs.

        A deferred input's size is its narinfo's (:class:`InputView`); a build with none reads the store alone.
        """
        if build.input_closure is None:
            inputs = build.request.derivation.input_srcs
            if not inputs:
                build.input_closure = {}
            elif build.absent_inputs:
                closure = await InputView(local, build.absent_inputs).query_closure_with_info(set(inputs))
                build.input_closure = {info.path: info.info.nar_size for info in closure}
            else:
                build.input_closure = await local.query_closure_sizes(inputs)
        return build.input_closure

    async def _link(self, store: Builder) -> StoreLink:
        db = self.records()
        if db is None:
            return StoreLink()
        shared = shared_id(store)
        cached = self._links.get(shared)
        if cached is not None and time.monotonic() - cached[0] < _LINK_REREAD_SECONDS:
            return cached[1]
        link = await db.store_link(str(store.store_id), pool=store.pool)
        self._links[shared] = (time.monotonic(), link)
        return link


class HasRoom(Protocol):
    @property
    def ceiling(self) -> int: ...
    @property
    def strained(self) -> bool: ...
    def has_room(self, running: int, /, in_lane: int = 0) -> bool: ...
    def note_waiting(self) -> None: ...


class TakesAfterKill(Protocol):
    """What :func:`takes_after_kill` reads of a store."""

    @property
    def monitor(self) -> Monitor | None: ...
    @property
    def own_pods(self) -> bool: ...


class PlacedStore(Candidate, Protocol):
    """What placing a build reads of a store, beyond what the allocator reads."""

    @property
    def build_limit(self) -> HasRoom: ...
    @property
    def own_pods(self) -> bool: ...
    @property
    def reserved_for(self) -> str | None: ...
    @property
    def node_name(self) -> str | None: ...
    @property
    def most_builds(self) -> int | None: ...

    builds_here: bool

    # `dict`, as `DaemonStore` declares it: a store's setter must accept the
    # member's type, so `Mapping` here refuses every `DaemonStore`.
    @property
    def feature_matrix(self) -> dict[str, set[str]]: ...

    @property
    def asked_systems(self) -> frozenset[str]: ...


class Ranks[S: Candidate](Protocol):
    def rank_stores(
        self,
        build: QueuedBuild,
        assigned_this_pass: Mapping[StoreId, int],
        running_builds: Mapping[StoreId, int] | None = None,
        transfer_seconds: Mapping[StoreId, float] | None = None,
        estimates: Mapping[StoreId, StoreEstimate] | None = None,
        expected_build_seconds: float | None = None,
    ) -> RankedStores[S]: ...


class Estimates(Protocol):
    async def price(self, builds: Iterable[QueuedBuild], /) -> None: ...
    async def transfer_seconds(self, build: QueuedBuild, /) -> dict[StoreId, float]: ...


def has_build_room(
    store: PlacedStore,
    running_builds: Mapping[StoreId, int],
    assigned_this_pass: Mapping[StoreId, int],
    building: Iterable[QueuedBuild] = (),
) -> bool:
    """Whether the build limit of *store* lets one more build start. Issue #98.

    Those of *building* in the lane for small builds count against its ceiling alone (:mod:`~pynixd.small_lane`).
    """
    running = running_builds.get(store.store_id, 0) + assigned_this_pass.get(store.store_id, 0)
    in_lane = in_the_lane(building, store.store_id)
    return store.build_limit.has_room(running, in_lane=in_lane) and not leaves_builds_nothing(store)


def takes_after_kill(
    store: TakesAfterKill, build: QueuedBuild, others: int, reserved_bytes: int, now: float | None = None
) -> bool:
    """Whether *store*, with *others* running, may take *build* after the memory of a store ended it.

    A store with the room may. A build that others squeezed waits for one. A pod of its own is no way around the wait:
    the scheduler counts requests, so the pod takes the memory that the node's other pods use. Pods take a build that
    outgrew its machine, which no wait helps. After :data:`ROOM_WAIT` any store may, so no build waits for ever.
    """
    since = build.room_wanted_since
    if since is None or (time.monotonic() if now is None else now) >= since + ROOM_WAIT:
        return True
    if store.own_pods:
        return build.leaves_machine
    needs = build.needs_room_beside_others if others else build.needs_room_bytes
    room = memory_room(store, reserved_bytes)
    if needs is None or room is None or room >= needs:
        return True
    return not others and build.outgrew and not build.leaves_machine


def with_lent_slots(queue: BuildQueue, build: QueuedBuild, running_builds: dict[StoreId, int]) -> dict[StoreId, int]:
    """*running_builds*, where a build and the first of those it waits for (:attr:`QueuedBuild.slot_of`) count as one.

    *build* counts as running. Without this, builds that fill every slot wait for their own actions, and none starts.
    """
    waited_for = {b.slot_of for b in (*queue.building, build) if b.slot_of is not None}
    if not waited_for:
        return running_builds
    counted = dict(running_builds)
    for lender in queue.building:
        store_id = lender.assigned_store_id
        if store_id is None or lender.request.drv_path not in waited_for:
            continue
        if lender.request.drv_path == build.slot_of or any(
            b.slot_of == lender.request.drv_path and b.assigned_store_id == store_id for b in queue.building
        ):
            counted[store_id] = counted.get(store_id, 0) - 1
    return counted


def hands_off(target: PlacedStore, build: QueuedBuild, features: set[str]) -> bool:
    """Whether the hand-off *target* takes *build*: it can build it, the build never failed there, and a check or
    repair build goes only to a target that builds into the served store. A build that may not run on the local store
    stays, and so does one whose rule names builders: its place does not travel with it.

    A failure falls back to the ranking of the other stores, so the target needs no fallback of its own.
    """
    if build.not_here or (build.rule is not None and build.builders is not None and not build.pools):
        return False
    if build.request.build_mode != BuildMode.NORMAL and not target.builds_here:
        return False
    return incapable_reason(target, build, features) is None and target.store_id not in build.store_failures


def ms_since(started: float) -> int:
    return int((time.monotonic() - started) * 1000)


def expected_build_seconds(build: QueuedBuild, local_id: StoreId) -> float | None:
    """The build alone: its local estimate, else the shortest any store has."""
    local = build.estimates.get(local_id)
    if local is not None and local.build_seconds is not None:
        return local.build_seconds
    known = [estimate.build_seconds for estimate in build.estimates.values() if estimate.build_seconds is not None]
    return min(known) if known else None


@dataclass
class _Notes[S: Candidate]:
    """What one decision of :meth:`_assign_one` saw, for the trace."""

    outcome: Outcome | None = None
    reason: str | None = None
    ranked: list[RankedStore[S]] = field(default_factory=list)
    excluded: list[ExcludedStore] = field(default_factory=list)
    roomy: set[StoreId] | None = None
    short_of_memory: dict[StoreId, str] = field(default_factory=dict)
    chosen: StoreId | None = None
    prefer_local: bool = False
    kept_local: bool = False
    local_can_build: bool = False
    local_slot_full: bool | None = None
    claimed_by: str | None = None
    """The pool whose machine the build waits for; :attr:`Placer.claim`."""

    def end(self, outcome: Outcome, reason: str | None = None) -> None:
        self.outcome = outcome
        self.reason = reason


def _no_answer(build: QueuedBuild) -> StoreId | None:
    """The first store that keeps *build* waiting because it does not answer."""
    return next((s for s, why in build.blocked_by.items() if why in {Blocked.SILENT, Blocked.UNREACHABLE}), None)


def _nothing() -> None:
    return None


@dataclass(frozen=True, slots=True)
class StartFailure[S]:
    """A configured store whose start failed: it takes no build, and a build only it could take names *error*.

    *unreachable*: the start failed for want of a connection, not for a refusal. The restart loop may start the
    store yet, so a build only it could take waits for it, up to its ``unreachable_wait``. nixidae/nixidae#1901.
    *attempted_at* (:func:`time.monotonic`) is when the failed attempt began, and *again* asks the restart loop
    for an attempt now.
    *starting*: no attempt failed yet, the store's first start still runs, and *error* says since when. Nothing can
    ask it to start sooner, so a build's wait for it ends at its deadline. nixidae/nixidae#2377.
    """

    store: S
    error: str
    unreachable: bool = False
    attempted_at: float = -math.inf
    again: Callable[[], None] = _nothing
    starting: bool = False


class Placer[S: PlacedStore]:
    """Places each schedulable build on a store, or fails it; :meth:`Scheduler.schedule` runs one pass through :meth:`assign`."""

    def __init__(
        self,
        *,
        queue: BuildQueue,
        local: S | None,
        local_id: StoreId,
        stores: Callable[[], Mapping[StoreId, S]],
        ranking: Ranks[S],
        settings: StoreRankingSettings,
        trace: PlacementTrace,
        estimator: Estimates,
        rng: random.Random,
        dynamic: Callable[[Set[StoreId], Set[str]], Sequence[Mapping[str, Set[str]]]],
        spawn: Callable[[QueuedBuild, S], None],
        launchable: Callable[[QueuedBuild], bool] = lambda _build: False,
        pool_refusals: Callable[[QueuedBuild], Sequence[str]] = lambda _build: (),
        claim: Callable[[QueuedBuild, float | None, Mapping[str, int], Set[str]], str | None] = lambda *_: None,
        start_failures: Callable[[], Mapping[StoreId, StartFailure[S]]] = dict,
        handoff: Callable[[], S | None] = lambda: None,
        starts_no_machines: Callable[[], bool] = lambda: False,
    ) -> None:
        self.queue = queue
        self.starts_no_machines = starts_no_machines
        self.handoff = handoff
        """The builder that takes, before any ranking, each build it can take and has not failed: a hand-over's
        successor (:meth:`Scheduler.hand_off_to <pynixd.scheduler.Scheduler.hand_off_to>`), or ``None``."""
        self.start_failures = start_failures
        """The configured stores whose start failed, read when a build fails for want of a store."""
        self.local = local
        """The local store's builder, or ``None``: the local store builds nothing, and builds go to other stores."""
        self.local_id = local_id
        """The local store's id, also with no builder: a build on it counts against a client's ``max-jobs``."""
        self.stores = stores
        """Read on each call: a builder can join or leave between passes."""
        self.ranking = ranking
        self.settings = settings
        self.trace = trace
        self.estimator = estimator
        self.rng = rng
        """Draws for :attr:`explore_share`; a test passes a seeded one."""
        self.dynamic = dynamic
        """The matrix of each builder that may still register for a build, given the builders that failed it and the
        features it requires (:meth:`ComingBuilders.coming <pynixd.coming_builders.ComingBuilders.coming>`), read on
        each call."""
        self.sharing = Sharing()
        """Who else may use a machine that a client's rule rented."""
        self.launchable = launchable
        """Whether a provisioning pool may launch a machine for a build (:attr:`demand.launchable`)."""
        self.pool_refusals = pool_refusals
        """Why pools that name what a build needs launch no machine for it now."""
        self.claim = claim
        """The pool whose stores alone may take a build, given its expected seconds, each pool's builds and
        claims, and the pools with a ranked store that has room (:meth:`Provisioner.claim`). nixidae/nixidae#1736."""
        self._claimed: dict[str, int] = {}
        """Builds this pass left waiting for each pool's machine."""
        self._placed_bytes: dict[StoreId, int] = {}
        """The expected peaks of the builds this pass placed, per store: started too late for the free memory to
        show them (:func:`fit_memory`)."""
        self.spawn = spawn
        """Starts a placed build on its store."""
        self.held_by_pressure: set[BuildId] = set()
        """Builds the last pass left pending because each candidate store
        was at its build limit."""
        self.wants_lane: dict[BuildId, Sequence[S]] = {}
        """Builds the last pass left pending because a build limit holds them, each with the full stores it may use:
        what :meth:`_fill_the_lanes` offers a lane. Besides those of :attr:`held_by_pressure`, for which each candidate
        is full: a ``preferLocalBuild`` that waits for the full local store beside one with room, and a build whose
        client has no local slot left, for the full stores that are not local."""
        self._lane_in_use: set[StoreId] = set()
        """The stores whose lane a small build of :attr:`wants_lane` waits for since the last pass. It has nowhere else
        to go, so a build that has somewhere does not take the lane before it (:meth:`_better_lane`)."""
        self.waits_after_kill: set[BuildId] = set()
        """Builds the last pass left pending because no store had the memory they need after a kill
        (:func:`takes_after_kill`). Apart from :attr:`held_by_pressure`, which a provisioner launches machines for."""
        self.no_candidate: set[BuildId] = set()
        """Builds the last pass left pending because no store could take
        them at all: what a provisioner launches a builder for."""
        self.short_of_memory: set[BuildId] = set()
        """``preferLocalBuild`` builds the last pass left pending because the local store, the one store they may
        take, has too little memory for their expected peak (:func:`fit_memory`)."""
        self._on_node: dict[str, list[StoreId]] = {}
        """The stores of each node with a :attr:`~PlacedStore.most_builds`, read once for each pass."""
        self.next_wake: float | None = None
        """When, as :func:`time.monotonic`, the earliest wait of the last pass for an unhealthy store ends:
        the scheduler runs a pass then (:meth:`_used_up_or_unreachable`)."""
        self.pass_id = 0
        self._weights = settings.model_dump_json()

    async def assign(
        self,
        schedulable: list[QueuedBuild],
        running_builds: dict[StoreId, int],
    ) -> list[QueuedBuild]:
        """Assign schedulable builds to backends.

        Handles tiny-build fast-track, standard remote assignment, and
        permanent failure for builds with no compatible store.

        Re-checks build state after ranking to avoid TOCTOU races.
        Returns builds that are waiting for a slot (no store available).
        """
        waiting_slot: list[QueuedBuild] = []
        assigned_this_pass: dict[StoreId, int] = {}
        reserved = reserved_memory(self.queue.by_id.values(), self.stores())
        self._lane_in_use = {
            store.store_id
            for build in schedulable
            for store in self.wants_lane.get(build.build_id, ())
            if is_small(build, store.cores)
            and not (store.store_id == self.local_id and local_slot_is_full(self.queue, self.local_id, build))
        }
        self.wants_lane = {}
        self.held_by_pressure = set()
        self.waits_after_kill = set()
        self.no_candidate = set()
        self.short_of_memory = set()
        self.next_wake = None
        self._claimed = {}
        self._placed_bytes = {}
        self._on_node = {}
        for store_id, store in self.stores().items():
            if store.node_name is not None and store.most_builds is not None:
                self._on_node.setdefault(store.node_name, []).append(store_id)

        self.sharing.begin_pass(self.stores().keys())
        # Builds with a rule first: the others take what those leave of a machine. Of these, first the ones that want a
        # machine alone: behind the others, they never find an empty one.
        ordered = sorted(schedulable, key=lambda build: (build.share is None, build.share is not False))
        for group in batched(ordered, _PRICED_TOGETHER, strict=False):
            await self.estimator.price([build for build in group if self._needs_price(build)])
            for build in group:
                if await self._assign_or_fail(build, running_builds, assigned_this_pass, reserved):
                    waiting_slot.append(build)
        await self._fill_the_lanes(waiting_slot, running_builds, assigned_this_pass, reserved)
        return [build for build in waiting_slot if build.is_pending]

    def _needs_price(self, build: QueuedBuild) -> bool:
        """Whether :meth:`_place` ranks *build*: it ends or hands off the others before that."""
        if build.is_building or self.queue.nobody_wants(build):
            return False
        target = self.handoff()
        if target is None:
            return True
        try:
            return not hands_off(target, build, effective_required_features(build.request))
        except Exception:  # noqa: BLE001 -- `_place` asks the same, and fails this build alone
            return False

    async def _assign_or_fail(
        self,
        build: QueuedBuild,
        running_builds: dict[StoreId, int],
        assigned_this_pass: dict[StoreId, int],
        reserved: dict[StoreId, int],
        *,
        lane: bool = False,
    ) -> bool:
        """:meth:`_assign_one`, where a build that raises fails alone.

        Without it the pass ended there, and the next one met the same build first, so no build anywhere started.
        """
        try:
            return await self._assign_one(build, running_builds, assigned_this_pass, reserved, lane=lane)
        except Exception as e:
            log.exception("build_assignment_crashed", build_id=build.build_id)
            reason = error_text(e)
            await build.post_log_and_fanout(LogNext(text=f"pynixd: internal error, failing build: {reason}\n"))
            await self.queue.fail(build.build_id, f"pynixd internal error: {reason}")
            return False

    async def _assign_one(
        self,
        build: QueuedBuild,
        running_builds: dict[StoreId, int],
        assigned_this_pass: dict[StoreId, int],
        reserved: dict[StoreId, int],
        *,
        lane: bool = False,
    ) -> bool:
        """Start *build* on a store, or fail it; answer whether it waits for a slot.

        *lane*: in the lane for small builds and nowhere else. A build that finds no slot there leaves no decision:
        the pass has recorded why it has no normal one.
        """
        if build.is_building:
            return False
        notes: _Notes[S] = _Notes()
        try:
            return await self._place(build, running_builds, assigned_this_pass, reserved, notes, lane=lane)
        finally:
            if lane and notes.outcome is Outcome.WAITING:
                notes.outcome = None
            if notes.outcome is Outcome.ASSIGNED:
                build.no_candidate_since = None
            if notes.outcome is Outcome.WAITING:
                build.trace.waiting(notes.reason or "waiting")
                self.sharing.waits(build)
                if notes.claimed_by is not None:
                    self._claimed[notes.claimed_by] = self._claimed.get(notes.claimed_by, 0) + 1
            if notes.outcome is not None:
                self._trace_decision(build, notes, running_builds, assigned_this_pass)

    async def _place(
        self,
        build: QueuedBuild,
        running_builds: dict[StoreId, int],
        assigned_this_pass: dict[StoreId, int],
        reserved: dict[StoreId, int],
        notes: _Notes[S],
        *,
        lane: bool = False,
    ) -> bool:
        build_features = effective_required_features(build.request)
        running_builds = with_lent_slots(self.queue, build, running_builds)

        # **A build that no live request wants does not take a slot.**
        # This pass runs from the completion of the build that just
        # failed, so without it the freed slot of `-j1` goes to the next
        # build of a request that has already stopped. `main:build`
        # measured 48 us between the goal system deciding and that build
        # reaching the daemon, which is a race and not a margin.
        #
        # `BuildQueue.complete` writes the fact under its own lock and
        # `Executor.run` triggers this pass afterwards, so the
        # answer is already there to read.
        #
        # **It ends the build rather than leaving it pending.** A goal of
        # the same request can still be waiting for it -- an input of a
        # root that has not answered -- and that root is what runs
        # `release_request`, so a build left pending waits for a release that waits
        # for the build. `cancel_unwanted` holds the measurement.
        # Issue nixidae/nixidae#325.
        if self.queue.nobody_wants(build):
            log.debug("build_wanted_by_nobody", build_id=build.build_id)
            notes.end(Outcome.CANCELLED, "no live request wants it")
            await self.queue.cancel_unwanted(build.build_id)
            return False

        if build.only_rented and self.starts_no_machines():
            await self._fail_for_want_of_a_machine(build, notes)
            return False

        if (target := self.handoff()) is not None and hands_off(target, build, build_features):
            return self._hand_off(build, target, running_builds, assigned_this_pass, notes)

        barred = self.sharing.look(
            build,
            self.stores().values(),
            self.queue.building,
            lambda store: not lane and self._has_room(store, running_builds, assigned_this_pass),
        )
        transfer = await self.estimator.transfer_seconds(build)
        expected = expected_build_seconds(build, self.local_id)
        local_store = self.local
        local_capable = local_store is not None and (
            not build.not_here
            and not local_store.draining
            and not local_store.no_schedule
            and not build.is_blacklisted(local_store.store_id)
            and (
                builds_externally(build)
                or local_store.supports_derivation(build.request.derivation.platform, build_features)
            )
        )
        local_can_build = local_capable and local_store is not None and local_store.is_healthy
        # `derivation-building-goal.cc:599`: a check acts on this store, so it builds here or nowhere.
        here_only = build.request.build_mode != BuildMode.NORMAL
        no_local_jobs = self.settings.no_local_jobs
        local_forbidden = refused = False
        if no_local_jobs is not NoLocalJobs.one_slot and not build.not_here and client_forbids_local(self.queue, build):
            # No remote takes a check, so `-j0` refuses it with Nix's max-jobs reason. nixidae/nixidae#1617.
            has_remote = not here_only and self._has_compatible_store(build, build_features)
            refused = not has_remote and no_local_jobs is NoLocalJobs.remote_only
            local_forbidden = has_remote
        if not lane:
            # Before the ranking, which reads the clock: with that of the last pass, a pod took a build whose builder
            # had become well since, and was only full.
            self._look_at_the_blocked(
                build,
                build_features,
                here_only=here_only,
                local=local_capable and not local_forbidden,
                forbidden=local_can_build and local_forbidden,
            )
        if local_forbidden:
            local_can_build = False
        ranked = self.ranking.rank_stores(
            build,
            assigned_this_pass,
            running_builds=running_builds,
            transfer_seconds=transfer,
            estimates=build.estimates,
            expected_build_seconds=expected,
        )
        notes.excluded = list(ranked.excluded)
        left_to_others = next((barred[c.store_id] for c in ranked if c.store_id in barred), None)
        if barred:
            notes.excluded += [ExcludedStore(c.store_id, barred[c.store_id]) for c in ranked if c.store_id in barred]
            ranked = RankedStores([c for c in ranked if c.store_id not in barred], ranked.excluded)

        if refused:
            notes.end(Outcome.FAILED, "the client forbids local builds, and no remote store can build it")
            await self._fail_with_no_local_jobs(build)
            return False
        # Without the reasons of the stores that were left out: a check builds on a short disk too, as in Nix, for it has
        # no other place; and the disk of a store that may not take the build says nothing.
        if here_only:
            ranked = RankedStores([c for c in ranked if c.store_id == self.local_id])
        if local_forbidden:
            ranked = RankedStores([c for c in ranked if c.store_id != self.local_id])
            notes.excluded.append(ExcludedStore(self.local_id, "the client forbids local builds"))
        # Restricted, not scored: a fresh machine lacks every input and has no history, so no score would rank it
        # first. With none up, the build waits in `no_candidate`, and that launches one.
        free = {
            c.store.pool
            for c in ranked
            if c.store.pool is not None and self._has_room(c.store, running_builds, assigned_this_pass)
        }
        claimed = self.claim(build, expected, self._pool_load(running_builds, assigned_this_pass), free)
        if claimed is not None:
            notes.claimed_by = claimed
            notes.excluded.extend(
                ExcludedStore(c.store_id, f"pool {claimed} claims this build")
                for c in ranked
                if c.store.pool != claimed
            )
            ranked = RankedStores([c for c in ranked if c.store.pool == claimed], ranked.excluded)
        # Short of disk, the local store is no place for any build: a `preferLocalBuild` one goes elsewhere.
        local_short_of_disk = any(
            excluded.store_id == self.local_id and excluded.reason == SHORT_OF_DISK for excluded in ranked.excluded
        )
        prefer_local = (
            (build.request.derivation.build_local or here_only) and local_can_build and not local_short_of_disk
        )
        notes.prefer_local = prefer_local
        notes.local_can_build = local_can_build
        # Nix weighs no load for a `preferLocalBuild` derivation, so the
        # local store stays a candidate under a `min_schedule_score`.
        # Dropped, the build waits for a slot no running build frees:
        # PSI at 71 % on dynhetz hangs every `writeText` that way.
        if prefer_local and local_store is not None and not any(c.store_id == self.local_id for c in ranked):
            ranked = RankedStores([*ranked, RankedStore(self.local_id, 0.0, local_store)])
            notes.kept_local = True
        # A store this build failed on goes after every store it has not
        # tried, so a retry does not land on the same broken machine.
        # nixidae/nixidae#1015.
        # Before those goes a store that did not say what the build costs there: unknown counts as free.
        # One where the build got nowhere would hold it for hours again.
        last = build.store_failures.keys() | build.left_for_memory
        if last or build.unanswered:
            ranked = RankedStores(
                sorted(ranked, key=lambda c: (c.store_id in last, c.store_id in build.unanswered)),
                ranked.excluded,
            )
        if lane:
            ranked = RankedStores(
                [c for c in ranked if self._lane_takes(c.store, build, running_builds, assigned_this_pass)],
                ranked.excluded,
            )
            if not ranked:
                return True
        # The local store is ranked like the others (nixidae/nixidae#1001). An
        # empty ranking with a local store that can build means the ranking
        # dropped it, for pressure or for disk, and it waits: full is full.
        notes.ranked = list(ranked)
        if not ranked and not local_can_build and (here_only or not self._has_compatible_store(build, build_features)):
            # Stores the build failed on too often can build it, so `reject`'s reasons are not true.
            # nixidae/nixidae#1273.
            used_up = self._compatible_and_used_up(build, build_features)
            if used_up:
                notes.end(Outcome.FAILED, "every capable store failed it too often")
                await self._fail_all_compatible_blacklisted(build, build_features, used_up)
                return False
            if self.starts_no_machines() and self.launchable(build):
                await self._fail_for_want_of_a_machine(build, notes)
                return False
            notes.end(Outcome.FAILED, "no store can build it")
            await self._fail_no_compatible_store(build, build_features, here_only=here_only)
            return False

        if left_to_others is not None and not ranked and not here_only and not build.not_here:
            # As for a machine at its build limit: demand only after the pool's `pressure_wait`.
            self.held_by_pressure.add(build.build_id)
            notes.end(Outcome.WAITING, left_to_others)
            return True

        if ranked:
            roomy = [c for c in ranked if lane or self._has_room(c.store, running_builds, assigned_this_pass)]
            notes.roomy = {c.store_id for c in roomy}
            if not roomy:
                self.held_by_pressure.add(build.build_id)
                self.wants_lane[build.build_id] = [c.store for c in ranked]
                for c in ranked:
                    # At its node's label, a store wants no higher build limit: a removed label would let a crowd in.
                    if not leaves_builds_nothing(c.store) and not has_build_room(
                        c.store, running_builds, assigned_this_pass, self.queue.building
                    ):
                        c.store.build_limit.note_waiting()
                if not all(leaves_builds_nothing(c.store) for c in ranked):
                    notes.end(Outcome.WAITING, "every candidate is at its build limit")
                    return True
                text = "waits for memory: other work left builds none on any store that can take this one"
                notes.end(Outcome.WAITING, text)
                await build.tell_wait(text)
                return True
            if build.needs_room_bytes is not None:
                roomy = [
                    c
                    for c in roomy
                    if takes_after_kill(
                        c.store,
                        build,
                        running_builds.get(c.store_id, 0) + assigned_this_pass.get(c.store_id, 0),
                        reserved.get(c.store_id, 0),
                    )
                ]
                if not roomy:
                    self.waits_after_kill.add(build.build_id)
                    if build.room_wanted_since is not None:
                        # Else none runs when the wait ends and no store sends a sample.
                        self._wake_at(max(time.monotonic(), build.room_wanted_since + ROOM_WAIT))
                    text = (
                        f"ran out of memory: waits for {build.needs_room_bytes // 2**20} MiB free, "
                        f"at most {ROOM_WAIT / 60:.0f} minutes"
                    )
                    notes.end(Outcome.WAITING, text)
                    await build.tell_wait(text)
                    return True
            notes.local_slot_full = local_slot_is_full(self.queue, self.local_id, build)
            fit = fit_memory(
                roomy,
                at_most(build.memory_model.peak(1) if build.memory_model else None, terms_of(build.request).memory),
                reserved,
                small_bytes=self.settings.memory_headroom_bytes,
                placed=self._placed_bytes,
            )
            # Left out, the local store would make a `preferLocalBuild` build wait.
            if build.is_unseen and not prefer_local:
                fit = self._with_room_for_the_unseen(
                    build, roomy, transfer, reserved, local_slot_full=notes.local_slot_full
                )
            roomy = fit.stores
            notes.short_of_memory = fit.short
            rs = pick_store(
                roomy,
                self.local_id,
                local_slot_full=notes.local_slot_full,
                prefer_local=PreferLocal(
                    wait_seconds=slot_wait(self.queue, self.local_id),
                    # Only a store whose input cost is known: a round trip
                    # alone is no price for a delegation (`missing_inputs`).
                    transfer_seconds={
                        store_id: seconds for store_id, seconds in transfer.items() if store_id in build.inputs_measured
                    },
                    weight=self.settings.prefer_local_weight,
                    wait_for_local=build.asked_from_this_machine,
                )
                if prefer_local
                else None,
            )
            if rs is None:
                if prefer_local and (short := fit.short.get(self.local_id)) is not None:
                    self.short_of_memory.add(build.build_id)
                    notes.end(Outcome.WAITING, f"preferLocalBuild: waits for memory on the local store, {short}")
                    # Without the free figure, which moves each pass: a client hears each new reason once.
                    await build.tell_wait("preferLocalBuild: waits for memory on the local store")
                    return True
                if local_store is not None and not has_build_room(
                    local_store, running_builds, assigned_this_pass, self.queue.building
                ):
                    local_store.build_limit.note_waiting()
                full = [
                    c.store
                    for c in ranked
                    if c.store_id not in notes.roomy
                    and (c.store_id == self.local_id) == prefer_local
                    and not (prefer_local and notes.local_slot_full)
                ]
                if full:
                    self.wants_lane[build.build_id] = full
                notes.end(
                    Outcome.WAITING,
                    "preferLocalBuild: the local slot is expected sooner than a delegation pays"
                    if prefer_local
                    else "the local slot is full, and no other candidate has room",
                )
                return True
            if not lane:
                better = self._better_lane(rs, ranked, build, notes, running_builds, assigned_this_pass)
                if better is not None:
                    rs, lane = better, True
                    notes.roomy.add(rs.store_id)
            share = self.settings.explore_share
            explored = (
                explore_store(
                    self._to_measure(build, roomy, rs),
                    rs,
                    self.local_id,
                    local_slot_full=notes.local_slot_full,
                    share=share,
                    draw=self.rng.random(),
                    pick=self.rng.random(),
                )
                if share > 0 and not prefer_local and not lane
                else None
            )
            if explored is not None:
                rs = explored
            notes.chosen = rs.store_id
            build.lane_since = time.monotonic() if lane else None
            notes.end(
                Outcome.ASSIGNED,
                "the lane for small builds" if lane else "exploration" if explored is not None else fit.reason,
            )
            log.debug(
                "build_assigned_to_store",
                build_id=build.build_id,
                store_id=rs.store_id,
                score=rs.score,
            )
            # Named here, and not in `Executor.run` alone. The count of
            # running builds reads this field, and a task that has not
            # started yet would otherwise carry no store and go uncounted.
            build.assigned_store_id = rs.store_id
            company = [b for b in self.queue.queue if b.is_building and b.assigned_store_id == rs.store_id]
            company = [] if rs.store.own_pods else company
            build.had_company = bool(company)
            for other in company:
                other.had_company = True
            room = memory_room(rs.store, reserved.get(rs.store_id, 0))
            choice = choose_cores(
                build.memory_model,
                None if room is None else room - self.settings.memory_headroom_bytes,
                rs.store.cores,
                build.options.build_cores if build.options is not None and build.options.build_cores > 0 else None,
                min((c for c in (build.cores_ceiling, rs.store.build_cores) if c), default=None),
                terms_of(build.request).memory,
            )
            build.cores_cap, build.expected_peak_bytes = choice.cores, choice.peak_bytes
            build.trace.assigned(
                str(rs.store_id),
                attempt=build.retries,
                cores=choice.cores,
                expected_peak_bytes=choice.peak_bytes,
                reason=notes.reason,
            )
            self.sharing.started(build, rs.store)
            self.spawn(build, rs.store)
            assigned_this_pass[rs.store_id] = assigned_this_pass.get(rs.store_id, 0) + 1
            if build.expected_peak_bytes:
                reserved[rs.store_id] = reserved.get(rs.store_id, 0) + build.expected_peak_bytes
                self._placed_bytes[rs.store_id] = self._placed_bytes.get(rs.store_id, 0) + build.expected_peak_bytes
        else:
            # All compatible stores are busy, or this build can't be placed
            # A builder of a dynamic platform can still register, and its
            # registration runs a pass (`on_store_added`) that places the build.
            dynamic = self.builder_may_come(build, build_features)
            # A store that still starts is untried, and the wait for it has a limit.
            start_waits = self._start_waits(build, build_features)
            used_up = (
                None
                if dynamic or start_waits
                else self._used_up_or_unreachable(build, build_features, local_forbidden=local_forbidden)
            )
            if used_up:
                notes.end(Outcome.FAILED, "every capable store failed it too often")
                await self._fail_all_compatible_blacklisted(build, build_features, used_up)
                return False
            disk = disk_wait(ranked.excluded, {s.store_id: s for s in self._stores_of(build)}, self.settings)
            if disk is not None and disk.never_fits and not dynamic:
                notes.end(Outcome.FAILED, disk.text)
                await self.queue.fail(build.build_id, disk.text)
                await build.post_log_and_fanout(LogNext(text=f"pynixd: {disk.text}\n"))
                return False
            if disk is not None:
                await build.tell_wait(disk.text)
            for failure in start_waits[:1]:
                await build.tell_wait(
                    f"waits for store '{failure.store.store_id}', which {failure.error}"
                    if failure.starting
                    else f"waits for store '{failure.store.store_id}', whose start failed: {failure.error}"
                )
            build.blocked_by.update({failure.store.store_id: Blocked.STARTING for failure in start_waits})
            node_wait = self._node_wait(ranked.excluded)
            # One text a pass: `tell_wait` repeats a text that another one came between.
            if disk is None and not start_waits:
                if node_wait is not None:
                    await build.tell_wait(node_wait)
                elif build.no_candidate_since is not None and (gone := _no_answer(build)) is not None:
                    await build.tell_wait(f"waits for store '{gone}', which does not answer")
            self.no_candidate.add(build.build_id)
            if disk is not None:
                notes.end(Outcome.WAITING, disk.text)
            elif node_wait is not None:
                notes.end(Outcome.WAITING, node_wait)
            elif notes.claimed_by is not None:
                notes.end(Outcome.WAITING, f"waits for a machine of pool {notes.claimed_by}")
            else:
                notes.end(Outcome.WAITING, "no store is a candidate now")
            return True
        return False

    def _look_at_the_blocked(
        self, build: QueuedBuild, build_features: set[str], *, here_only: bool, local: bool, forbidden: bool
    ) -> None:
        """Write the reasons and the clocks of *build* for this pass; one for the lanes comes after it.

        *local*: the local store could take it. *forbidden*: it is well, and the client forbids local builds. The
        ranking does not read that, so the store holds a last resort back as a regular one does.
        """
        now = time.monotonic()
        platform = build.request.derivation.platform
        capable = [
            store
            for store in self._stores_of(build)
            if (local if store.store_id == self.local_id else not here_only)
            and not store.draining
            and not store.no_schedule
            and not build.is_blacklisted(store.store_id)
            and (
                store.store_id == self.local_id
                or store.supports_derivation(platform, steered_features(store, build, build_features))
            )
        ]
        why = {store.store_id: blocked_by(store, self.settings, now) for store in capable}
        build.blocked_by = {store_id: reason for store_id, reason in why.items() if reason is not None}
        # Without those for which the ranking lets a last resort take the build at once.
        regulars = [
            why[store.store_id]
            for store in capable
            if not is_last_resort(store, platform)
            and why[store.store_id] not in ABSENT
            and not never_fits(store, self.settings)
        ]
        held_back = bool(regulars) or (
            forbidden and self.local is not None and not is_last_resort(self.local, platform)
        )
        if not held_back or None in regulars:
            build.last_resort_from = None
        else:
            if build.last_resort_from is None:
                build.last_resort_from = now + ROOM_WAIT
            if build.last_resort_from > now:
                self._wake_at(build.last_resort_from)
        pods_may = may_leave_the_regular_stores(build, now)
        may_take = any(
            why[store.store_id] is None
            and (not is_last_resort(store, platform) or not held_back or (pods_may and store.own_pods))
            for store in capable
        )
        if may_take or (not self.starts_no_machines() and self.launchable(build)):
            build.no_candidate_since = None
        elif build.no_candidate_since is None:
            build.no_candidate_since = now

    def _wake_at(self, wake: float) -> None:
        self.next_wake = wake if self.next_wake is None else min(self.next_wake, wake)

    def _hand_off(
        self,
        build: QueuedBuild,
        target: S,
        running_builds: Mapping[StoreId, int],
        assigned_this_pass: dict[StoreId, int],
        notes: _Notes[S],
    ) -> bool:
        """Start *build* on the hand-off *target*, or wait for one of its connections; answer whether it waits.

        No ranking, memory or cores: the target's own scheduler places the build under its own limits.
        """
        build.forget_the_blocked()
        if not has_build_room(target, running_builds, assigned_this_pass):
            notes.end(Outcome.WAITING, "each connection to the hand-off target carries a build")
            return True
        notes.chosen = target.store_id
        notes.end(Outcome.ASSIGNED, "the hand-off target takes it")
        build.assigned_store_id = target.store_id
        build.lane_since = None
        build.trace.assigned(
            str(target.store_id),
            attempt=build.retries,
            cores=build.cores_cap,
            expected_peak_bytes=None,
            reason=notes.reason,
        )
        self.spawn(build, target)
        assigned_this_pass[target.store_id] = assigned_this_pass.get(target.store_id, 0) + 1
        return False

    async def _fill_the_lanes(
        self,
        waiting: Iterable[QueuedBuild],
        running_builds: dict[StoreId, int],
        assigned_this_pass: dict[StoreId, int],
        reserved: dict[StoreId, int],
    ) -> None:
        """Start the small builds of :attr:`wants_lane` in the lanes, first come first served.

        After the pass, so a small build takes a normal slot where there is one. By arrival and not by name, so a
        client's small builds wait for those that came before them, and for no other.
        """
        held = [build for build in waiting if build.build_id in self.wants_lane]
        for build in sorted(held, key=lambda b: (b.enqueued_at, int(b.build_id))):
            if not any(
                self._lane_takes(store, build, running_builds, assigned_this_pass)
                for store in self.wants_lane[build.build_id]
            ):
                continue
            if not await self._assign_or_fail(build, running_builds, assigned_this_pass, reserved, lane=True):
                self.held_by_pressure.discard(build.build_id)
                self.wants_lane.pop(build.build_id, None)

    def _with_room_for_the_unseen(
        self,
        build: QueuedBuild,
        roomy: list[RankedStore[S]],
        transfer: Mapping[StoreId, float],
        reserved: Mapping[StoreId, int],
        *,
        local_slot_full: bool,
    ) -> MemoryFit[S]:
        """:func:`prefer_room` for *build*, which has no history."""
        since = time.monotonic() - UNSEEN_SETTLES_SECONDS
        new: Counter[StoreId | None] = Counter()
        for other in self.queue.building:
            if other.is_unseen and (other.started_at is None or other.started_at > since):
                new[other.assigned_store_id] += unseen_room(terms_of(other.request).memory)
        # `pick_store` takes no local store whose slot is full, so the next one is the first.
        usable = [c for c in roomy if c.store_id != self.local_id or not local_slot_full]
        return prefer_room(
            usable,
            {c.store_id: memory_room(c.store, reserved.get(c.store_id, 0) + new[c.store_id]) for c in usable},
            transfer,
            {
                c.store_id
                for c in usable
                if c.store_id not in build.store_failures
                and c.store_id not in build.left_for_memory
                and c.store_id not in build.unanswered
                and (c.store_id == self.local_id or c.store_id in build.inputs_measured)
            },
            unseen_room(terms_of(build.request).memory),
        )

    def _to_measure(
        self, build: QueuedBuild, roomy: Iterable[RankedStore[S]], chosen: RankedStore[S]
    ) -> Iterator[RankedStore[S]]:
        """The stores where one more build of this shape refreshes an old estimate that can change the choice."""
        identity = identity_of(build.request.derivation)
        # One at a time: every build of a burst reads the same old estimate.
        measuring = {
            other.assigned_store_id
            for other in self.queue.building
            if identity_of(other.request.derivation) == identity
        }
        now = time.time()
        best = build.estimates.get(chosen.store_id)
        # With a part unknown the total is too low: a local store with no history would be 0 s.
        complete = best is not None and None not in (best.build_seconds, best.ship_seconds, best.pull_seconds)
        to_beat = best.total_seconds() if best is not None and complete else None
        for candidate in roomy:
            # A pool's machine has a new id each time: it always looks unmeasured, and its rows end with it.
            if (
                candidate.store_id in build.store_failures
                or candidate.store_id in build.left_for_memory
                or candidate.store_id in build.unanswered
                or candidate.store.pool is not None
                or candidate.store_id in measuring
            ):
                continue
            estimate = build.estimates.get(candidate.store_id)
            # Exploration is for the build time. 169 s of inputs lose to 1.3 s whatever it finds: nixidae/nixidae#2433.
            if to_beat is not None and estimate is not None and estimate.least_seconds >= to_beat:
                continue
            measured_at = None if estimate is None else estimate.measured_at
            # A time in the future is a clock that was wrong, so it counts as old.
            if measured_at is None or not 0 <= now - measured_at < EXPLORE_AFTER_SECONDS:
                yield candidate

    def _better_lane(
        self,
        picked: RankedStore[S],
        ranked: Iterable[RankedStore[S]],
        build: QueuedBuild,
        notes: _Notes[S],
        running_builds: Mapping[StoreId, int],
        assigned_this_pass: Mapping[StoreId, int],
    ) -> RankedStore[S] | None:
        """The full store that is better than *picked* and whose lane takes *build*, or ``None``. Better is what ranks
        before it, and for a ``preferLocalBuild`` the local store alone.

        The filter for room drops a full store before its estimate counts. 1,994 small builds that dynhetz expected to
        end in 1.7 s went to a builder with room, and took 10.4 s there. nixidae/nixidae#2337.

        *build* has another place to go, so it does not go where its memory or disk is short. It also leaves one more
        slot below the maximum of the store and its node: a build that takes longer than expected frees the lane after
        a while, and keeps that slot.
        """
        better = (
            [c for c in ranked if c.store_id == self.local_id]
            if notes.prefer_local
            else takewhile(lambda c: c.store_id != picked.store_id, ranked)
        )
        for candidate in better:
            store_id = candidate.store_id
            if (
                store_id not in (notes.roomy or ())
                and store_id not in self._lane_in_use
                and store_id not in build.store_failures
                and not (store_id == self.local_id and notes.local_slot_full)
                and not candidate.store.build_limit.strained
                and self._lane_takes(
                    candidate.store,
                    build,
                    running_builds,
                    {**assigned_this_pass, store_id: assigned_this_pass.get(store_id, 0) + 1},
                )
            ):
                return candidate
        return None

    def has_roomier_store(self, build: QueuedBuild, needs_bytes: int, running_builds: Mapping[StoreId, int]) -> bool:
        """Whether a store other than the one of *build*, which runs, would take it now and has *needs_bytes* for it.

        ``False`` while another build waits for memory: it may take the same place.
        """
        others, now = self.queue.by_id.values(), time.monotonic()
        if self.handoff() is not None or any(b.waits_for_room(now) for b in others):
            return False
        reserved = reserved_memory(others, self.stores())
        for other in self.queue.building:
            # What a build that memory ended before will hold shows in the figures of its store only after a while.
            if other.started_at is not None and now >= other.started_at + ROOM_WAIT:
                continue
            if (wanted := other.needs_room_bytes) is not None and (on := other.assigned_store_id) is not None:
                reserved[on] = reserved.get(on, 0) + wanted
        here_is_barred = client_forbids_local(self.queue, build) or local_slot_is_full(self.queue, self.local_id, build)
        ranked = self.ranking.rank_stores(build, {}, running_builds=running_builds, estimates=build.estimates)
        free = {
            c.store.pool for c in ranked if c.store.pool is not None and self._has_room(c.store, running_builds, {})
        }
        expected = expected_build_seconds(build, self.local_id)
        # The pass that follows gives it to no store outside that pool.
        claimed = self.claim(build, expected, self._pool_load(running_builds, {}), free)
        return any(
            c.store_id != build.assigned_store_id
            and c.store_id not in build.store_failures
            and not (c.store_id == self.local_id and here_is_barred)
            and (claimed is None or c.store.pool == claimed)
            and not c.store.own_pods
            # Who else may use a rented machine is settled only as a build is placed.
            and not (c.store.pool is not None and running_builds.get(c.store_id, 0))
            and self._has_room(c.store, running_builds, {})
            and (room := memory_room(c.store, reserved.get(c.store_id, 0))) is not None
            and room >= (build.beside_others(needs_bytes) if running_builds.get(c.store_id, 0) else needs_bytes)
            for c in ranked
        )

    def _has_room(
        self, store: S, running_builds: Mapping[StoreId, int], assigned_this_pass: Mapping[StoreId, int]
    ) -> bool:
        """Whether the build limit of *store* and the label of its node let one more build start."""
        return has_build_room(
            store, running_builds, assigned_this_pass, self.queue.building
        ) and not self._node_is_full(store, running_builds, assigned_this_pass)

    def _node_is_full(
        self, store: S, running_builds: Mapping[StoreId, int], assigned_this_pass: Mapping[StoreId, int]
    ) -> bool:
        """Whether the builders of the node of *store* run as many builds as its label lets them.

        Counted for the node and not for the store: an update leaves the old builder at its builds beside the new one.
        """
        if store.most_builds is None or store.node_name is None:
            return False
        on_node = sum(
            running_builds.get(other, 0) + assigned_this_pass.get(other, 0)
            for other in self._on_node.get(store.node_name, [store.store_id])
        )
        return on_node >= store.most_builds

    def _lane_takes(
        self,
        store: S,
        build: QueuedBuild,
        running_builds: Mapping[StoreId, int],
        assigned_this_pass: Mapping[StoreId, int],
    ) -> bool:
        running = running_builds.get(store.store_id, 0) + assigned_this_pass.get(store.store_id, 0)
        return (
            running < store.build_limit.ceiling
            and not self._node_is_full(store, running_builds, assigned_this_pass)
            and not leaves_builds_nothing(store)
            and lane_takes(store, build, self.queue.building, self.settings.memory_headroom_bytes)
        )

    def _node_wait(self, excluded: Iterable[ExcludedStore]) -> str | None:
        """Why the first store that waits for a node does, or ``None`` when none does. nixidae/nixidae#2202."""
        stores = self.stores()
        for one in excluded:
            if one.reason == NO_NODE_NOW and (store := stores.get(one.store_id)) is not None and store.node_wait:
                return f"waits for a node: {store.node_wait}"
        return None

    def _pool_load(self, running_builds: Mapping[StoreId, int], assigned: Mapping[StoreId, int]) -> dict[str, int]:
        """Each pool's builds: running or placed this pass on its stores, and left waiting for it this pass."""
        load = dict(self._claimed)
        for store in self.stores().values():
            if store.pool is not None:
                taken = running_builds.get(store.store_id, 0) + assigned.get(store.store_id, 0)
                load[store.pool] = load.get(store.pool, 0) + taken
        return load

    def _trace_decision(
        self,
        build: QueuedBuild,
        notes: _Notes[S],
        running_builds: Mapping[StoreId, int],
        assigned_this_pass: Mapping[StoreId, int],
    ) -> None:
        """Hand the decision to the trace, with each store it weighed or left out."""
        if not self.trace.enabled or notes.outcome is None:
            return
        identity = identity_of(build.request.derivation)
        local_id = self.local_id
        decision = PlacementDecision(
            pass_id=self.pass_id,
            build_id=str(build.build_id),
            attempt=build.retries,
            drv_path=str(build.request.drv_path),
            name=identity.name,
            system=identity.system,
            shape=identity.shape,
            queued_ms=ms_since(build.enqueued_at),
            expected_build_ms=build.expected_duration,
            prefer_local=notes.prefer_local,
            local_can_build=notes.local_can_build,
            local_slot_full=notes.local_slot_full,
            local_wait_seconds=slot_wait(self.queue, local_id),
            weights=self._weights,
            outcome=notes.outcome,
            reason=notes.reason,
            chosen_store_id=str(notes.chosen) if notes.chosen is not None else None,
        )
        if not self.trace.due(build.last_traced, decision):
            return
        candidates: dict[StoreId, CandidateTrace] = {}
        for rank, candidate in enumerate(notes.ranked):
            roomy = candidate.store_id in notes.roomy if notes.roomy is not None else None
            # Read before the assignment counted: the chosen store had room.
            has_room = (
                roomy if roomy is not None else self._has_room(candidate.store, running_builds, assigned_this_pass)
            )
            candidates[candidate.store_id] = CandidateTrace(
                store_id=str(candidate.store_id),
                rank=rank,
                reason="preferLocalBuild keeps the local store a candidate"
                if notes.kept_local and candidate.store_id == local_id
                else notes.short_of_memory.get(candidate.store_id),
                chosen=candidate.store_id == notes.chosen,
                roomy=roomy,
                failed_here=build.store_failures.get(candidate.store_id, 0),
                breakdown=candidate.breakdown,
                estimate=build.estimates.get(candidate.store_id),
                slot_wait_seconds=0.0 if has_room else slot_wait(self.queue, candidate.store_id),
            )
        for excluded in notes.excluded:
            candidates.setdefault(
                excluded.store_id,
                CandidateTrace(
                    store_id=str(excluded.store_id),
                    reason=excluded.reason,
                    failed_here=build.store_failures.get(excluded.store_id, 0),
                    breakdown=excluded.breakdown,
                    estimate=build.estimates.get(excluded.store_id),
                ),
            )
        decision.candidates = list(candidates.values())
        build.last_traced = (decision.key, time.monotonic())
        self.trace.record(decision, build.trace)

    async def _fail_with_no_local_jobs(self, build: QueuedBuild) -> None:
        """Nix 2.35's refusal of a ``-j0`` build that no builder takes (``derivation-building-goal.cc:300``)."""
        error_msg = (
            f"Cannot build '{build.request.drv_path}'.\n"
            "Reason: local builds are disabled (max-jobs = 0)\n"
            "Hint: set 'max-jobs' to a non-zero value to enable local builds, "
            "or configure remote builders via 'builders'"
        )
        await self.queue.fail(build.build_id, error_msg, BuildResultStatus.INPUT_REJECTED)

    def _stores_of(self, build: QueuedBuild) -> list[S]:
        """The stores *build* may use: those that :func:`outside_its_reach` keeps."""
        local_id = self.local_id
        return [s for s in self.stores().values() if outside_its_reach(s, build, local=s.store_id == local_id) is None]

    def _dynamic_supports(self, build: QueuedBuild, features: set[str]) -> bool:
        """Whether one builder that may still register for *build* supports its system with each of *features*.

        The executor has a bound for a build that fails, and does not see one that a store refuses after another
        failed it (:attr:`QueuedBuild.worth_a_wait <pynixd.build_queue.QueuedBuild.worth_a_wait>`).
        """
        if not build.worth_a_wait:
            return False
        system = build.request.derivation.platform
        coming = self.dynamic(build.machine_faults, features)
        return any(matrix_supports(matrix, system, features) for matrix in coming)

    def builder_may_come(self, build: QueuedBuild, build_features: set[str]) -> bool:
        """Whether a builder may still come for *build*: a pool may launch one, or a builder that is not connected now
        may register. A client's builders and pools register none of the second kind.

        A process that is being replaced launches none. Its successor counts, and may take the build.
        """
        target = self.handoff()
        launches = not self.starts_no_machines() or target is None
        return (
            (launches and self.launchable(build))
            or (target is not None and hands_off(target, build, build_features))
            or (build.builders is None and self._dynamic_supports(build, build_features))
        )

    async def _fail_for_want_of_a_machine(self, build: QueuedBuild, notes: _Notes[S]) -> None:
        """Without this the build waits for the end of the drain, as this process starts no machine."""
        text = "pynixd is being replaced, and this build may only run on a machine of a pool: ask for it again"
        notes.end(Outcome.FAILED, text)
        await self.queue.fail(build.build_id, text, BuildResultStatus.TRANSIENT_FAILURE)
        await build.post_log_and_fanout(LogNext(text=f"pynixd: {text}\n"))

    def _compatible_and_used_up(self, build: QueuedBuild, build_features: set[str]) -> list[S] | None:
        """The stores that support *build*, when the build failed on each of them too often; else ``None``."""
        compatible = [
            s
            for s in self._stores_of(build)
            if not takes_no_build_now(s)
            and s.supports_derivation(build.request.derivation.platform, steered_features(s, build, build_features))
        ]
        if compatible and all(build.is_blacklisted(s.store_id) for s in compatible):
            return compatible
        return None

    def _used_up_or_unreachable(
        self, build: QueuedBuild, build_features: set[str], *, local_forbidden: bool
    ) -> list[S] | None:
        """The stores that support *build*, when each failed it too often or stayed unhealthy past its
        ``unreachable_wait`` while the build waited for it; else ``None``. Without the local store when the client
        forbids local builds (*local_forbidden*).

        A store in cooldown gets no attempt, and a reconnect that fails renews the cooldown, so the wait is
        measured here: from the first pass that found the store unhealthy. When it ends, the store reconnects at
        once (:meth:`reach_soon`), and only a reconnect that started after the end and failed fails the store for
        the build. :attr:`next_wake` names when a pass is due, so one runs with no other event.
        nixidae/nixidae#1901.
        """
        compatible = [
            s
            for s in self._stores_of(build)
            if not takes_no_build_now(s)
            and not (local_forbidden and s.store_id == self.local_id)
            and s.supports_derivation(build.request.derivation.platform, steered_features(s, build, build_features))
        ]
        if not compatible:
            return None
        now = time.monotonic()
        ended = True
        for store in compatible:
            if build.is_blacklisted(store.store_id):
                continue
            if store.is_healthy:
                build.unreachable_since.pop(store.store_id, None)
                ended = False
                continue
            deadline = build.unreachable_since.setdefault(store.store_id, now) + store.unreachable_wait
            if now < deadline:
                wake = deadline
            elif store.reach_failed_at < deadline:
                # The store's reconnect may wait minutes after a long outage while the store is back: only a
                # reconnect that starts after the deadline may fail the store. One after a 45 s outage that
                # followed a dead builder failed the build while the builder answered (tests.builder-takeover).
                store.reach_soon()
                wake = now + REACH_RECHECK_SECONDS
            else:
                continue
            ended = False
            self._wake_at(wake)
        if not ended:
            return None
        for store in compatible:
            if not build.is_blacklisted(store.store_id):
                build.give_up_on(store.store_id, f"unreachable for {store.unreachable_wait:.0f} s")
        return compatible

    def _has_compatible_store(
        self,
        build: QueuedBuild,
        build_features: set[str],
    ) -> bool:
        """Check if any live or dynamic store could ever support this build."""
        return (
            any(
                s.store_id != self.local_id
                and s.supports_derivation(build.request.derivation.platform, steered_features(s, build, build_features))
                for s in self._stores_of(build)
            )
            or self.builder_may_come(build, build_features)
            or bool(self._start_waits(build, build_features))
        )

    def _start_waits(self, build: QueuedBuild, build_features: set[str]) -> list[StartFailure[S]]:
        """The configured stores that support *build*, failed their start for want of a connection, and that
        *build* still waits for.

        A client that starts during a takeover of the HA pair it builds on finds no instance ready; without the
        wait, each build placed before the restart loop starts the store fails at once (tests.ha-builder-takeover).
        The rules of :meth:`_used_up_or_unreachable` for an unhealthy store: the wait counts from the first pass
        that found the failure, and at its end the restart loop tries at once; only an attempt that began after
        the end and failed fails the store for the build. :attr:`next_wake` names when a pass is due.
        nixidae/nixidae#1901.
        """
        now = time.monotonic()
        waiting: list[StartFailure[S]] = []
        for store_id, failure in self.start_failures().items():
            store = failure.store
            if (
                not failure.unreachable
                or build.is_blacklisted(store_id)
                or outside_its_reach(store, build, local=store_id == self.local_id) is not None
                or not store.supports_derivation(
                    build.request.derivation.platform, steered_features(store, build, build_features)
                )
            ):
                continue
            deadline = build.unreachable_since.setdefault(store_id, now) + store.unreachable_wait
            if now < deadline:
                wake = deadline
            elif not failure.starting and failure.attempted_at < deadline:
                failure.again()
                wake = now + REACH_RECHECK_SECONDS
            else:
                continue
            waiting.append(failure)
            self._wake_at(wake)
        return waiting

    async def _fail_no_compatible_store(
        self,
        build: QueuedBuild,
        build_features: set[str],
        *,
        here_only: bool = False,
    ) -> None:
        """Permanently fail a build with no compatible store, as ``reject`` (``derivation-building-goal.cc:289``) does.

        Each reason that applies adds its block, in Nix's order and colours.

        NIX-DEVIATION (#27): ``reject`` names ``thisSystem`` and the local ``system-features``. pynixd builds on a
        pool, so "Current system" lists every system of every store. "Available features" names what the
        stores of the derivation's system offer, or every store's features when no store has that system.
        One machine's values would hide the stores that could take the build with a change. Reverse it if a
        client parses these lines as one machine's. nixidae/nixidae#1216.

        A *here_only* build (a check or a repair) can use the local store alone, so the values are its own,
        as in Nix. nixidae/nixidae#1617.
        """
        platform = build.request.derivation.platform
        offered: dict[str, set[str]] = {}
        not_asked: list[str] = []
        here = [] if self.local is None else [self.local]
        for store in here if here_only else self._stores_of(build):
            for system, features in store.feature_matrix.items():
                offered.setdefault(system, set()).update(features)
            if store.asked_systems and platform not in store.asked_systems:
                not_asked.append(str(store.store_id))
        required = build_features or set()
        available = offered.get(platform) or set().union(*offered.values())
        reasons = ""
        if platform not in offered:
            reasons += (
                f"\nReason: {ANSI_RED}platform mismatch{ANSI_NORMAL}\nRequired system: '{magenta(platform)}'"
                f"\nCurrent system: '{magenta(', '.join(sorted(offered)) or 'none')}'"
            )
            if not_asked:
                reasons += (
                    f"\nHint: pynixd did not ask {', '.join(sorted(not_asked))} about {platform}. "
                    "If such a store builds it, name the system in its 'systems' setting"
                )
        if not reasons or not required <= available:
            reasons += (
                f"\nReason: {ANSI_RED}missing system features{ANSI_NORMAL}"
                f"\nRequired features: {{{', '.join(sorted(required))}}}"
                f"\nAvailable features: {{{', '.join(sorted(available - (TERM_FEATURES - required)))}}}"
            )
        if (terms := terms_of(build.request)).features - available:
            reasons += f"\nA rule gives the build {terms.words()}, and no such store can do that"
            if terms.plugins:
                reasons += ". A store has the plugins that its setting 'derivation_plugins' names"
        if build.not_here or build.rule is not None:
            reasons += f"\nIt may only run on {build.place_words()}"
        if not here_only:
            for store_id, failure in sorted(self.start_failures().items()):
                if not failure.store.supports_derivation(platform, steered_features(failure.store, build, required)):
                    continue
                if failure.starting:
                    reasons += f"\nStore '{store_id}' can build it, but it {failure.error}"
                else:
                    reasons += f"\nStore '{store_id}' can build it, but failed to start: {failure.error}"
            reasons += "".join(f"\n{refusal}" for refusal in self.pool_refusals(build))
            for store in self._stores_of(build):
                if store.reserved_for is not None and store.reserved_for not in required:
                    reasons += f"\nStore '{store.store_id}' is on a reserved node: it builds only what requires"
                    reasons += f" the feature '{store.reserved_for}'"
            reasons += self._failed_and_left(build)
        error_msg = f"Cannot build '{magenta(build.request.drv_path)}'.{reasons}"
        await self.queue.fail(build.build_id, error_msg, BuildResultStatus.INPUT_REJECTED)
        for line in error_msg.split("\n"):
            await build.post_log_and_fanout(LogNext(text=f"pynixd: {line}\n"))

    def _failed_and_left(self, build: QueuedBuild) -> str:
        """A line for each store that *build* gave up on and that is here no more, such as a machine of a pool."""
        return "".join(
            f"\n  {store_id}, which has left: {build.store_errors.get(store_id, 'no error recorded')}"
            for store_id in sorted(build.store_failures.keys() - self.stores().keys())
            if build.is_blacklisted(store_id)
        )

    async def _fail_all_compatible_blacklisted(
        self,
        build: QueuedBuild,
        build_features: set[str],
        compatible: list[S],
    ) -> None:
        """Permanently fail a build blacklisted by all compatible stores."""
        error_msg = (
            f"All compatible stores failed for {build.request.derivation.platform}"
            + (f" (requires {', '.join(sorted(build_features))})" if build_features else "")
            + ":"
            + "".join(
                f"\n  {s.store_id}: {build.store_errors.get(s.store_id, 'no error recorded')}" for s in compatible
            )
            + self._failed_and_left(build)
        )
        await self.queue.fail(build.build_id, error_msg)
        for line in error_msg.split("\n"):
            await build.post_log_and_fanout(LogNext(text=f"pynixd: {line}\n"))
