"""
Scheduler for build distribution.

Runs scheduling passes triggered by:

- New builds enqueued
- Build completes (slot opens)
- Path transfer completes (availability changes)

It knows no build graph: the goals queue a build once its inputs exist, and
every queued build is schedulable.
"""

from __future__ import annotations

import contextlib
import dataclasses
import functools
import json
import math
import random
import time
from collections import Counter
from typing import TYPE_CHECKING, Protocol

import anyio
import structlog

from nix_daemon_protocol.ids import LOCAL_STORE_ID, StoreId
from nix_daemon_protocol.query_active_builds import QueryActiveBuildsRequest, QueryActiveBuildsResponse
from nix_daemon_protocol.store_path import StorePath
from pynixd_store import active_builds
from pynixd_store.build_stats import (
    identity_of,
)
from pynixd_store.hintfmt import magenta

from . import metrics, state
from .ahead import Ahead, AheadKind, Early
from .allocator import (
    BuildAllocator,
    TelemetryStoreRanker,
    can_build_locally,
)
from .build_queue import BuildQueue, QueuedBuild
from .builders import Builder, PodBuilder, RemoteBuild
from .coming_builders import ComingBuilders
from .command_options import PynixdOption, said_yes
from .exceptions import BackendError, PynixdError, error_text
from .execution import Executor
from .placement import (
    Placer,
    StartFailure,
    TransferEstimator,
    hands_off,
    request_has_a_local_slot,
)
from .placement_trace import PlacementTrace, sweep_the_tables
from .pod_size import most_growth
from .provisioning.decide import Want, pool_of
from .reach import ANYWHERE, Reach
from .read_watch import PART_SECONDS, PARTS
from .serde import (
    BuildDerivationRequest,
    BuildDerivationResponse,
    BuildMode,
    LogNext,
)
from .service import served
from .session import detached
from .session_builders import SessionBuilderError
from .small_lane import in_the_lane
from .staging import Stager
from .store import DaemonStore, ScheduledStore, is_build_pod_store
from .store.delta_route import delta_route
from .store.engine_store import EngineStore, write_router
from .store.served import ServedLocalStore
from .store.transfer import Flights, stream_paths_store_to_store
from .substitution_queue import SubstitutionQueue
from .system_features import KNOWN_FEATURES, derivation_features, effective_required_features, terms_of
from .terms import NO_TERMS, RULE_PLUGINS_FEATURE, TERM_FEATURES, TREE_NAMES_FEATURE, Terms
from .tracing import NO_TRACING
from .unvouched import UnvouchedPaths

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Awaitable, Callable, Collection, Iterable, Mapping, Sequence, Set

    from anyio.abc import TaskGroup

    from nix_daemon_protocol.derived_path import DerivedPath
    from nix_daemon_protocol.ids import BuildId, RequestId
    from pynixd_store.active_builds import ActiveBuilds

    from .answer import Answer
    from .connection import ClientConn
    from .context import PynixdContext
    from .deferred import DeferredPath
    from .psi import StuckBuild, SystemHealth
    from .routes import PoolRoute, Route
    from .serde import (
        BasicDerivation,
        BuildDerivationRequest,
        SetOptionsRequest,
    )
    from .service import StoreService
    from .staging import Hold, Import
    from .store.base import Store
    from .store.local_daemon import LocalStore
    from .store.local_engine_store import LocalEngineStore
    from .store.sandbox_builder import SandboxBuilder

log = structlog.get_logger(__name__)

STOP_WAIT_SECONDS = 30.0
"""How long :meth:`Scheduler.close` waits for the cancelled builds to unwind. Each build's teardown is shielded and
bounded on its own; this bound only keeps a stuck one from holding the server's shutdown."""


def _needs(platform: str, features: Set[str]) -> str:
    return f"{platform} with {{{', '.join(sorted(features))}}}" if features else platform


def nest(build: QueuedBuild, builds: Iterable[QueuedBuild], askers: Sequence[ClientConn]) -> None:
    """Mark *build* nested in each running build whose build pod session among *askers* asked for it."""
    served = {asker.serves_build for asker in askers if asker.serves_build is not None}
    if not served:
        return
    for outer in builds:
        if outer.is_building and str(outer.request.drv_path) in served and outer is not build:
            build.nested_in.add(outer.build_id)
            build.depth = max(build.depth, outer.depth + 1)


def _held_there(build: QueuedBuild, store_id: StoreId) -> dict[StorePath, int]:
    """What *build* left on *store_id* and this store lacked then, each path with its size."""
    return {
        path: deferred.info.info.nar_size
        for path, deferred in build.held_outputs.items()
        if deferred.held_by == store_id
    }


def _largest_output(build: QueuedBuild, held: Mapping[StorePath, int]) -> int:
    """The size of the largest of *held* that *build* made: the others are what its outputs refer to."""
    made = {StorePath(str(path)) for path in build.request.derivation.output_paths().values() if path}
    return max((size for path, size in held.items() if path in made), default=0)


def waits_on_nested(builds: Iterable[QueuedBuild]) -> set[BuildId]:
    """The running builds that wait on a nested build not yet done: their slot is free (nixidae/nixidae#1576).

    The outer build's pod still runs, so the cluster, not the slot count, limits how many pods run.
    """
    return {outer for build in builds if not build.is_done for outer in build.nested_in}


def running_builds(builds: Sequence[QueuedBuild]) -> dict[StoreId, int]:
    """The builds that hold a slot, per store: the count the gate and the build limit both read.

    **The count is of builds, not connections.** :attr:`DaemonStore.in_flight`
    answers :attr:`pool.active_connections`, which a single ``QueryPathInfo``
    raises. Counted as builds, one query fills the single slot of ``-j1``
    (nixidae/nixidae#235), and each client query of the local store costs
    it a build's worth of score, so builds go remote (nixidae/nixidae#1125).
    A daemonless local store has no pool at all: a count from the store saw
    0 builds, so one fall took its limit to 1 and no rise came (nixidae/nixidae#1808).
    """
    waiting = waits_on_nested(builds)
    counts: dict[StoreId, int] = {}
    for build in builds:
        if build.is_building and build.assigned_store_id and build.build_id not in waiting:
            counts[build.assigned_store_id] = counts.get(build.assigned_store_id, 0) + 1
    return counts


class _AsksDaemon(Protocol):
    async def call(self, request: QueryActiveBuildsRequest) -> QueryActiveBuildsResponse: ...


async def merged_active_builds(
    registry: ActiveBuilds, daemon: _AsksDaemon | None, request: QueryActiveBuildsRequest
) -> QueryActiveBuildsResponse:
    """The builds of pynixd's builder in *registry*, then those of *daemon*, a daemon that names the feature."""
    builds = await anyio.to_thread.run_sync(active_builds.query, registry.snapshot())
    if daemon is not None:
        theirs = await daemon.call(request)
        builds += json.loads(theirs.builds)
    # `nlohmann::json::dump` writes no spaces (`daemon.cc:1118`).
    return QueryActiveBuildsResponse(builds=json.dumps(builds, separators=(",", ":")))


def _option(askers: Sequence[ClientConn], option: PynixdOption) -> str:
    """What the first of *askers* that set *option* gave it, or nothing."""
    return next((asker.pynixd_options[option] for asker in askers if option in asker.pynixd_options), "")


class Scheduler:
    """Schedules builds across stores based on locality and DAG deps."""

    def __init__(
        self,
        ctx: PynixdContext,
        importer: Callable[[Hold], Import] | None = None,
    ) -> None:
        """*importer* imports a build's deferred inputs into the local store (:class:`Stager`); the instance gives
        it, from the goal layer above this one. Without it nothing is imported, and nothing defers either.
        """
        self.ctx = ctx
        self.defers_inputs = importer is not None
        """Whether a goal may leave an input where a substituter serves it: staging can import it later."""
        self.queue = BuildQueue()
        self.queue.on_new_reach = self.trigger
        metrics.watch_queue(self.queue)
        metrics.watch_waiting(lambda: state.pending_reasons(self))
        self.substitution_queue = SubstitutionQueue(ctx)
        self.local_store = ctx.local_store
        local_builder = self.local_store.local_builder
        self.local_builder: Builder | None = (
            None if local_builder is None else Builder(local_builder, self.local_store, builds_here=True)
        )
        """The builder that builds into the local store, or ``None``: builds go to other stores; :attr:`local_store`
        answers its reads."""
        self._builders: dict[StoreId, Builder] = {}
        """One builder for each id, for its whole life: a store that reconnects swaps in under the same builder."""
        if self.local_builder is not None:
            self._builders[self.local_builder.store_id] = self.local_builder
        self.coming = ComingBuilders()
        """The builders that may still register: placement waits for one that supports a build no store here takes."""
        self.starts_no_machines = False
        """Set when this process drains: no pool gets a new machine, so a build that only a pool takes fails."""
        self.handoff: Builder | None = None
        """The hand-off target (:meth:`hand_off_to`), or ``None``. Outside :attr:`stores`: no ranking weighs it, and
        no client of this process reads from it."""

        self.ranker = TelemetryStoreRanker(ctx.settings.ranking)
        # The started stores only: `Server` marks every configured store as starting before it builds the scheduler,
        # and each reaches the allocator through `on_store_added` when its start ends. A copy of all stores held them
        # before they started, and a build went to one that never had (nixidae/nixidae#2377).
        self.allocator = BuildAllocator(self.stores, self.local_builder, self.ranker)
        self.trigger_event = anyio.Event()
        self.running = False
        self._loop_scope: anyio.CancelScope | None = None
        self._loop_ended: anyio.Event | None = None
        """Set when :meth:`start` returns: every build it ran has unwound and let go of its store."""
        self.stores_opened: anyio.Event | None = None
        """Set once the server's stores have opened; the loop places no build before, or every early one goes local."""
        self._workers: TaskGroup | None = None
        self.builds_waiting = False
        """Whether the last pass left a build waiting for a store."""
        self.pass_listeners: list[Callable[[], None]] = []
        """Called after each pass: a provisioner reads what it left waiting."""
        self._rests_until: dict[StoreId, float] = {}
        """Until when, as :func:`time.monotonic`, no further build is taken from a store for lack of memory."""
        self.launchable: Callable[[QueuedBuild], bool] = lambda _build: False
        """Whether a provisioning pool may launch a machine for a build; a provisioner sets it."""
        self.single_use: Callable[[Builder], bool] = lambda _builder: False
        """Whether a store takes one build and then no more: a single-use pool's builder; a provisioner sets it."""
        self.claim: Callable[[QueuedBuild, float | None, Mapping[str, int], Set[str]], str | None] = lambda *_: None
        """The pool whose machine a build waits for, from its expected seconds and each pool's builds and claims;
        a provisioner sets it (:meth:`Provisioner.claim`)."""
        self.pool_store_added: Callable[[Builder], None] = lambda _builder: None
        """Told each store of a provisioning pool as it joins, before the pass that may place on it."""
        self.pool_build: Callable[[StoreId, int], None] = lambda *_: None
        """Told 1 as a build's worker starts on a store, and -1 when it ended; a provisioner sets it."""
        self.pool_refusals: Callable[[QueuedBuild], Sequence[str]] = lambda _build: ()
        """Why no pool launches a machine for a build that its settings say it could; a provisioner sets it."""
        self.ahead = Ahead()
        """The builds goals will run once their inputs exist (:meth:`expect`); a provisioner counts them."""
        self.trace = PlacementTrace(ctx.settings.placement_trace)
        self.estimator = TransferEstimator(
            self.local_store,
            lambda: ctx.instance_state,
            lambda: self.stores,
            self.ranker.settings,
            self.trace,
        )
        self.estimator.substitutes.on_learned = self.trigger
        self.placer: Placer[Builder] = Placer(
            queue=self.queue,
            local=self.local_builder,
            local_id=self.local_store.store_id,
            stores=lambda: self.stores,
            ranking=self.allocator,
            settings=self.ranker.settings,
            trace=self.trace,
            estimator=self.estimator,
            rng=random.Random(),  # noqa: S311 -- placement, not cryptography
            dynamic=lambda failed, required: self.coming.coming(self.connected(), failed, required),
            launchable=lambda build: self.launchable(build),
            pool_refusals=lambda build: self.pool_refusals(build),
            claim=lambda build, expected, taken, free: self.claim(build, expected, taken, free),
            spawn=self._spawn_worker,
            start_failures=self._start_failures,
            handoff=lambda: self.handoff,
            starts_no_machines=lambda: self.starts_no_machines,
        )
        local = self.local_store
        stream = functools.partial(stream_paths_store_to_store, flights=Flights())
        self.executor: Executor[Builder, ScheduledStore, LocalStore | ServedLocalStore, LocalEngineStore] = Executor(
            queue=self.queue,
            local=local,
            local_builder=self.local_builder,
            talks=lambda builder: builder.store,
            post_build_hook=local.post_build_hook,
            sandbox=self._sandbox_of,
            pods=lambda builder: builder if isinstance(builder, PodBuilder) else None,
            stores=lambda: self.stores,
            settings=self.ranker.settings,
            trigger=self.trigger,
            stream=stream,
            remote=RemoteBuild(
                local=local,
                stream=stream,
                current=self._current,
                strip_handled_features=self.allocator.strip_handled_features,
                holds=self.queue.holds,
                by_delta=lambda store, info: (route := delta_route(local, store)) is not None and route.takes(info),
            ),
            marks=lambda: local.db,
            records=lambda: ctx.instance_state,
            signer=lambda: ctx.signer,
            add_build_log=lambda name, text: write_router(local).add_build_log(name, text),
            output_locations=ctx.output_locations,
            ca_derivations=lambda: "ca-derivations" in ctx.trust.experimental_features,
            builder_may_come=self.placer.builder_may_come,
            stager=Stager(
                local, importer, self._staging_roots, puller=lambda hold: functools.partial(self._pull_held, hold)
            ),
            unvouched_paths=UnvouchedPaths(local),
        )
        for builder in [*self.stores.values(), *([] if self.local_builder is None else [self.local_builder])]:
            self._watch(builder.store)

    def plugins_for_rules(self) -> frozenset[str] | None:
        """The derivation plugins that this host, a builder or a pool can give a build, by the feature of each. ``None``
        while a builder of the settings has not said what it has."""
        settings = self.ctx.settings
        found = {spec.feature for pool in settings.provisioning.pools for spec in pool.derivation_plugins}
        if (sandbox := self.local_store.sandbox_builder) is not None and any(
            RULE_PLUGINS_FEATURE in features for features in self.local_store.feature_matrix.values()
        ):
            found |= sandbox.plugin_features
        for features in self._features_of_builders():
            if RULE_PLUGINS_FEATURE in features:
                # A builder names its labels and its plugins alike.
                found |= features - KNOWN_FEATURES - TERM_FEATURES
        return None if self._a_builder_is_silent() else frozenset(found)

    def names_trees(self) -> bool | None:
        """Whether this host, a builder or a pool keeps the trees of ``impure-cache`` by name. ``None`` while a builder that has
        not said it could be the one."""
        pools = (pool.all_features for pool in self.ctx.settings.provisioning.pools)
        here = self.local_store.feature_matrix.values()
        if any(TREE_NAMES_FEATURE in features for features in (*pools, *here, *self._features_of_builders())):
            return True
        return None if self._a_builder_is_silent() else False

    def _features_of_builders(self) -> list[set[str]]:
        """For each builder and each of its systems. Not this host, and not the pools."""
        matrices = [store.feature_matrix for store_id, store in self.stores.items() if store_id != LOCAL_STORE_ID]
        return [features for matrix in (*matrices, self.coming.known()) for features in matrix.values()]

    def _a_builder_is_silent(self) -> bool:
        """A builder of the settings has not said what it has."""
        builders = {
            StoreId(name)
            for name, spec in self.ctx.settings.stores.items()
            if name != LOCAL_STORE_ID and not spec.no_schedule
        }
        return any(name not in self.stores or not self.stores[name].feature_matrix for name in builders)

    def builder_for(self, store: ScheduledStore, builds_into: Store) -> Builder:
        """The builder of *store*, made on first sight; another store object under a known id is another builder."""
        builder = self._builders.get(store.store_id)
        if builder is None or builder.store is not store:
            builder = self._builders[store.store_id] = (
                PodBuilder(store, builds_into, self.local_store if isinstance(self.local_store, EngineStore) else None)
                if is_build_pod_store(store)
                else Builder(store, builds_into)
            )
        return builder

    @property
    def answers_active_builds(self) -> bool:
        """Whether op 48 sees every build that runs here: pynixd's own builder's, and a daemon's that names it."""
        local = self.local_store
        if isinstance(local, DaemonStore):
            return local.answers_active_builds
        if not isinstance(local, EngineStore):
            return False
        sandbox = local.sandbox_builder
        return sandbox is not None and sandbox.builds_here

    async def query_active_builds(self, request: QueryActiveBuildsRequest) -> QueryActiveBuildsResponse:
        """QueryActiveBuilds (op 48): the builds of pynixd's builder, and those of a daemon that names the feature.

        A daemon without it never gets the request: upstream Nix closes the connection on an op it does not know.
        """
        local = self.local_store
        if not self.answers_active_builds:
            raise PynixdError(f"Querying active builds not supported by store '{magenta(local.store_id)}'")
        if isinstance(local, DaemonStore):
            response: QueryActiveBuildsResponse = await local.call(request)
            return response
        if not isinstance(local, EngineStore):
            raise RuntimeError("answers_active_builds names a local store with neither a daemon nor an engine")
        return await merged_active_builds(local.engine.active_builds, None, request)

    def forget_store(self, store_id: StoreId) -> None:
        """Drop the builder of a store that left; the next store under *store_id* starts with a new one."""
        if self.local_builder is None or store_id != self.local_builder.store_id:
            self._builders.pop(store_id, None)
        self.allocator.discard_store(store_id)
        self.queue.holds.store_left()
        self._rests_until.pop(store_id, None)

    def _start_failures(self) -> dict[StoreId, StartFailure[Builder]]:
        """The configured builders that cannot take a build now: each whose start failed, and each whose first start
        still runs. A build only one of them can take waits for it (``Placer._start_waits``)."""
        failures = {
            # Every field: a dropped one silently took the wait away (run hatk3).
            store_id: StartFailure(
                Builder(client, failure.store),
                failure.error,
                unreachable=failure.unreachable,
                attempted_at=failure.attempted_at,
                again=failure.again,
            )
            for store_id, failure in self.ctx.failed_starts.items()
            if (client := failure.store.local_builder) is not None and not client.no_schedule
        }
        for store_id, start in self.ctx.starting.items():
            # A configured store sits in the stores while it starts; a store added at run time, or a restart's
            # attempt, does not, and its adder or its failure answers for it.
            if (
                store_id in failures
                or self.ctx.stores.get(store_id) is not start.store
                or (client := start.store.local_builder) is None
                or client.no_schedule
            ):
                continue
            failures[store_id] = StartFailure(
                Builder(client, start.store),
                f"is starting since {start.began}",
                unreachable=True,
                attempted_at=start.since,
                starting=True,
            )
        return failures

    def _sandbox_of(self, builder: Builder) -> SandboxBuilder | None:
        """pynixd's sandbox for *builder*: the local store's, or another local store's that runs no daemon.

        On op 36's ``pynixd`` route the local store's sandbox takes every build and refuses what it cannot build;
        on the ``daemon`` route the daemon builds. Another local store's daemon takes every build.
        """
        if builder is self.local_builder:
            if not isinstance(self.local_store, EngineStore):
                return None
            return self.local_store.sandbox_builder
        store = self.ctx.stores.get(builder.store_id)
        if store is None or store is self.local_store or builder.runs_daemon:
            return None
        return store.sandbox_builder

    def _current(self, store_id: StoreId) -> ScheduledStore | None:
        """The store under *store_id* now: a reverse builder that reconnects is a new object under the same id."""
        store = self.ctx.stores.get(store_id)
        return None if store is None else store.local_builder

    @property
    def held_by_pressure(self) -> set[BuildId]:
        """Builds the last pass left pending because each candidate store was at its build limit."""
        return self.placer.held_by_pressure

    @property
    def waits_after_kill(self) -> set[BuildId]:
        """Builds the last pass left pending because no store had the memory they need after a kill."""
        return self.placer.waits_after_kill

    @property
    def no_candidate(self) -> set[BuildId]:
        """Builds the last pass left pending because no store could take them."""
        return self.placer.no_candidate

    @property
    def short_of_memory(self) -> set[BuildId]:
        """``preferLocalBuild`` builds the last pass left pending for memory on the local store."""
        return self.placer.short_of_memory

    @property
    def stores(self) -> dict[StoreId, Builder]:
        """The builders of the stores that serve now, by id; a builder whose store is gone or still starts is dropped."""
        builders = {
            store_id: self.builder_for(client, store)
            for store_id, store in self.ctx.stores.items()
            if (client := store.local_builder) is not None and not client.no_schedule and self.ctx.started(store)
        }
        for store_id in self._builders.keys() - builders.keys():
            if self.local_builder is None or store_id != self.local_builder.store_id:
                del self._builders[store_id]
        return builders

    @property
    def dynamic_feature_matrix(self) -> dict[str, set[str]]:
        """Every system and feature that a declared or remembered builder offers, connected or not."""
        return self.coming.known()

    def add_dynamic_feature(self, system: str, feature: str = "") -> None:
        """Declare that builders of *system*, with *feature*, exist, also while none is connected: a build for them
        queues instead of failing."""
        self.add_dynamic_features({system: {feature} if feature else set()})

    def add_dynamic_features(self, feature_matrix: Mapping[str, Set[str]]) -> None:
        """Declare each system and its features of *feature_matrix*, as :meth:`add_dynamic_feature`."""
        self.coming.declare(feature_matrix)
        self.trigger()

    def connected(self) -> set[StoreId]:
        """The stores here whose builder's link is up. A builder that a link fault took counts as away before its store
        leaves, so a build it failed waits for it to come back, also in the pass that runs before the removal."""
        return {
            store_id
            for store_id, store in self.ctx.stores.items()
            if (client := store.local_builder) is None or not client.link_lost
        }

    def remember_builder(self, store_id: StoreId, matrix: Mapping[str, Set[str]], node: str | None = None) -> None:
        """A dialling builder on *node* registered *matrix*: a build it supports waits for it while it is away."""
        self.coming.remember(store_id, matrix, node)
        self.trigger()

    def trigger(self) -> None:
        """Signal that a scheduling pass is needed."""
        self.trigger_event.set()

    def _watch(self, store: ScheduledStore) -> None:
        """Feed *store*'s build limit this scheduler's count, and run a pass when the limit rises."""
        store.on_capacity = self.trigger
        store.builds_running = functools.partial(self.running_on, store.store_id)
        store.sample_listeners.add(self.on_sample)
        store.sample_listeners.add(functools.partial(self.look_at_the_stuck, store.store_id))

    def running_on(self, store_id: StoreId) -> int:
        """The builds that count against the build limit of *store_id* now."""
        return running_builds(self.queue.queue).get(store_id, 0) - in_the_lane(self.queue.building, store_id)

    def on_store_added(self, store: ScheduledStore, dynamic: bool = False) -> None:
        """Hook called by Server when a new store is added.

        With *dynamic*, the scheduler remembers the store's feature matrix, so that a build it supports waits for it
        after it leaves (:meth:`remember_builder`).
        """
        log.info("store_added_to_scheduler", store_id=store.store_id, dynamic=dynamic)
        held = self.ctx.stores.get(store.store_id)
        builder = self.builder_for(store, store if held is None else held)
        if not store.no_schedule:
            self.allocator.add_store(builder)
            self._watch(store)
        if dynamic and store.feature_matrix:
            self.remember_builder(store.store_id, store.feature_matrix, store.node_name)
        if store.pool is not None:
            self.pool_store_added(builder)
        self.trigger()

    async def drain_store(
        self, store_id: StoreId, drain_timeout: float = 300.0, *, until: anyio.CancelScope | None = None
    ) -> None:
        """Gracefully drain and stop using a store for new builds.

        *until*, in place of *drain_timeout*: the deadline of a machine that goes by itself soon after it. The caller may
        move the deadline. A build that then only sends its outputs is left to the end of the machine.
        """
        held = self.ctx.stores.get(store_id)
        client = None if held is None else held.local_builder
        if held is None or client is None:
            return
        store = self.builder_for(client, held)

        log.info(
            "draining_store_in_scheduler",
            store_id=store_id,
            drain_timeout=drain_timeout if until is None else round(until.deadline - anyio.current_time(), 1),
        )
        store.draining = True
        self.trigger()

        with anyio.move_on_after(drain_timeout) if until is None else until as waited:
            # Builds first: between the end of a build and the pull of its outputs, no connection is out.
            while running := [b for b in self.queue.queue if b.is_building and b.assigned_store_id == store_id]:
                await running[0].until_worker_gone()
            await store.until_idle()
        if waited.cancelled_caught:
            log.warning("drain_timeout_reached", store_id=store_id, in_flight=store.in_flight)

        pending = await self.queue.get_pending()
        for build in pending:
            if build.assigned_store_id == store_id:
                if until is not None and build.only_sends:
                    continue
                if build.is_building:
                    log.info(
                        "cancelling_build_for_store_removal",
                        build_id=build.build_id,
                        store_id=store_id,
                    )
                    build.cancel_worker()
                build.reset_for_retry(store_id, f"{store_id} was removed while the build ran")

        self.trigger()

    def workers_on(self) -> Counter[StoreId]:
        """The builds that run on each store, with those that wait for a nested build or copy their outputs."""
        return Counter(b.assigned_store_id for b in self.queue.building if b.assigned_store_id is not None)

    async def take_back(self, store_id: StoreId, reason: str) -> None:
        """Queue each build that runs on *store_id* again, and tell its clients *reason*. The machine goes, and neither
        the store nor the build failed, so none counts a failure."""
        running = [b for b in self.queue.queue if b.is_building and not b.is_done and b.assigned_store_id == store_id]
        for build in running:
            log.info("build_taken_back", build_id=build.build_id, store_id=store_id, reason=reason)
            build.cancel_worker()
            build.reset_for_disruption()
            # Else the end of a drain counts it as a build that ran there to its timeout.
            build.assigned_store_id = None
        for build in running:
            await build.post_log_and_fanout(LogNext(text=f"pynixd: {reason}; queued again\n"))
        self.trigger()

    async def hand_off_to(self, store: ScheduledStore, builds_into: Store) -> Builder:
        """From now on, each build that *store* can take and has not failed goes to *store*, before any ranking.

        A hand-over's successor (``docs/design/handover-queue.md``): it builds into the served store, so *builds_into*
        is :attr:`local_store`. A build that holds a slot elsewhere but has not started yet comes back for it.
        """
        target = self.handoff = Builder(store, builds_into, builds_here=builds_into is self.local_store)
        self._watch(store)
        await self.take_back_unstarted(target, f"{target.store_id} takes it")
        self.trigger()
        return target

    def stop_hand_off(self) -> None:
        """Place every build by ranking again; a build that runs on the target runs on."""
        self.handoff = None
        self.trigger()

    async def ends_a_pass(self, limit: float) -> bool:
        """Whether a pass asked for now ends within *limit* seconds: a scheduler that works ends one, also when it
        places nothing."""
        passed = anyio.Event()
        self.pass_listeners.append(passed.set)
        try:
            self.trigger()
            with anyio.move_on_after(limit):
                await passed.wait()
        finally:
            self.pass_listeners.remove(passed.set)
        return passed.is_set()

    async def tell_waiting(self, reason: str) -> None:
        """Tell the clients of each build that no store has taken why it waits."""
        for build in [b for b in self.queue.queue if b.is_pending]:
            await build.tell_wait(reason)

    def handoff_misses_a_build(self) -> bool:
        """Whether a build waits that the hand-off target does not take and has not failed: it may name the system yet."""
        target = self.handoff
        return target is not None and any(
            b.is_pending
            and target.store_id not in b.store_failures
            and not hands_off(target, b, effective_required_features(b.request))
            for b in self.queue.queue
        )

    async def take_back_unstarted(self, target: Builder, reason: str) -> None:
        """Queue again each build that *target* takes and that holds a slot on another store but has not started: it
        waits for a connection, a pod or its inputs, so the move loses little. Its clients hear *reason*."""
        moving = [
            b
            for b in self.queue.queue
            if b.is_building
            and not b.is_done
            and b.started_at is None
            and b.assigned_store_id not in (None, target.store_id)
            and hands_off(target, b, effective_required_features(b.request))
        ]
        for build in moving:
            log.info("build_taken_back", build_id=build.build_id, store_id=build.assigned_store_id, reason=reason)
            build.cancel_worker()
            build.reset_for_disruption()
            build.assigned_store_id = None
        for build in moving:
            await build.post_log_and_fanout(LogNext(text=f"pynixd: {reason}; queued again\n"))

    @contextlib.asynccontextmanager
    async def _staging_roots(self) -> AsyncIterator[Hold]:
        """A temporary roots session for one staging, as a client session has: an import outlives the run's push."""
        local = self.local_store
        session = local.root_writer.session(read_only=local.layout.read_only)

        async def hold(paths: Collection[StorePath]) -> None:
            if not await session.add_many(paths):
                raise BackendError(f"pynixd: store {local.store_id} cannot hold staged inputs against its collector")

        try:
            yield hold
        finally:
            with anyio.CancelScope(shield=True):
                await session.close()

    async def bring_here(
        self, drv_path: str, absent: Mapping[StorePath, DeferredPath], paths: Collection[StorePath]
    ) -> None:
        """Pull into the local store the closure of *paths* that a build of *drv_path* left on its builder.

        For a goal that needs outputs here after the build deferred them (``docs/design/deferred-outputs.md``): the
        same staging as a build's inputs. Raises :exc:`InputsUnavailable` for a path no pull brought.
        """
        async with self.executor.stager.staging(drv_path, absent) as staged:
            await staged.into_local(paths)

    async def bring_held(self, store_id: StoreId, smaller_than: int | None) -> None:
        """Pull what builds left on *store_id*, whose machine goes soon, and hold it here until no request needs it.

        The smallest first, and what a build leaves there later too. *smaller_than*: not the outputs of a build with one
        of this many bytes or more, which the machine puts into the bucket of its pool. A failed pull is only logged: a
        request that then misses an output builds it again (``docs/design/end-notice.md``). Returns once the store is gone
        and no request needs what it held.
        """
        holds = self.queue.holds
        tried: set[BuildId] = set()
        async with self._staging_roots() as hold:
            while True:
                changed = holds.changed
                if not holds.holding(store_id) and store_id not in self.ctx.stores:
                    return
                there = [
                    (build, held)
                    for build in self.queue.queue
                    if build.build_id not in tried
                    and (held := _held_there(build, store_id))
                    and (smaller_than is None or _largest_output(build, held) < smaller_than)
                ]
                if not there:
                    await changed.wait()
                    continue
                build, held = min(there, key=lambda one: sum(one[1].values()))
                tried.add(build.build_id)
                try:
                    came = await self._pull_held(hold, store_id, set(held))
                except Exception as e:  # noqa: BLE001 -- the goals of the request repair what is missing
                    log.warning(
                        "held_outputs_not_brought", build_id=build.build_id, store_id=store_id, error=error_text(e)
                    )
                else:
                    log.info(
                        "held_outputs_brought",
                        build_id=build.build_id,
                        store_id=store_id,
                        paths=len(came),
                        nar_bytes=sum(held.values()),
                    )

    async def _pull_held(self, hold: Hold, store_id: StoreId, paths: Collection[StorePath]) -> set[StorePath]:
        """Pull paths a build left on *store_id* under one staging's roots (``docs/design/deferred-outputs.md``)."""
        await hold(paths)
        return await self.executor.pull_held(store_id, paths)

    async def can_build_here(self, platform: str, features: set[str], options: SetOptionsRequest | None) -> bool:
        """Whether the local store could ever build a derivation of *platform* needing *features*, under the client's
        *options* (:func:`can_build_here`).

        Every derivation with inputs asks this, so the answer for one the local store builds costs one synchronous
        check: only a derivation it cannot build reads the external builders, which reads the Nix configuration.
        """
        sandbox = self.local_store.sandbox_builder
        external = None if sandbox is None else functools.partial(sandbox.external_builder_systems, options)
        return await can_build_locally(platform, features, self.local_builder, external)

    async def reach(self, options: SetOptionsRequest | None, askers: Sequence[ClientConn]) -> Reach:
        """Where a build of these clients may run: the stores of their ``builders``, and the pools they named.

        Raises :exc:`SessionBuilderError` for a pool that does not exist, and for ``pynixd-pool-only`` with no pool.
        """
        builders = None
        pools: tuple[str, ...] = ()
        value = options.overrides.get("builders") if options is not None else None
        if value is not None and not value.strip():
            # Nix's word for "no remote builders": the build stays on the local store. An untrusted client may say it
            # too (`daemon.cc:297`).
            builders = frozenset()
        elif value and self.ctx.session_builders is not None:
            target = await self.ctx.session_builders.stores_for(value)
            builders, pools = (target.stores, target.pools) if target is not None else (frozenset(), ())
        named = _option(askers, PynixdOption.POOL)
        if named and self.ctx.session_builders is not None:
            pools = self.ctx.session_builders.named_pools([*pools, *filter(None, named.split(","))])
            if builders is None:
                # Not `None`: the build runs on its pools and the local store only.
                builders = frozenset()
        if not said_yes(PynixdOption.POOL_ONLY, _option(askers, PynixdOption.POOL_ONLY) or "false"):
            return Reach(builders, pools)
        if not pools:
            raise SessionBuilderError(
                f"'{PynixdOption.POOL_ONLY}' needs a pool: name one with '--option {PynixdOption.POOL} NAME'"
            )
        return Reach(frozenset(), pools, not_here=True)

    async def routed(self, route: Route, platform: str, features: Set[str]) -> Reach:
        """The reach of a build that a rule gives a place, or :data:`~pynixd.reach.ANYWHERE`.

        Raises :exc:`SessionBuilderError` for a place that does not exist, or that its settings say cannot build it:
        before the inputs, and not after hours of them.
        """
        if route.builders is not None:
            return await self._on_builders(route.builders, platform, features)
        return ANYWHERE if route.pool is None else self._on_pool(route.pool, platform, features)

    async def _on_builders(self, names: Sequence[str], platform: str, features: Set[str]) -> Reach:
        # By the settings and not by the stores that are up: a builder that is down is waited for.
        known = {
            name for name, spec in self.ctx.settings.stores.items() if name != LOCAL_STORE_ID and not spec.no_schedule
        }
        here = self.local_builder
        if here is not None and not here.no_schedule:
            known.add(LOCAL_STORE_ID)
        for name in names:
            if name not in known:
                raise SessionBuilderError(
                    f"pynixd has no builder '{name}' in its settings. A rule can name: {', '.join(sorted(known)) or 'none'}"
                )
        builders = frozenset(StoreId(name) for name in names if name != LOCAL_STORE_ID)
        # One that is not up yet, or lost its link, may name another system when it comes.
        up = [store for store_id, store in self.stores.items() if store_id in builders and store.is_healthy]
        remote = len(up) < len(builders) or any(store.supports_derivation(platform, set(features)) for store in up)
        here_too = LOCAL_STORE_ID in names and await self.can_build_here(platform, set(features), None)
        if not remote and not here_too:
            where = Reach(builders, not_here=LOCAL_STORE_ID not in names).words()
            raise SessionBuilderError(f"{where} does not build for {_needs(platform, features)}")
        return Reach(builders, not_here=LOCAL_STORE_ID not in names)

    def _on_pool(self, route: PoolRoute, platform: str, features: Set[str]) -> Reach:
        # The rule's order, not that of the settings.
        names = tuple(dict.fromkeys([route.name, *route.next]))
        pools = {pool.name: pool_of(pool) for pool in self.ctx.settings.provisioning.pools}
        for name in names:
            if name not in pools:
                raise SessionBuilderError(f"pynixd has no provisioning pool '{name}'")
            if not pools[name].builds(Want(platform, frozenset(features), pools=names)):
                raise SessionBuilderError(f"pool '{name}' does not build for {_needs(platform, features)}")
        return Reach(
            frozenset() if route.only else None,
            names,
            not_here=route.only,
            share=route.share,
            timeout=route.timeout,
        )

    async def expect(
        self,
        drv_path: str,
        derivation: BasicDerivation,
        build_mode: BuildMode,
        askers: Sequence[ClientConn],
        route: Reach | None = None,
        terms: Terms = NO_TERMS,
        *,
        tell: Callable[[str], Awaitable[None]],
    ) -> Callable[[], None] | None:
        """Hold a build a goal will run once its inputs exist in :attr:`ahead`. nixidae/nixidae#1740.

        The goal calls the answer when the build reaches the queue or the goal ends; ``None``: nothing is held. *tell*
        sends the goal's clients a line.
        """
        if not self.ahead.enabled and not self.ahead.early_pools:
            return None
        options = next((c.options for c in askers if c.options is not None), None)
        reach = route or await self.reach(options, askers)
        features = terms.features | derivation_features(derivation)
        early = None
        pool = next((name for name in reach.pools if name in self.ahead.early_pools), None)
        if build_mode == BuildMode.NORMAL and reach.only_a_pool and pool is not None:
            early = Early(drv_path, derivation.platform, features, reach.pools, alone=reach.share is False)
            if not any(store.pool in reach.pools for store in self.stores.values()):
                name = StorePath(drv_path).base_name().removesuffix(".drv")
                await tell(f"pynixd: asks pool '{pool}' for a machine for '{name}' now, while its inputs come\n")
        if not self.ahead.enabled:
            if early is None:
                return None
            self.ahead.hold_early(early)
            return lambda: self.ahead.early.remove(early)
        seconds = await self.expected_seconds(derivation)
        kind = AheadKind(
            platform=derivation.platform,
            features=features,
            build_mode=build_mode,
            build_local=derivation.build_local,
            builders=reach.builders,
            pools=reach.pools,
            not_here=reach.not_here and build_mode == BuildMode.NORMAL,
        )
        self.ahead.hold(drv_path, kind, seconds)
        if early is not None:
            self.ahead.hold_early(early)

        def release() -> None:
            self.ahead.release(drv_path)
            if early is not None:
                self.ahead.early.remove(early)

        return release

    async def expected_seconds(self, derivation: BasicDerivation) -> float | None:
        """How long the build ran before, or ``None`` with no history."""
        db = self.ctx.instance_state
        ms = None if db is None else await db.expected_build_ms(identity_of(derivation))
        return None if ms is None else ms / 1000

    async def build_derivation(
        self,
        request: BuildDerivationRequest,
        scheduler_request_id: RequestId | None = None,
        derived_paths_for_request: set[DerivedPath] | None = None,
        from_goal_path: bool = False,
        goal_request_id: RequestId | None = None,
        options: SetOptionsRequest | None = None,
        delegated: bool = False,
        askers: Sequence[ClientConn] = (),
        slot_of: StorePath | None = None,
        service: StoreService | None = None,
        absent_inputs: Mapping[StorePath, DeferredPath] | None = None,
        outputs_here: bool = True,
        route: Reach | None = None,
        runs_with: SetOptionsRequest | None = None,
    ) -> tuple[BuildId, Answer[BuildDerivationResponse]]:
        """Add a build to the queue and trigger the scheduler. *askers* go to :meth:`BuildQueue.enqueue`.

        *slot_of* is the derivation of a running build that waits for this one (:attr:`QueuedBuild.slot_of`). *service* is
        what the build builds for (:attr:`QueuedBuild.service`); ``None`` is the instance's. *absent_inputs* are the
        deferred inputs of the build (:attr:`QueuedBuild.absent_inputs`). *outputs_here*: as :meth:`BuildQueue.enqueue`'s.
        *route* is where the client's rule sends the build (:meth:`routed`), in place of :meth:`reach`. *runs_with*: as
        :meth:`BuildQueue.enqueue`'s.
        """
        t0 = time.monotonic()
        hint = None
        memory = None
        cores_used = None
        if (db := self.ctx.instance_state) is not None:
            identity = identity_of(request.derivation)
            hint = await db.expected_build_ms(identity)
            memory = await db.memory_model(identity)
            cores_used = await db.cores_used(identity)
        t_hint = time.monotonic()

        reach = route or await self.reach(options, askers)
        here_anyway = reach.not_here and request.build_mode != BuildMode.NORMAL
        asked = reach
        if here_anyway:
            # A check or a repair acts on this store, so it builds here or nowhere.
            reach = dataclasses.replace(reach, not_here=False, share=None)
        sandbox = self.local_store.sandbox_builder
        external = frozenset() if sandbox is None else await sandbox.external_builder_systems(options)
        # No await after the enqueue: a caller cancelled there would hold a claim and not know its build.
        res = await self.queue.enqueue(
            request,
            expected_duration=hint,
            scheduler_request_id=scheduler_request_id,
            derived_paths_for_request=derived_paths_for_request,
            from_goal_path=from_goal_path,
            goal_request_id=goal_request_id,
            options=options,
            delegated=delegated,
            askers=askers,
            reach=reach,
            outputs_here=outputs_here,
            runs_with=runs_with,
        )
        queued = self.queue.by_id.get(res[0])
        if queued is not None and here_anyway:
            queued.notices.append(f"a check or a repair always builds here, not on {asked.words()}")
        if queued is not None and slot_of is not None:
            queued.slot_of = slot_of
        if queued is not None and queued.service is None:
            queued.service = service if service is not None else served(self.ctx)
        if queued is not None:
            nest(queued, self.queue.by_id.values(), askers)
        if queued is not None and queued.memory_model is None:
            queued.memory_model = memory
        if queued is not None and queued.cores_used is None:
            queued.cores_used = cores_used
        if queued is not None and absent_inputs:
            queued.absent_inputs.update(absent_inputs)
            log.info(
                "build_inputs_deferred",
                build_id=queued.build_id,
                drv=str(request.drv_path),
                paths=len(queued.absent_inputs),
                nar_bytes=sum(d.info.info.nar_size for d in queued.absent_inputs.values()),
            )
        if queued is not None:
            queued.external_systems |= external
        t_enqueue = time.monotonic()
        self.trigger()

        log.debug(
            "build_derivation_timing",
            drv=str(request.drv_path),
            hint=f"{t_hint - t0:.3f}s",
            enqueue=f"{t_enqueue - t_hint:.3f}s",
            total=f"{t_enqueue - t0:.3f}s",
        )
        return res

    @contextlib.asynccontextmanager
    async def workers(self) -> AsyncIterator[None]:
        """The task group every build runs in, and the queue's log senders. Leaving it cancels them all."""
        async with self.queue.sending(), anyio.create_task_group() as tg:
            self._workers = tg
            try:
                yield
            finally:
                self._workers = None
                self.estimator.substitutes.task_group = None
                tg.cancel_scope.cancel()

    def _spawn_worker(self, build: QueuedBuild, store: Builder) -> None:
        workers = self._workers
        if workers is None:
            raise RuntimeError("builds run only inside Scheduler.workers")
        if self.single_use(store):
            # Here, with no await since the placer chose it: the next placement in this pass skips the store.
            store.draining = store.used = True
        scope = anyio.CancelScope()
        build.worker = scope
        self.pool_build(store.store_id, 1)
        workers.start_soon(self._run_worker, build, store, scope)

    async def _run_worker(self, build: QueuedBuild, store: Builder, scope: anyio.CancelScope) -> None:
        # One crashed build must not cancel its siblings in the group.
        try:
            # A cancel from before the start lands at the first await only,
            # after `Executor.run` has already marked paths and named a store.
            if scope.cancel_called:
                return
            # A build serves every client that joins it and outlives the one that asked, so it runs under no client's session.
            with scope, detached():
                await build.tell_placed(store.store_id, store.pool)
                await self.executor.run(build, store)
        except Exception as e:
            # Failed, not left pending: the loop would retry a deterministic
            # crash on every pass. `fail` raises ValueError for a pruned build.
            log.exception("build_worker_crashed", build_id=build.build_id)
            with contextlib.suppress(ValueError):
                await self.queue.fail(build.build_id, f"pynixd internal error: {error_text(e)}")
        finally:
            build.worker_ended(scope)
            self.pool_build(store.store_id, -1)
            self.trigger()

    async def start(self) -> None:
        """Run the scheduler loop. Its end cancels every build."""
        self.running = True
        self._loop_ended = ended = anyio.Event()
        try:
            with anyio.CancelScope() as self._loop_scope:
                await self._loop()
        finally:
            ended.set()

    async def _loop(self) -> None:
        log.info("scheduler_started")
        self.trace.collected = self.ctx.tracing is not NO_TRACING
        if self.stores_opened is not None:
            await self.stores_opened.wait()
        async with self.workers():
            self.estimator.substitutes.task_group = self._workers
            if self._workers is not None and self.ctx.instance_state is not None:
                self._workers.start_soon(sweep_the_tables, self.ctx.instance_state, self.trace.settings)
            while self.running:
                try:
                    wake = self.placer.next_wake
                    with anyio.move_on_after(math.inf if wake is None else max(0.0, wake - time.monotonic())):
                        await self.trigger_event.wait()
                    self.trigger_event = anyio.Event()
                    await self.schedule()
                    await anyio.sleep(0.01)
                except Exception:
                    log.exception("scheduler_pass_failed")
                    await anyio.sleep(1.0)

    def on_sample(self, health: SystemHealth) -> None:
        """Run a pass on a store's sample while a build waits.

        A store the ranking dropped, short of disk or under a :attr:`min_schedule_score`,
        comes back by its figures alone, and nothing else would wake
        the loop: the build waited until an unrelated event. :attr:`on_capacity`
        covers only a rising build limit. nixidae/nixidae#1016.
        """
        del health
        if self.builds_waiting:
            self.trigger()

    def look_at_the_stuck(self, store_id: StoreId, health: SystemHealth) -> None:
        """Take a build back that gets nowhere on *store_id* for lack of memory, while another store has the room.

        One, and then none of that store for a while: what stays may fit. ``docs/design/builds-that-get-nowhere.md``.
        """
        if not health.stuck or time.monotonic() < self._rests_until.get(store_id, 0.0):
            return
        here = {
            build.sample_name: build
            for build in self.queue.building
            if build.assigned_store_id == store_id and build.started_at is not None and not build.is_done
        }
        for name, stuck in sorted(health.stuck.items(), key=lambda item: -item[1].read_bytes):
            build = here.get(name)
            if build is not None and self._leaves_for_memory(build, store_id, stuck):
                self._take_back_for_memory(build, store_id, stuck)
                return

    def _leaves_for_memory(self, build: QueuedBuild, store_id: StoreId, stuck: StuckBuild) -> bool:
        # As placement asks after the reset: an earlier kill may have shown that it needs more.
        most = max(stuck.could_hold_bytes, build.killed_at_bytes or 0)
        needs = most_growth(most, terms_of(build.request).memory)
        return (
            store_id not in build.left_for_memory
            and not build.only_sends
            and build.request.build_mode == BuildMode.NORMAL
            # Without the local store such a build waits for it.
            and not build.request.derivation.build_local
            # Else its own limit holds it on another store too.
            and needs > stuck.could_hold_bytes
            and self.placer.has_roomier_store(build, needs, running_builds(self.queue.queue))
        )

    def _take_back_for_memory(self, build: QueuedBuild, store_id: StoreId, stuck: StuckBuild) -> None:
        log.warning(
            "build_got_nowhere",
            build_id=build.build_id,
            drv=str(build.request.drv_path),
            store_id=store_id,
            read_bytes=stuck.read_bytes,
            could_hold_bytes=stuck.could_hold_bytes,
        )
        metrics.BUILDS_GOT_NOWHERE.labels(store_id=store_id).inc()
        self._rests_until[store_id] = time.monotonic() + 2 * PART_SECONDS
        build.cancel_worker()
        build.reset_for_more_memory(store_id, stuck.could_hold_bytes)
        build.assigned_store_id = None
        build.notices.append(
            f"{store_id} has too little memory for this build: it read {stuck.read_bytes // 2**30} GiB from the disk in "
            f"{PARTS * PART_SECONDS / 60:.0f} minutes, and builds can hold {stuck.could_hold_bytes // 2**20} MiB there; "
            "building again on a store with more"
        )
        self.trigger()

    async def stop(self) -> None:
        """Stop the scheduler loop, which cancels every build."""
        self.running = False
        self.trigger()

    async def close(self) -> None:
        """Stop the loop, cancel its builds and wait until they have unwound.

        The server closes the stores next: a build still unwinding would hold a connection of a closed pool.
        """
        await self.substitution_queue.close()
        await self.stop()
        if self._loop_scope is not None:
            self._loop_scope.cancel()
        if (ended := self._loop_ended) is None:
            return
        with anyio.move_on_after(STOP_WAIT_SECONDS) as waited:
            await ended.wait()
        if waited.cancelled_caught:
            log.warning("scheduler_builds_still_unwinding", seconds=STOP_WAIT_SECONDS)

    async def schedule(self) -> None:
        """The core scheduling logic.

        1. Populate metadata for builds that need it.
        2. Filter schedulable vs waiting builds.
        3. Assign schedulable builds to stores.
        4. Update store metrics.
        """
        self.placer.pass_id += 1
        pending = await self.queue.get_pending()
        if not pending:
            self.builds_waiting = False
            self.placer.no_candidate = set()
            self.placer.short_of_memory = set()
            self.placer.held_by_pressure = set()
            self.placer.wants_lane = {}
            self.placer.waits_after_kill = set()
            self.placer.next_wake = None
            self._update_store_metrics()
            self._passed()
            return

        for build in pending:
            if build.notices:
                await build.send_notices()

        schedulable, running_builds = self._filter_schedulable(pending)

        waiting_slot = await self.placer.assign(schedulable, running_builds)
        self.builds_waiting = bool(waiting_slot)

        self._update_store_metrics()
        self._passed()

        log.debug(
            "scheduling_pass_done",
            pending=len(pending),
            waiting_slot=len(waiting_slot),
            in_flight={s.store_id: s.in_flight for s in self.stores.values()},
            cpu_util={
                s.store_id: f"{s.cpu_util.utilization:.1f}%" if s.cpu_util else None for s in self.stores.values()
            },
        )

    def _passed(self) -> None:
        for listener in self.pass_listeners:
            listener()

    def _filter_schedulable(
        self,
        pending: list[QueuedBuild],
    ) -> tuple[list[QueuedBuild], dict[StoreId, int]]:
        """Triage pending builds into schedulable, and count the running builds per store (:func:`running_builds`)."""
        schedulable: list[QueuedBuild] = []

        assigned_count: dict[StoreId, int] = {s.store_id: 0 for s in self.stores.values()}
        assigned_count.update(running_builds(pending))

        for build in pending:
            if build.is_building:
                continue

            # All builds are schedulable; missing inputs are
            # discovered and pulled during execution.
            schedulable.append(build)

        return schedulable, assigned_count

    def request_has_a_local_slot(self, request_id: RequestId) -> bool:
        """Whether *request_id* runs fewer local builds than its ``max-jobs``."""
        return request_has_a_local_slot(self.queue, self.local_store.store_id, request_id)

    def _update_store_metrics(self) -> None:
        """Update per-store metrics."""
        for s in self.stores.values():
            metrics.STORE_HEALTHY.labels(store_id=s.store_id).set(
                1 if s.is_healthy else 0,
            )
            if s.cpu_util:
                metrics.STORE_CPU_UTILIZATION.labels(store_id=s.store_id).set(
                    s.cpu_util.utilization,
                )
