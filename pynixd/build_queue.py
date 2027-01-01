"""Queued build tracking for the scheduler."""

from __future__ import annotations

import contextlib
import itertools
import time
from dataclasses import dataclass, field
from typing import TYPE_CHECKING

import anyio
import structlog

from nix_daemon_protocol.ids import LOCAL_STORE_ID, BuildId, RequestId, StoreId
from nix_daemon_protocol.logs import LogStartActivity, LogStopActivity
from nix_daemon_protocol.protocol import ActivityType, Verbosity
from pynixd_store.live_log import LiveLog
from pynixd_store.store_path import StorePath

from . import metrics, wire
from .activity import next_activity_id
from .answer import Answer
from .blocked import ROOM_WAIT, Blocked
from .coming_builders import COMING_BUILDER_WAITS, PROVISIONED_PREFIX
from .exceptions import DelegationLoopError
from .limits import outlasts
from .output_holds import OutputHolds
from .pod_size import most_growth
from .reach import ANYWHERE, Reach, agreed, place_words
from .serde import BuildDerivationResponse, BuildMode, BuildResult, BuildResultStatus, LogNext
from .serde.context import WriteContext
from .session import NO_SESSION, SharedGroup
from .state_models import QueueCounts
from .system_features import terms_of
from .tracing import NO_TRACE, NO_TRACING, BuildTrace, Ending, Tracing

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Callable, Coroutine, Mapping, Sequence, Set as AbstractSet
    from pathlib import Path

    from nix_daemon_protocol.derived_path import DerivedPath
    from nix_daemon_protocol.logs import LogMessage
    from nix_daemon_protocol.valid_path_info import ValidPathInfo
    from pynixd_store.build_stats import BuildObservation, StoreEstimate
    from pynixd_store.memory_model import MemoryModel

    from .connection import ClientConn
    from .deferred import DeferredPath
    from .limits import Limit, SetLimit
    from .serde import BuildDerivationRequest, SetOptionsRequest
    from .service import StoreService
log = structlog.get_logger(__name__)

MAX_STORE_RETRIES = 3
MAX_SQUEEZES = 10
"""Attempts that others may squeeze out of a machine's memory. With 3, one of 24 builds failed beside a pod that grew every
40 s: each attempt has an even chance there."""


@dataclass
class SchedulerBuildRequest:
    """The builds that one caller waits for together. Nothing in pynixd makes one: nixidae/nixidae#2112.

    Individual QueuedBuilds come and go (completing, spawning trampoline
    derivations, etc.), but this request answer stays until all paths
    the client asked for are satisfied.
    """

    id: RequestId
    derived_paths: set[DerivedPath]
    build_mode: BuildMode
    client: ClientConn | None
    answer: Answer[dict[DerivedPath, BuildResult]]
    active_build_ids: set[BuildId] = field(default_factory=set)
    all_build_ids: set[BuildId] = field(default_factory=set)
    build_to_derived: dict[BuildId, set[DerivedPath]] = field(default_factory=dict)
    results: dict[DerivedPath, BuildResult] = field(default_factory=dict)

    def add_build(self, build_id: BuildId, derived_paths: set[DerivedPath]) -> None:
        """Track a new build as part of this request."""
        self.active_build_ids.add(build_id)
        self.all_build_ids.add(build_id)
        self.build_to_derived[build_id] = derived_paths

    def build_completed(self, build_id: BuildId) -> bool:
        """Remove build from active set. Returns True if request is complete."""
        self.active_build_ids.discard(build_id)
        return not self.active_build_ids

    def resolve_if_done(self) -> bool:
        """Resolve the answer if all active builds are done."""
        if not self.active_build_ids and not self.answer.done():
            self.answer.set(dict(self.results))
            return True
        return False


class QueuedBuild:
    """State for a single derivation build task.

    Lifecycle:

    - is_pending: queued but not assigned
    - is_building: task spawned and running
    - is_done: answer resolved
    """

    def __init__(
        self,
        build_id: BuildId,
        request: BuildDerivationRequest,
        answer: Answer[BuildDerivationResponse],
        expected_duration: int | None = None,
        scheduler_request_ids: set[RequestId] | None = None,
        options: SetOptionsRequest | None = None,
        building: set[QueuedBuild] | None = None,
        start_sender: Callable[..., bool] | None = None,
        spill_dir: Path | None = None,
    ) -> None:
        """Track a single derivation build through its lifecycle.

        Args:
            build_id: Unique build identifier.
            request: The build request (drv, build mode, etc.).
            answer: Resolved when the build completes or fails.
            expected_duration: Hint from the scheduler for store assignment.
            scheduler_request_ids: Request IDs this build belongs to (dedup).
            options: The option set of the client that asked for the build.
            building: The queue's set of builds that a worker runs; :attr:`worker` keeps this build's membership.
            start_sender: Starts each subscription's sender, as :meth:`TaskGroup.start_soon` does; False when it waits
                for the queue's task group.
            spill_dir: Where a large log goes to a file (:class:`LiveLog`); ``None`` is the system's temporary directory.
        """
        self.build_id = build_id
        self.request = request
        self.options = options
        """The option set that the connection of this build must carry.

        A build runs after the request of the client returned, so the client
        is not on the stack any more. The queue keeps the set instead.

        **A build is shared between the clients that ask for it, and each one
        has its own options.** The first client to ask decides, as the first
        of two Nix clients holds the output lock and builds with its own set.
        A later holder enforces its own timeouts on its wait:
        :meth:`BuildDerivationGoal._wait_within_my_limits`. Issue nixidae/nixidae#231.
        """
        self.answer = answer
        self.expected_duration = expected_duration
        self.service: StoreService | None = None
        """What the build builds for: a recursive-nix build's nested builds go through it. The first client to ask
        decides, as for :attr:`options`; ``None`` serves no recursive build."""
        self.memory_model: MemoryModel | None = None
        """The derivation's peak memory as a function of its cores, from its history and its kills."""
        self.cores_used: float | None = None
        """The cores the derivation's history kept busy, which a build pod requests."""
        self.killed_at_bytes: int | None = None
        """The most memory this build held when its machine or its pod ended it for memory: a pod for it is larger."""
        self.had_company = False
        """Another build ran on the store of the current attempt while it ran."""
        self.room_wanted_since: float | None = None
        """When the memory of a store last ended the build, and it began to wait for more; ``None``: it does not."""
        self.outgrew = False
        """The last kill for memory: twice what the build held is more than the machine ever had for builds."""
        self.leaves_machine = False
        """The same with no other build beside it, or :data:`MAX_SQUEEZES` kills: more waiting does not help."""
        self.blocked_by: dict[StoreId, Blocked] = {}
        """In the last pass, what kept each blocked builder from this build, which it could do else."""
        self.no_candidate_since: float | None = None
        """The first of the passes in a row in which no builder could take the build, as :func:`time.monotonic`;
        ``None``: one was only full, or a pool may rent a machine for it (docs/design/liveness.md, part H)."""
        self.last_resort_from: float | None = None
        """When build pods that are the last resort may take the build: :data:`~pynixd.blocked.ROOM_WAIT` after the
        first of the passes in a row in which each regular builder was blocked. ``None``: one was not."""
        self.squeezes = 0
        """The attempts that ended because others took the memory of the machine."""
        self.kills_in_company = 0
        """The attempts that the memory of a store ended while other builds ran there."""
        self.left_for_memory: set[StoreId] = set()
        """The stores that this build was taken from because it got nowhere there. It leaves each one once."""
        self.pod_unplaced = False
        """No node took a pod of this build at its history's size: the next pod asks for the template's."""
        self.expected_peak_bytes: int | None = None
        """The peak memory reserved on the chosen store, at the cores placement gave the build there."""
        self.external_systems: frozenset[str] = frozenset()
        """The systems an external builder of the local store takes under the client's settings."""
        self.enqueued_at = time.monotonic()
        self._waited = 0.0
        self._waits_since: float | None = None
        """Since when it waits for a machine of its pool; ``None`` while it does not (:meth:`waited`)."""
        self.started_at: float | None = None
        self.observation: BuildObservation | None = None
        """What this build cost, by phase, filled while :meth:`Executor.run` runs."""
        self.transfer_seconds: dict[StoreId, float | None] = {}
        """Each remote store's expected delegation seconds, ``None`` where unmeasured."""
        self.input_closure: dict[StorePath, int] | None = None
        """The closure of the inputs in the local store, with NAR sizes, once an estimate read it.

        Kept for the build: a read for each use took 40 % of the GIL in a storm of small builds.
        """
        self.absent_inputs: dict[StorePath, DeferredPath] = {}
        """Deferred inputs: paths of the input closure the local store does not hold, with a substituter's narinfo.

        The goals named them without importing them, since the local store cannot build this derivation. Staging
        imports into the local store only those the target needs from it (``docs/design/deferred-inputs.md``).
        """
        self.wants_here = True
        """Whether a goal needs the outputs in the local store: a goal that is no deferrable input goal asked for
        the build. Read when a remote build ends; ``False`` leaves the outputs on the builder, in
        :attr:`held_outputs` (``docs/design/deferred-outputs.md``)."""
        self.held_outputs: dict[StorePath, DeferredPath] = {}
        """The outputs a remote build left on its builder, and each path of their closure the local store lacks,
        with the builder's info: :attr:`DeferredPath.held_by` names it."""
        self.sent_on: dict[StorePath, ValidPathInfo] = {}
        """The inputs that went straight from the builder that made them to this build's builder, with the info of the
        first one. One that comes here with the outputs gets pynixd's signature then."""
        self._sender: anyio.CancelScope | None = None
        """The worker that has only outputs left to pull (:attr:`only_sends`)."""
        self.wanted_with: dict[RequestId, SetOptionsRequest | None] = {}
        """What each goal request would build this with, were it the first to ask."""
        self.goes_on_for: frozenset[RequestId] = frozenset()
        """The holders that build it again: a time limit of the first client ended it, and theirs would not have
        (:func:`~pynixd.limits.outlasts`)."""
        self.lost_inputs: frozenset[StorePath] = frozenset()
        """The inputs that a builder held for this build and that went with it: the goals build them again
        (``docs/design/end-notice.md``)."""
        self.substitutes_pending: dict[StoreId, int] = {}
        """The stores whose price counted inputs of unknown substitutability as sent, with :meth:`Substitutes.generation` then."""
        self.unanswered: set[StoreId] = set()
        """The stores that did not say in time which inputs they hold: their price leaves the inputs out."""
        self.inputs_measured: set[StoreId] = set()
        """The remote stores this build's identity has sent inputs to before."""
        self.estimates: dict[StoreId, StoreEstimate] = {}
        """What this build is expected to cost on each store, by phase."""
        self.builders: frozenset[StoreId] | None = None
        """The stores that the client's ``builders`` or a rule names, the only remote stores this build may use besides
        machines of :attr:`pools`; ``None`` is pynixd's own.

        This one, :attr:`pools` and :attr:`not_here` are what the requests in :attr:`wishes` agree on.
        """
        self.pools: tuple[str, ...] = ()
        """The provisioning pools the client's ``builders`` names: their builders take this build, and lack of one
        launches one, whatever the pool's :attr:`mandatory_features`."""
        self.not_here = False
        """Whether the local store may never take this build."""
        self.rule: str | None = None
        """The rule that named :attr:`pools` or :attr:`builders`: a file of the host, or a client's option."""
        self.left_unvouched: frozenset[StorePath] = frozenset()
        """Outputs that an older build made, and for which pynixd does not answer. This store or a builder can still have them, so
        each one stays here until this build has made it again."""
        self.limits: Mapping[Limit, SetLimit] = {}
        """What rules put into :attr:`options`, to name the rule when the build ends at a limit."""
        self.share: bool | None = None
        """Whether the machine takes other builds beside this one, for a build that a client's rule sends to a pool.
        ``None`` without a rule. One request that says no is enough."""
        self.placed_share: bool | None = None
        """:attr:`share` when it started: a client that joins later changes nothing on the machine."""
        self.guest_on: frozenset[StoreId] = frozenset()
        """The machines that take it now although it lacks a feature their pool requires (:mod:`~pynixd.sharing`)."""
        self.no_guest_room_on: frozenset[StoreId] = frozenset()
        """The machines that would be in :attr:`guest_on`, and are full. For the reason in the trace only."""
        self.guest = False
        """Whether it started on one of :attr:`guest_on`: it does not keep the machine."""
        self.wishes: dict[RequestId | None, Reach] = {}
        """Where each request that holds the build lets it run, the oldest first. ``None`` is every request that is no
        goal's (:attr:`standalone`), together: the wish of one that has left counts until the last of them leaves."""
        self._leaves_after: dict[RequestId, float] = {}
        """The seconds of :meth:`waited` after which a request with a :attr:`Reach.timeout` leaves."""
        self.notices: list[str] = []
        """Lines for the clients of this build, which the next scheduling pass sends."""
        self._told_rests: set[str] = set()
        """The lines of the wishes that rest now, for :attr:`notices`."""
        self.nested_in: set[BuildId] = set()
        """The running builds whose recursive Nix asked for this one (nixidae/nixidae#1576)."""
        self.depth = 0
        """How deep in recursive Nix: 0 for a client's build, one more than the deepest build it is nested in."""
        self.told_wait: str | None = None
        """What the clients last read of why this build waits; :meth:`tell_wait` repeats nothing."""
        self.told_machine: tuple[str, str] | None = None
        """The pool, and what of its machines, when :attr:`told_wait` is about a machine that a pool starts."""
        self.told_refusals: set[tuple[str, str]] = set()
        """Each :attr:`told_machine` since the clients last read of a machine that boots, or of something else."""
        self.last_traced: tuple[tuple[object, ...], float] | None = None
        """The key of the last decision traced for this build, and when."""
        self.last_output_at: float | None = None
        """When the upstream daemon last sent this build anything. A holder
        that is not the owner reads it for its own ``max-silent-time``."""
        self.finished_at: float | None = None
        self.slot_of: StorePath | None = None
        """The derivation of a running build that waits for this one, and whose slot it may use."""
        self.lane_since: float | None = None
        """When the running attempt took a slot of the lane for small builds; ``None``: it has a normal slot
        (:mod:`~pynixd.small_lane`)."""
        self.retries = 0
        self.trace: BuildTrace = NO_TRACE
        """What happens to the build, as trace spans; :attr:`BuildQueue.tracing` makes it."""
        self.cores_cap: int | None = None
        """The most cores this attempt may use, as placement chose them (nixidae/nixidae#1558). ``None`` leaves the
        cores to the client's options and the store."""
        self.cores_ceiling: int | None = None
        """Fewer cores than the last attempt that the OOM killer ended. No later placement gives more."""
        self.store_failures: dict[StoreId, int] = {}
        self.store_errors: dict[StoreId, str] = {}
        """The last failure of each store, which the final error names."""
        self.machine_faults: set[StoreId] = set()
        """The builders that answered this build with a fault of their machine. Such a builder that leaves is no
        builder that may come for it: :meth:`ComingBuilders.coming <pynixd.coming_builders.ComingBuilders.coming>`.
        One that lost its link is not here; the build waits for it to come back."""
        self.refused_by: set[StoreId] = set()
        """The stores that refused this build before it ran, such as a build pod with no network."""
        self.unreachable_since: dict[StoreId, float] = {}
        """When each store that no attempt of this build could connect to became unreachable, as
        :func:`time.monotonic`. A store this build reached again since is absent."""
        self._building = building
        self._worker_gone = anyio.Event()
        self._worker: anyio.CancelScope | None = None
        """The scope of the worker that runs this build, from assignment until it ends.

        :meth:`Scheduler._spawn_worker` makes it before the worker starts, so a
        pass that runs first counts the build as building. A cancel before the
        worker enters the scope cancels it on entry."""

        self.from_goal_path: bool = False

        # The store that was assigned to execute this build, set when
        # Executor.run begins.
        self.assigned_store_id: StoreId | None = None

        # BuildRequest(s) this build belongs to.
        # Multiple requests can share a single build (dedup).
        # Empty set for standalone build_derivation() calls.
        self.scheduler_request_ids: set[RequestId] = scheduler_request_ids or set()

        self._log = LiveLog(spill_dir)
        """Every message of the build, serialized. Each subscription's sender reads it from its own offset, and a
        late one starts at 0. Closed once the build has answered and no subscription is left."""
        self._log_grew = anyio.Event()
        """Set, and replaced, on each append: the senders that reached the end wait on it."""
        self._senders: dict[ClientConn, _Sender] = {}
        self._start_sender = start_sender

        # Client connections subscribed to this build's stderr stream.
        self.subscribers: list[ClientConn] = []
        self._subscriber_refs: dict[ClientConn, int] = {}
        self._waiting_acts: dict[ClientConn, int] = {}
        """The BUILD_WAITING activity open for each client that joined a build
        somebody else asked for. Per client, because the client that asked for
        the build reads no such activity. Issue #25."""
        self.askers: set[ClientConn] = set()
        """The clients whose request made this build. Each reads no BUILD_WAITING.

        :meth:`BuildQueue.enqueue` fills it under its lock, before the scheduler can
        start the build. An asker subscribes after :meth:`enqueue` returns, and a
        local build can start in that gap, so :attr:`started_at` alone would name the
        asker a stranger. Nix writes no ``waiting for lock`` there:
        ``cli-characterisation``, ``gc-concurrent.sh:19``. nixidae/nixidae#1233."""

        # The goal requests that hold this build. `BuildQueue.release_request`
        # ends the build when the last one lets go. A request holds once,
        # whatever number of its goals reach the derivation. Issue #91.
        self.holders: set[RequestId] = set()
        self.standalone = 0
        """Requests outside the goal system that want this build: op 36, or pynixd itself.

        :meth:`BuildQueue.release_standalone` gives one back, and until then no goal request that lets go ends the
        build. In Nix two daemons never kill each other's build (``derivation-building-goal.cc:421``).
        nixidae/nixidae#1012."""

        self._sub_lock = anyio.Lock()

    @property
    def worker(self) -> anyio.CancelScope | None:
        return self._worker

    @worker.setter
    def worker(self, scope: anyio.CancelScope | None) -> None:
        self._worker = scope
        self._keep_time()
        if scope is None:
            self._worker_gone.set()
        elif self._worker_gone.is_set():
            self._worker_gone = anyio.Event()
        if self._building is None:
            return
        if scope is None:
            self._building.discard(self)
        else:
            self._building.add(self)

    def _keep_time(self) -> None:
        """Start or stop the clock of :meth:`waited`, after a change of :attr:`worker` or :attr:`only_rented`."""
        now = time.monotonic()
        if self.only_rented and self._worker is None:
            if self._waits_since is None:
                self._waits_since = now
        elif self._waits_since is not None:
            self._waited += now - self._waits_since
            self._waits_since = None

    def waited(self, now: float) -> float:
        """The seconds this build waited for a machine that only its pool gives, every wait together; *now* is
        :func:`time.monotonic`. Not the time in which it may run elsewhere: another client's wish, and no wait for a
        machine."""
        return self._waited + (0.0 if self._waits_since is None else now - self._waits_since)

    @property
    def only_rented(self) -> bool:
        """Whether only a machine that one of :attr:`pools` starts may take this build."""
        return self.not_here and bool(self.pools)

    def place_words(self) -> str:
        """Where this build may run, for a client."""
        return place_words(self.builders, self.pools, not_here=self.not_here)

    @property
    def sample_name(self) -> str:
        """What a sample of its store calls this build: :attr:`ActiveBuild.derivation
        <pynixd_store.active_builds.ActiveBuild.derivation>`."""
        return self.request.drv_path.name

    @property
    def is_building(self) -> bool:
        """Whether a worker runs this build, or is about to."""
        return self.worker is not None

    @property
    def is_unseen(self) -> bool:
        """Whether the history gave neither a time nor a peak: nothing says what the build needs."""
        return self.expected_duration is None and self.memory_model is None

    def note_that_it_only_sends(self) -> None:
        """The build of this worker succeeded, and only its outputs are still on their way."""
        self._sender = self.worker

    @property
    def only_sends(self) -> bool:
        """Whether the worker that runs this build now has only its outputs left to pull."""
        return self.worker is not None and self._sender is self.worker

    async def until_worker_gone(self) -> None:
        """Return once the worker that runs this build now has ended, or a retry has taken the build from it."""
        if self._worker is not None:
            await self._worker_gone.wait()

    def cancel_worker(self) -> None:
        if self.worker is not None:
            self.worker.cancel()

    def worker_ended(self, scope: anyio.CancelScope) -> None:
        """The worker of *scope* is gone. A retry may already run a newer one."""
        if self.worker is scope:
            self.worker = None

    @property
    def asked_from_this_machine(self) -> bool:
        """Whether a client on this machine asked for the build, or waits for it."""
        return any(client.on_this_machine for client in (*self.askers, *self._subscriber_refs))

    @property
    def is_done(self) -> bool:
        """Whether the build answer has been resolved (success or failure)."""
        return self.answer.done()

    @property
    def is_pending(self) -> bool:
        """Whether the build is queued but not yet assigned or running."""
        return not self.is_building and not self.is_done

    def patience(self, now: float) -> dict[RequestId, float]:
        """The seconds that each request with a :attr:`Reach.timeout` still waits for a machine."""
        waited = self.waited(now)
        return {request_id: end - waited for request_id, end in self._leaves_after.items()}

    def forget_patience(self, request_id: RequestId) -> None:
        self._leaves_after.pop(request_id, None)

    def is_blacklisted(self, store_id: StoreId) -> bool:
        """Check if a specific store has exceeded the retry limit for this build."""
        return self.store_failures.get(store_id, 0) >= MAX_STORE_RETRIES

    def wish(self, request_id: RequestId | None, reach: Reach) -> None:
        """*request_id* wants the build within *reach*. Of the requests that are no goal's, one that lets the build run
        here counts before one that does not."""
        if request_id is not None or None not in self.wishes or self.wishes[None].not_here:
            self.wishes[request_id] = reach
            if request_id is not None and reach.timeout is not None:
                self._leaves_after.setdefault(request_id, self.waited(time.monotonic()) + reach.timeout)

    def settle(self, given_up: AbstractSet[RequestId] = frozenset()) -> bool:
        """Take what the requests agree on now (:func:`~pynixd.reach.agreed`); those in *given_up* count only alone.

        Answers whether that changed where the build may run, or beside what."""
        wishes = [reach for holder, reach in self.wishes.items() if holder not in given_up] or list(
            self.wishes.values()
        )
        if not wishes:
            return False
        reach = agreed(wishes)
        resting = {
            _rests(wish, reach): wish.source
            for wish in wishes
            if (wish.not_here and not reach.not_here) or (wish.rule is not None and not wish.allows_as(reach))
        }
        rests = set(resting)
        if new := rests - self._told_rests:
            for line in new:
                metrics.ROUTES.labels(result="rests", source=resting[line]).inc()
            log.info("route_rests", build_id=self.build_id)
            self.notices.extend(sorted(new))
        # A wish that rests no more takes its line back, unless a pass has sent it already.
        self.notices = [line for line in self.notices if line not in self._told_rests - rests]
        self._told_rests = rests
        before = (self.builders, self.pools, self.not_here, self.share)
        self.builders, self.pools, self.not_here = reach.builders, reach.pools, reach.not_here
        self.rule = reach.rule
        self._keep_time()
        refuses = reach.not_here and any(wish.share is False for wish in wishes)
        self.share = False if refuses else reach.share
        return before != (self.builders, self.pools, self.not_here, self.share)

    @property
    def worth_a_launch(self) -> bool:
        """Whether a pool may start one more machine for the build: it gave up on fewer than
        :data:`COMING_BUILDER_WAITS` machines of a pool, for any reason. A machine that its provider takes back closes its
        link, which is one failure and gives up nothing."""
        gave_up = sum(
            store_id.startswith(PROVISIONED_PREFIX) and self.is_blacklisted(store_id)
            for store_id in self.store_failures
        )
        return gave_up < COMING_BUILDER_WAITS

    def reset_for_retry(self, failed_store_id: StoreId, reason: str, *, elsewhere: bool = False) -> None:
        """Reset state for retry on next scheduling pass.

        Called after a build or infrastructure failure. The build will
        be re-scheduled to a different store if available, or the same
        store if it hasn't exceeded the per-backend retry limit.

        *elsewhere* takes the store out for this build at once. Placement
        only orders an untried store first, so a store that the ranking
        drops leaves the failed ones: easykubenix's fixed-output test went to
        three sg1 nodes three times each, 17,536 s, before the local store
        built it. nixidae/nixidae#1102.
        """
        self.retries += 1
        self.started_at = None
        self.worker = None
        self.trace.attempt_ended(Ending.RETRIED, reason)

        failures = self.store_failures.get(failed_store_id, 0) + 1
        self.store_failures[failed_store_id] = max(failures, MAX_STORE_RETRIES) if elsewhere else failures
        self.store_errors[failed_store_id] = reason
        self.unreachable_since.pop(failed_store_id, None)

    @property
    def worth_a_wait(self) -> bool:
        """Whether the build may wait for a builder that is not here: a builder failed it, and
        :data:`COMING_BUILDER_WAITS` stores failed or refused it, and then it may not. Refusals and the local store say
        nothing about a builder: just after a start, they can be all there is."""
        builders = self.machine_faults - {LOCAL_STORE_ID}
        return not builders or len(self.machine_faults | self.refused_by) < COMING_BUILDER_WAITS

    def forget_the_blocked(self) -> None:
        """No builder of this process counts now: the build goes to a hand-off. One that comes back waits anew."""
        self.blocked_by = {}
        self.no_candidate_since = self.last_resort_from = None

    def give_up_on(self, store_id: StoreId, reason: str) -> None:
        """Count *store_id* as failed for good for this build, which waited for it too long; *reason* says so."""
        self.store_failures[store_id] = MAX_STORE_RETRIES
        last = self.store_errors.get(store_id)
        self.store_errors[store_id] = reason if last is None else f"{reason}: {last}"

    def wait_for_unreachable(self, store_id: StoreId, reason: str, limit: float) -> float | None:
        """Queue the build again after no connection to *store_id* succeeded, without counting an attempt there.

        Answers the seconds the build has waited for the store, or ``None`` when it has waited *limit* seconds
        already: then it counts the store as failed for good, as :meth:`reset_for_retry` with *elsewhere* does.
        """
        now = time.monotonic()
        waited = now - self.unreachable_since.setdefault(store_id, now)
        if waited >= limit:
            self.reset_for_retry(store_id, reason, elsewhere=True)
            return None
        self.retries += 1
        self.started_at = None
        self.worker = None
        self.trace.attempt_ended(Ending.RETRIED, reason)
        self.store_errors[store_id] = reason
        return waited

    def reset_for_fewer_cores(self, cores: int) -> None:
        """Queue the build again, at most on *cores* cores. The store did nothing wrong, so it counts no failure."""
        self.retries += 1
        self.started_at = None
        self.worker = None
        self.cores_cap = self.cores_ceiling = cores
        self.trace.attempt_ended(Ending.RETRIED, f"again on at most {cores} cores")

    def reset_for_disruption(self) -> None:
        """Queue the build again after Kubernetes took its pod for another pod, its pod was too small, or no node took
        one. No store failed, so it counts none."""
        self.retries += 1
        self.started_at = None
        self.worker = None

    def may_wait_for_room(self) -> bool:
        """Whether the build may be squeezed out of a store's memory once more: no build is killed for ever."""
        return self.squeezes < MAX_SQUEEZES

    def was_killed_for_room(self, held_bytes: int) -> None:
        self.was_killed_at(held_bytes)
        self.room_wanted_since = time.monotonic()

    def reset_for_room(self) -> None:
        """Queue the build again after others took the memory it needed: builds beside it, or the machine's other work.
        That says nothing about the build or the store, so neither failed."""
        self.retries += 1
        self.squeezes += 1
        if self.had_company:
            self.kills_in_company += 1
        self.started_at = None
        self.worker = None
        self.trace.attempt_ended(Ending.RETRIED, "again with more memory")

    def reset_for_more_memory(self, store_id: StoreId, could_hold_bytes: int) -> None:
        """Queue the build again after it got nowhere on *store_id*, where builds could hold *could_hold_bytes*: for a store
        with more. Neither failed."""
        self.retries += 1
        self.left_for_memory.add(store_id)
        self.was_killed_for_room(could_hold_bytes)
        # Left from an earlier kill, this lets any store take it that runs nothing, also the one it leaves.
        self.outgrew = False
        self.started_at = None
        self.worker = None
        self.trace.attempt_ended(Ending.RETRIED, "again with more memory: it got nowhere")

    @property
    def needs_room_bytes(self) -> int | None:
        """The free memory a store needs to take this build after a kill, with no other build there."""
        if self.room_wanted_since is None:
            return None
        return most_growth(self.killed_at_bytes or 0, terms_of(self.request).memory)

    @property
    def needs_room_beside_others(self) -> int | None:
        """The same with other builds there, which grow too: twice as much again after each kill beside them."""
        needs = self.needs_room_bytes
        return None if needs is None else self.beside_others(needs)

    def beside_others(self, needs_bytes: int) -> int:
        return needs_bytes << max(0, self.kills_in_company - 1)

    def waits_for_room(self, now: float) -> bool:
        """Whether it is queued for a store with more memory. After :data:`~pynixd.blocked.ROOM_WAIT` any store may take it."""
        return self.is_pending and self.room_wanted_since is not None and now < self.room_wanted_since + ROOM_WAIT

    def was_killed_at(self, held_bytes: int) -> None:
        if held_bytes > 0:
            self.killed_at_bytes = max(self.killed_at_bytes or 0, held_bytes)

    @property
    def wait_time(self) -> float | None:
        """Seconds between enqueue and build start."""
        if self.started_at is None:
            return None
        return self.started_at - self.enqueued_at

    @property
    def build_time(self) -> float | None:
        """Seconds between build start and finish."""
        if self.started_at is None or self.finished_at is None:
            return None
        return self.finished_at - self.started_at

    @property
    def total_time(self) -> float | None:
        """Total seconds between enqueue and finish."""
        if self.finished_at is None:
            return None
        return self.finished_at - self.enqueued_at

    @property
    def description(self) -> str:
        """The derivation's name, the one field every derivation has; ``pname`` and ``version`` are a nixpkgs convention.

        nixidae/nixidae#759 saw most builds logged as ``unknown-unknown``. A derivation with structured attributes
        has no ``name`` in its environment, so its store path gives it.
        """
        return self.request.derivation.env.get("name") or self.request.drv_path.base_name().removesuffix(".drv")

    # ── Log pub/sub methods ───────────────────────────────────────────

    async def post_log(self, msg: LogMessage) -> None:
        """Add a message to the log; each subscription's sender takes it from there.

        It never waits for a client. A read of a builder's stream that waited for the slowest client would let one
        client that stops reading stall the build for every other client.
        """
        writer = wire.BytesWriter("build_log")
        await msg.to_writer(WriteContext(writer=writer, version=wire.PROTOCOL_VERSION))
        self.post_log_bytes(writer.get_bytes())

    def post_log_bytes(self, raw: bytes) -> None:
        """Add whole serialized messages to the log. Serialized apart first, so a sender never reads half of one."""
        if not raw:
            return
        if self._log.closed:
            # Answered, and nobody subscribed: no client reads it, and the store's log file has the build's lines.
            log.debug("build_log_after_close", build_id=self.build_id, bytes=len(raw))
            return
        self._log.append(raw)
        self._log_grew.set()
        self._log_grew = anyio.Event()

    def log_bytes(self) -> bytes:
        """The whole log so far, as a subscription that starts now receives it."""
        return b"" if self._log.closed else self._log.get_bytes()

    async def _send_log(self, client: ClientConn, sender: _Sender) -> None:
        """Send *client* the log from its offset, as fast as it reads, until it unsubscribes or its send fails."""
        sender.deferred = False
        failed = False
        with sender.scope:
            while not self._log.closed:
                if sender.offset < self._log.size:
                    piece = self._log.piece(sender.offset)
                    if await self._send_raw_safe(client, piece) is not None:
                        failed = True
                        break
                    sender.offset += len(piece)
                    sender.moved()
                else:
                    await self._log_grew.wait()
        sender.gone = True
        sender.moved()
        if failed:
            log.debug("subscriber_send_failed", build_id=self.build_id)
            await self._drop_subscriber(client)

    async def log_sent(self, client: ClientConn) -> None:
        """Wait until *client* has received the log as far as it is now.

        Call it before the client's answer goes out: ``TunnelLogger::stopWork`` (``daemon.cc:129``) writes
        ``STDERR_LAST`` and the answer follows, and a message after that is read as part of the client's next
        operation (``worker-protocol-connection.cc:100``). Returns at once for a client whose send failed, and for
        one whose sender waits for the queue's task group, which a build cancelled while the stores open meets.
        """
        end = self._log.size
        sender = self._senders.get(client)
        while sender is not None and not sender.gone and not sender.deferred and sender.offset < end:
            await sender.wait_moved()

    async def _send_raw_safe(self, sub: ClientConn, raw: bytes) -> ClientConn | None:
        """Send raw bytes to a subscriber, removing it on failure.

        A write to a transport that is already closed raises
        :exc:`RuntimeError`, and not :exc:`OSError`. uvloop says "unable to perform
        operation on <UnixTransport closed=True reading=False ...>; the
        handler is closed". :exc:`BrokenPipeError` and :exc:`ConnectionResetError` come
        from a peer that goes away during the write, and this is the other
        case: the write starts after the loop dropped the transport.

        A build of pynixd outlives the request that asked for it, so this is
        the ordinary end of a build whose client left. ``ca:new-build-cmd``
        measured it: ``slow`` of the ``cancelled-builds`` fixture sleeps 10 s, the
        test kills the daemon while it runs, and the exception left
        :meth:`Executor.run` through its own error path. Nothing
        retrieves the exception of that task, so asyncio reported it as one
        that was never retrieved and no client learned anything. Issue nixidae/nixidae#235.
        """
        try:
            await sub.send_raw(raw)
        except (OSError, RuntimeError):
            return sub
        else:
            return None

    async def post_log_and_fanout(self, msg: LogMessage) -> None:
        """:meth:`post_log`: the senders fan the message out."""
        await self.post_log(msg)

    async def send_notices(self) -> None:
        notices, self.notices = self.notices, []
        for text in notices:
            await self.post_log_and_fanout(LogNext(text=f"pynixd: {text}\n"))

    async def tell_wait(self, reason: str, machine: tuple[str, str] | None = None) -> None:
        """Tell the clients why the build waits, once for each reason; a pass runs every few seconds. *machine* is
        :attr:`told_machine`."""
        if reason != self.told_wait:
            self.told_wait = reason
            self.told_machine = machine
            await self.post_log_and_fanout(LogNext(text=f"pynixd: {reason}\n"))

    async def tell_placed(self, store_id: StoreId, pool: str | None) -> None:
        """Tell the clients that read of a machine what takes the build now: a machine of *pool*, or another store. A
        build that comes back to the queue reads each reason again."""
        if self.told_machine is None:
            return
        self.told_wait = self.told_machine = None
        taker = f"store '{store_id}'" if pool is None else f"a machine of pool '{pool}'"
        await self.post_log_and_fanout(LogNext(text=f"pynixd: {taker} takes the build now\n"))

    async def add_subscriber(self, client: ClientConn) -> None:
        """Register a client to receive this build's logs.

        Its sender starts at offset 0, so it replays the log so far, then sends each new message. A send that
        fails ends the subscription. A build that has answered replays nothing once its log is closed, as Nix
        shows nothing for outputs that are valid; ``nix log`` reads the store's log file.

        **One client subscribes many times to one build, and the replay runs
        once.** A build is shared: a client asks for it as a root goal, and it
        asks for it again as the input derivation of another goal. The count
        in :attr:`_subscriber_refs` stopped the fan-out of a new line to that client
        twice, and it did not stop the replay. Each further subscription sent
        the whole log again, so the client printed the error of one build two
        or three times. ``build.sh:167`` of the functional suite counts the
        ``error:`` lines. Issue nixidae/nixidae#235.

        NIX-DEVIATION (#27): ``DerivationBuildingGoal`` at
        ``derivation-building-goal.cc:421-426`` opens an ``actBuildWaiting`` and
        polls ``outputLocks.lockPaths`` until the other builder is done. It
        gives the message and nothing else, because that builder is another
        process and Nix has no channel to it. pynixd dedupes rather than
        locks, so both builds are in one process and one log, and the second
        client reads the first builder's whole output. The difference is worth
        its cost because a user who waits on a build wants to see it, and the
        cost is nothing on the wire that a client does not already handle: it
        is the same ``STDERR_NEXT`` stream, and the activity below is the same
        type and level Nix sends. To reverse the decision, measure a run where
        the replay confuses the reader about which build wrote a line -- the
        one measured risk, ``build.sh:167`` counting ``error:`` twice, is what
        :attr:`_subscriber_refs` above already answers.

        This is not a ``NIX-DEFECT (#23)``. Nix is not wrong here. Its
        process model denies it the other builder's log; it did not decide
        against carrying it.
        """
        async with self._sub_lock:
            if client in self._subscriber_refs:
                self._subscriber_refs[client] += 1
                return
            if client not in self.askers and self._waits_for_somebody_elses_build():
                await self._say_it_is_waiting(client)
            self.subscribers.append(client)
            self._subscriber_refs[client] = 1
            if self._log.closed:
                return
            if self._log.size:
                # One line for each replay, so a run can count them.
                log.debug("build_log_replayed", build_id=self.build_id, bytes=self._log.size)
            if self._start_sender is None:
                raise RuntimeError("this build has no task group to send its log in")
            sender = self._senders[client] = _Sender()
            sender.deferred = not self._start_sender(self._send_log, client, sender)

    def _waits_for_somebody_elses_build(self) -> bool:
        """Whether a client subscribing now joins a build it did not ask for.

        Another subscriber is the common case. :attr:`started_at` covers the one
        where the client that asked for the build has gone: the build is still
        running and this client still did not start it.
        """
        return bool(self.subscribers) or self.started_at is not None

    def _what_it_is_waiting_on(self) -> str:
        """The paths Nix would name, in the order Nix names them.

        ``derivation-building-goal.cc:409-418`` locks an output path where it
        knows one, and ``<drv>.<outputName>`` where it does not -- a floating
        content-addressed output has no path until it is built. Then
        ``:421-426`` writes ``waiting for lock on`` and that list.

        Same rule here, and the paths cost nothing: :attr:`request.derivation` is
        already in hand, so this is not the :attr:`drv_path`-only message that issue
        #25 expected to be necessary.
        """
        outputs = self.request.derivation.output_paths()
        named = sorted(
            str(path) if path != StorePath("") else f"{self.request.drv_path}.{name}" for name, path in outputs.items()
        )
        # A derivation with no outputs at all reaches no lock file in Nix
        # either, so there is nothing to copy. The drv path is what pynixd
        # deduped on, which is the true answer to "waiting on what".
        return ", ".join(f"'{one}'" for one in named or [str(self.request.drv_path)])

    async def _say_it_is_waiting(self, client: ClientConn) -> None:
        """Open a BUILD_WAITING activity for one client. :meth:`remove_subscriber` closes it.

        Not through :meth:`post_log`: that writes to the shared log, which every
        later subscriber replays. This activity belongs to one client, and the
        client that asked for the build must not read it.
        """
        act_id = next_activity_id()
        message = LogStartActivity(
            act_id=act_id,
            level=Verbosity.WARN,
            type=ActivityType.BUILD_WAITING,
            text=f"waiting for lock on {self._what_it_is_waiting_on()}",
        )
        if await self._post_one(client, message):
            self._waiting_acts[client] = act_id

    async def _post_one(self, client: ClientConn, msg: LogMessage) -> bool:
        """Write *msg* without a wait: the queue's lock is held here. False when the client is gone."""
        writer = wire.BytesWriter()
        await msg.to_writer(WriteContext(writer=writer, version=wire.PROTOCOL_VERSION))
        try:
            client.post(writer.get_bytes())
        except (OSError, RuntimeError):
            return False
        return True

    async def remove_subscriber(self, client: ClientConn) -> bool:
        """Remove one subscription reference for a client. The last one closes the client's BUILD_WAITING activity.

        Not the end of the build closes it: that would write to every client that joined before the others get
        their answer. Returns True when a reference was removed.
        """
        async with self._sub_lock:
            count = self._subscriber_refs.get(client)
            if count is None:
                return False
            if count > 1:
                self._subscriber_refs[client] = count - 1
                return True
            act_id = self._waiting_acts.get(client)
            self._forget_locked(client)
            if act_id is not None:
                await self._post_one(client, LogStopActivity(act_id=act_id))
            return True

    async def _drop_subscriber(self, client: ClientConn) -> None:
        """End every subscription of a client whose send failed."""
        async with self._sub_lock:
            if client in self._subscriber_refs:
                self._forget_locked(client)

    def _forget_locked(self, client: ClientConn) -> None:
        del self._subscriber_refs[client]
        self._waiting_acts.pop(client, None)
        self.subscribers.remove(client)
        if (sender := self._senders.pop(client, None)) is not None:
            sender.scope.cancel()
        self.close_log_if_unread()

    def close_log_if_unread(self) -> None:
        """Free the log of a build that has answered once no subscription is left to send it."""
        if self.is_done and not self._subscriber_refs and not self._log.closed:
            log.debug("build_log_closed", build_id=self.build_id, bytes=self._log.size)
            self._log.close()
            self._log_grew.set()


class _Sender:
    """Where one subscription's sender is in the log."""

    def __init__(self) -> None:
        self.offset = 0
        self.gone = False
        self.deferred = False
        self.scope = anyio.CancelScope()
        self._moved = anyio.Event()

    def moved(self) -> None:
        self._moved.set()
        self._moved = anyio.Event()

    async def wait_moved(self) -> None:
        await self._moved.wait()


def _rests(wish: Reach, reach: Reach) -> str:
    """What a client reads when its *wish* does not count, and another client's *reach* does."""
    if wish.only_rented and not reach.not_here:
        return f"another client wants this build too, and not only on {wish.words()}: it may run here"
    return f"another client wants this build too, on {reach.words()}: that counts, and not {wish.words()}"


def _the_order_nix_takes(build: QueuedBuild) -> tuple[int, str, str, int]:
    """The sort key of :meth:`get_pending`: the deepest nested build first, then the name of the derivation, then the
    path. A build an outer one waits on goes first, or the outer one waits on a slot it holds itself."""
    path = str(build.request.drv_path)
    name = path.rpartition("/")[2].partition("-")[2]
    return (-build.depth, name, path, int(build.build_id))


def _dedup_key(request: BuildDerivationRequest) -> tuple[str, int]:
    """The derivation and the build mode: a CHECK or REPAIR never joins a NORMAL build.

    A NORMAL build's answer says nothing about determinism, and it repairs
    nothing. Nix shares a goal only inside one worker (``worker.cc:116`` keys
    ``derivationBuildingGoals`` by path), and each client connection has its
    own worker, so one client's check never rides another's build.
    nixidae/nixidae#1012.
    """
    return (str(request.drv_path), int(request.build_mode))


_REQUEST_IDS = itertools.count(1)


def new_request_id() -> RequestId:
    """A name for something that holds builds or their outputs: a goal system, or one client's direct build.

    No two in a process are the same. Issue nixidae/nixidae#325.
    """
    return RequestId(next(_REQUEST_IDS))


class BuildQueue:
    """Global queue for build operations with deduplication."""

    def __init__(self, spill_dir: Path | None = None) -> None:
        """Initialize an empty build queue with deduplication indices."""
        self._spill_dir = spill_dir
        self._senders: SharedGroup | None = None
        self._waiting_senders: list[tuple[Callable[..., Coroutine[object, object, None]], tuple[object, ...]]] = []
        """Senders of subscriptions made before :meth:`sending`: a client can ask for a build while the stores open."""
        self._queue: list[QueuedBuild] = []
        self._by_path: dict[tuple[str, int], QueuedBuild] = {}
        """Dedup: :func:`_dedup_key` -> the build of that derivation and mode."""
        self._by_id: dict[BuildId, QueuedBuild] = {}  # For DAG lookups
        self._building: set[QueuedBuild] = set()
        """The builds a worker runs. Placement reads it once per candidate of each build: a scan of the whole queue
        there holds the event loop for about 3 s per pass at 9,000 queued builds (nixidae/nixidae#1582)."""
        self._requests: dict[RequestId, SchedulerBuildRequest] = {}
        self.next_id = 1
        self.next_request_id = 1
        self.on_new_reach: Callable[[], None] = lambda: None
        """Runs when a request that left changed where a build may run; the scheduler makes it a pass."""
        self.on_built: list[Callable[[QueuedBuild, BuildDerivationResponse], None]] = []
        """Called with each build that ran here or on a builder and succeeded, after its outputs arrived."""
        # Each goal system that met a failed build and did not set
        # `keep-going`. `complete` and `fail` write it, under this lock and
        # before `Scheduler.trigger`, which is what lets `Placer.assign`
        # read a fact rather than win a race. Issue nixidae/nixidae#325.
        self._given_up: set[RequestId] = set()
        # `max-jobs` of each live goal request, `None` for no limit. A build's
        # own `options` are its first client's, and a deduplicated request
        # brings a limit of its own. `placement.local_slot_is_full` reads
        # this. Issue #89.
        self._max_jobs: dict[RequestId, int | None] = {}
        self._keeps_going: dict[RequestId, bool] = {}
        """``keep-going`` of each live goal request; a request with no options keeps going."""
        # The builds each goal request holds, so one release finds them all.
        self._held: dict[RequestId, set[BuildId]] = {}
        self.holds = OutputHolds()
        """The outputs remote builds left on their builders, rooted until the requests that built them end."""
        self.lock: anyio.Lock = anyio.Lock()
        self.tracing: Tracing = NO_TRACING

    @contextlib.asynccontextmanager
    async def sending(self) -> AsyncIterator[None]:
        """The task group that sends each build's log to its subscribers. Leaving it stops every sender."""
        senders = SharedGroup("BuildQueue senders")
        async with senders.running():
            self._senders = senders
            waiting, self._waiting_senders = self._waiting_senders, []
            for sender, args in waiting:
                senders.spawn(sender, *args, session=NO_SESSION)
            try:
                yield
            finally:
                self._senders = None

    def _start_sender(self, sender: Callable[..., Coroutine[object, object, None]], *args: object) -> bool:
        """Start *sender* now, or once :meth:`sending` begins; True when now."""
        if self._senders is None:
            self._waiting_senders.append((sender, args))
            return False
        # A sender writes one build's log to the client its arguments name, for every request that follows it.
        self._senders.spawn(sender, *args, session=NO_SESSION)
        return True

    def counts(self) -> QueueCounts:
        """Builds by state, from a walk of the queue.

        The queue gauge and ``pynixd state`` both read this. Counting by
        increments drifted: a build that failed after its task ended counted
        as pending, and a retry took a second pending decrement, so dynhetz
        read pending -2 and more builds running than connections (#89).
        """
        pending = building = done = 0
        for build in self._queue:
            if build.is_done:
                done += 1
            elif build.is_building:
                building += 1
            elif build.is_pending:
                pending += 1
        return QueueCounts(pending=pending, building=building, done=done)

    def max_jobs_of(self, request_id: RequestId) -> int | None:
        """``max-jobs`` of a live goal request, or ``None`` when it named none."""
        return self._max_jobs.get(request_id)

    def live_wanters(self, build: QueuedBuild) -> set[RequestId]:
        """The goal requests that still want *build*."""
        return build.holders - self._given_up

    @property
    def queue(self) -> Sequence[QueuedBuild]:
        """Read-only view of the current build queue."""
        return self._queue

    @property
    def building(self) -> AbstractSet[QueuedBuild]:
        """The builds a worker runs, on any store."""
        return self._building

    @property
    def by_id(self) -> Mapping[BuildId, QueuedBuild]:
        """Read-only mapping of build_id to QueuedBuild."""
        return self._by_id

    @property
    def by_path(self) -> Mapping[tuple[str, int], QueuedBuild]:
        """Read-only mapping of (drv_path, build mode) to QueuedBuild."""
        return self._by_path

    @property
    def requests(self) -> Mapping[RequestId, SchedulerBuildRequest]:
        """Read-only mapping of request_id to SchedulerBuildRequest."""
        return self._requests

    async def create_request(
        self,
        derived_paths: set[DerivedPath],
        build_mode: BuildMode,
        client: ClientConn | None,
    ) -> tuple[RequestId, SchedulerBuildRequest]:
        """Create a SchedulerBuildRequest and return it."""
        answer: Answer[dict[DerivedPath, BuildResult]] = Answer()
        async with self.lock:
            req_id = RequestId(self.next_request_id)
            req = SchedulerBuildRequest(
                id=req_id,
                derived_paths=derived_paths,
                build_mode=build_mode,
                client=client,
                answer=answer,
            )
            self.next_request_id += 1
            self._requests[req.id] = req
            return req.id, req

    async def enqueue(
        self,
        request: BuildDerivationRequest,
        expected_duration: int | None = None,
        scheduler_request_id: RequestId | None = None,
        derived_paths_for_request: set[DerivedPath] | None = None,
        from_goal_path: bool = False,
        goal_request_id: RequestId | None = None,
        options: SetOptionsRequest | None = None,
        delegated: bool = False,
        askers: Sequence[ClientConn] = (),
        reach: Reach = ANYWHERE,
        outputs_here: bool = True,
        runs_with: SetOptionsRequest | None = None,
    ) -> tuple[BuildId, Answer[BuildDerivationResponse]]:
        """Add a build to the queue (deduplicates if already present).

        *options* are the client's, and count for its whole request. *runs_with* are those of this build, when a rule set
        limits for it (:func:`~pynixd.session_options.limited`).

        *outputs_here* is ``False`` for a deferrable input goal alone (:attr:`QueuedBuild.wants_here`): one asker
        that needs the outputs here makes the build pull them.

        *askers* are the clients of the request. They become :attr:`QueuedBuild.askers` of a new build; a
        deduplicated build keeps its own, since those clients join it.

        Returns (build_id, answer) - caller awaits the answer for the response.
        A build that waits or runs is joined; one that is done is not.

        If scheduler_request_id is set, the build is tracked as part of that
        SchedulerBuildRequest. derived_paths_for_request maps this build to
        the original DerivedPaths it satisfies.

        Deduplication uses drv_path and the build mode as the identity — a .drv
        file is immutable, so the same pair always means the same build.

        Raises:
            DelegationLoopError: *delegated* is set, and this instance runs the
                same build on a remote store. That store, or one behind it,
                asked for it, and a join would wait on itself.
        """
        if from_goal_path and goal_request_id is None:
            raise RuntimeError("a goal build needs the goal request that holds it")

        async with self.lock:
            existing = self._by_path.get(_dedup_key(request))
            if (
                delegated
                and existing is not None
                and not existing.is_done
                and existing.is_building
                and existing.assigned_store_id not in (None, LOCAL_STORE_ID)
            ):
                raise DelegationLoopError(str(request.drv_path), str(existing.assigned_store_id))
            if goal_request_id is not None:
                self._max_jobs[goal_request_id] = None if options is None else int(options.max_build_jobs)
                self._keeps_going[goal_request_id] = options is None or bool(options.keep_going)
            # Check for duplicate — dedup with queued or in-progress builds
            if existing is not None and not existing.is_done:
                log.debug("build_deduped", id=existing.build_id)
                for asker in askers:
                    if asker.traceparent:
                        existing.trace.joined(asker.traceparent)
                existing.from_goal_path = existing.from_goal_path or from_goal_path
                existing.wants_here = existing.wants_here or outputs_here
                # Under the same lock as the dedup. A hold taken after
                # `enqueue` returned could find the build cancelled between
                # the two calls, by another request that let go in that moment.
                if from_goal_path and goal_request_id is not None:
                    self._hold_locked(existing, goal_request_id)
                    existing.wanted_with.setdefault(goal_request_id, runs_with or options)
                if goal_request_id is None:
                    existing.standalone += 1
                existing.wish(goal_request_id, reach)
                existing.settle(self._given_up)
                if scheduler_request_id is not None:
                    existing.scheduler_request_ids.add(scheduler_request_id)
                    if derived_paths_for_request:
                        sched_req = self._requests.get(scheduler_request_id)
                        if sched_req is not None:
                            sched_req.add_build(
                                existing.build_id,
                                derived_paths_for_request,
                            )
                return existing.build_id, existing.answer

            # Create new build with answer
            answer: Answer[BuildDerivationResponse] = Answer()
            build_id = BuildId(self.next_id)
            scheduler_request_ids: set[RequestId] = (
                {scheduler_request_id} if scheduler_request_id is not None else set()
            )
            build = QueuedBuild(
                build_id=build_id,
                request=request,
                answer=answer,
                expected_duration=expected_duration,
                scheduler_request_ids=scheduler_request_ids,
                options=runs_with or options,
                building=self._building,
                start_sender=self._start_sender,
                spill_dir=self._spill_dir,
            )
            build.from_goal_path = from_goal_path
            build.wants_here = outputs_here
            build.wish(goal_request_id, reach)
            build.settle()
            build.askers.update(askers)
            build.trace = self.tracing.build(build, next((a.traceparent for a in askers if a.traceparent), ""))
            if from_goal_path and goal_request_id is not None:
                self._hold_locked(build, goal_request_id)
                build.wanted_with[goal_request_id] = build.options
            if goal_request_id is None:
                build.standalone += 1
            self.next_id += 1
            self._queue.append(build)
            self._by_path[_dedup_key(request)] = build
            self._by_id[build.build_id] = build

            if scheduler_request_id is not None and derived_paths_for_request:
                sched_req = self._requests.get(scheduler_request_id)
                if sched_req is not None:
                    sched_req.add_build(build.build_id, derived_paths_for_request)

            log.info(
                "build_enqueued",
                build_id=build.build_id,
                description=build.description,
                request_ids=list(scheduler_request_ids),
            )
            return build.build_id, answer

    async def subscribe(self, build_id: BuildId, client: ClientConn) -> bool:
        """Subscribe a client to a build's log stream.

        Returns True if the build was found and subscriber added.
        """
        async with self.lock:
            build = self._by_id.get(build_id)
            if build is None:
                return False
            await build.add_subscriber(client)
            return True

    async def log_sent(self, build_id: BuildId, client: ClientConn) -> None:
        """:meth:`QueuedBuild.log_sent`: before *client*'s answer for the build goes out. Not under :attr:`self.lock`, so a
        slow client holds up only itself."""
        build = self._by_id.get(build_id)
        if build is not None:
            await build.log_sent(client)

    async def unsubscribe(self, build_id: BuildId, client: ClientConn) -> bool:
        """Remove one subscription of a client. It ends no build: a subscription is only about the log."""
        async with self.lock:
            build = self._by_id.get(build_id)
            if build is None:
                return False
            return await build.remove_subscriber(client)

    async def release_standalone(self, build_id: BuildId) -> None:
        """A request without a goal, such as ``BuildDerivation``, gives back the claim that :meth:`enqueue` took."""
        async with self.lock:
            build = self._by_id.get(build_id)
            if build is not None:
                build.standalone -= 1
                if not build.standalone:
                    self._drop_wish_locked(build, None)
                self._end_unwanted_locked(build, "pynixd: build cancelled because all clients disconnected")

    async def release_build(self, build_id: BuildId, request_id: RequestId, *, only_waiting: bool = False) -> bool:
        """A goal request gives back one build before it ends, because its own time limit for the build passed.

        :attr:`_held` keeps the build: :meth:`release_request` still ends the client's subscriptions to it. False when the
        build has ended meanwhile, so its answer counts and not the limit; with *only_waiting*, also when it runs, or no
        longer waits for a pool alone.
        """
        async with self.lock:
            build = self._by_id.get(build_id)
            if build is None or build.is_done:
                return False
            if only_waiting and (build.is_building or not build.only_rented):
                return False
            build.holders.discard(request_id)
            self._drop_wish_locked(build, request_id)
            self._end_unwanted_locked(build, "pynixd: build cancelled because no goal waits for it")
            return True

    def _drop_wish_locked(self, build: QueuedBuild, request_id: RequestId | None) -> None:
        """Where *request_id* lets *build* run counts no more. With no other wish, the last one stays: a build that only
        its outer build holds goes on as it was asked."""
        if request_id is not None:
            build.forget_patience(request_id)
        if len(build.wishes) > 1:
            build.wishes.pop(request_id, None)
            if build.settle(self._given_up):
                self.on_new_reach()

    def _end_unwanted_locked(self, build: QueuedBuild, reason: str) -> None:
        """Cancel *build* unless a goal request, another request or a build that it is nested in still claims it."""
        if not (build.holders or build.standalone or build.is_done or self._parent_lives_locked(build)):
            self._cancel_locked(build, reason)

    def _parent_lives_locked(self, build: QueuedBuild) -> bool:
        """Whether a build that *build* is nested in has not ended.

        **The outer build holds its nested builds, not only its pod's session.**
        Kubernetes can take the outer pod, and a nested pod that preempts it does.
        The session's requests then let go, and a cancel here would make the outer
        build's next pod ask again and be preempted again (run ``provk-evict2``).
        :meth:`_release_nested_locked` ends the nested build when its last parent ends.
        """
        return any((outer := self._by_id.get(i)) is not None and not outer.is_done for i in build.nested_in)

    def _release_nested_locked(self, parent: QueuedBuild) -> None:
        """End each build nested in *parent* that nothing else wants, now that *parent* has ended."""
        for build in list(self._queue):
            if parent.build_id in build.nested_in:
                self._end_unwanted_locked(build, "pynixd: build cancelled because the build it is nested in ended")

    def _hold_locked(self, build: QueuedBuild, request_id: RequestId) -> None:
        build.holders.add(request_id)
        self._held.setdefault(request_id, set()).add(build.build_id)
        # The outputs stay on their builder already, and the hold there knows only the requests from before.
        for deferred in build.held_outputs.values():
            if deferred.held_by is not None:
                self.holds.join(deferred.held_by, request_id)

    def claim_held(self, build: QueuedBuild) -> RequestId | None:
        """A claim on the outputs that *build* left on its builder, for a caller that is no goal request; ``None`` when
        they are not there. The caller gives it to :meth:`OutputHolds.release`."""
        stores = {deferred.held_by for deferred in build.held_outputs.values() if deferred.held_by is not None}
        if not stores:
            return None
        claim = new_request_id()
        for store_id in stores:
            self.holds.join(store_id, claim)
        return claim

    def holds_builds(self, request_id: RequestId) -> bool:
        """Whether a goal request holds a build, or held one that it has not released."""
        return bool(self._held.get(request_id))

    async def release_request(self, request_id: RequestId, client: ClientConn | None = None) -> None:
        """A goal request lets go of every build it holds, and is forgotten. *client* gets nothing more of those builds.

        **A build ends when no goal of any request waits for it.** Nix takes
        the same decision one step earlier: ``Worker::removeGoal`` at
        ``worker.cc:173`` clears ``topGoals`` when a top goal fails and
        ``keep-going`` is off, ``Worker::run`` leaves its loop, and the goals that
        are left are destroyed. A destroyed ``DerivationBuildingGoal`` kills its
        builder.

        pynixd cannot copy that step for step, because a build here serves
        every client that asked for the same derivation, and one client that
        gave up must not take the work of the others.
        :func:`_the_result_unless_it_stops` in ``goals/requests.py`` states that rule.
        The build ends when the **last** request lets go, and not when the
        first one does.

        ``main:build`` measures both halves. ``build.sh:269`` builds the
        ``cancelled-builds`` fixture with ``-j2``. Its ``slow`` derivation writes to
        a fifo, which blocks until a reader opens the fifo, and the only
        reader is ``fast-fail``, which fails. The test then removes the
        directory of the fifo, so no reader can ever appear. Nix answers in
        about two seconds and kills that builder. pynixd left it running, a
        second request deduplicated onto it, and the run reached the 300 s
        timeout of the test. Issue nixidae/nixidae#235.

        The give-up mark and ``max-jobs`` go in the same step, so no scheduling
        pass sees the request forgotten while it still holds a build
        (nixidae/nixidae#325). A second call finds nothing. Issue #91.
        """
        async with self.lock:
            for build_id in self._held.pop(request_id, set()):
                build = self._by_id.get(build_id)
                if build is None:
                    continue
                build.holders.discard(request_id)
                self._drop_wish_locked(build, request_id)
                build.scheduler_request_ids.discard(request_id)
                # Here and not in the goals: a cancelled goal may leave subscriptions, and it can hold more than one.
                while client is not None and await build.remove_subscriber(client):
                    pass
                self._end_unwanted_locked(build, "pynixd: build cancelled because no goal waits for it")
            self._given_up.discard(request_id)
            self._max_jobs.pop(request_id, None)
            self._keeps_going.pop(request_id, None)
        # Outside the lock: the close may wait a moment for a builder that reads nothing.
        await self.holds.release(request_id)
        await self.prune()

    async def get_pending(self) -> list[QueuedBuild]:
        """Every build that is not done, in the order Nix would take them.

        **Nix takes a derivation by its name, and not by the order it
        arrived.** ``Worker::awake`` is a ``std::set`` over ``CompareGoalPtrs``,
        which reads ``Goal::key()``, and ``DerivationBuildingGoal::key()`` at
        ``derivation-building-goal.cc:54`` builds ``"dd$" + name + "$" + path``.
        ``goal.hh:604`` states the rule: ``aardvark`` runs before ``baboon``.

        :attr:`build_id` is a counter, so sorting by it gave the order the requests
        arrived. That decides which build runs first whenever ``max-jobs`` makes
        the slots scarce, and the answer of a request then depends on the
        order a client happened to ask. :meth:`_goal_order` in ``goals/requests.py``
        takes the same decision one level up. Issue nixidae/nixidae#235.

        The id stays as the last part of the key, so two derivations of one
        name keep a stable order.
        """
        async with self.lock:
            return sorted(
                [b for b in self._queue if not b.is_done],
                key=_the_order_nix_takes,
            )

    async def complete(
        self,
        build_id: BuildId,
        response: BuildDerivationResponse,
    ) -> None:
        """Mark build as completed, resolve the answer."""
        async with self.lock:
            for b in self._queue:
                if b.build_id == build_id:
                    if b.answer.done():
                        return
                    b.finished_at = time.monotonic()
                    b.goes_on_for = frozenset(
                        holder
                        for holder in b.holders
                        if outlasts(b.wanted_with.get(holder), b.options, response.result)
                    )
                    b.answer.set(response)
                    b.close_log_if_unread()
                    self._note_a_request_that_gave_up(b, response.result.status)
                    log.info("build_completed", build_id=build_id)
                    b.trace.ended(
                        Ending.BUILT if BuildResultStatus(response.result.status).is_success else Ending.FAILED,
                        status=int(response.result.status),
                        error=response.result.error_msg or None,
                        observation=b.observation,
                    )
                    self._release_nested_locked(b)

                    # Every success: a builder that held the outputs answers
                    # `ALREADY_VALID`, and nixidae/nixidae#998 counted it a failure.
                    status = "success" if BuildResultStatus(response.result.status).is_success else "failure"
                    if response.result.status == BuildResultStatus.BUILT:
                        for listener in self.on_built:
                            try:
                                listener(b, response)
                            except Exception:
                                log.exception("build_listener_failed", build_id=build_id)
                    metrics.BUILDS_COMPLETED.labels(status=status).inc()
                    if b.build_time is not None:
                        metrics.BUILD_DURATION.observe(b.build_time)

                    return
        # A sandbox can finish after its build left the queue (cancel_unwanted, a client gone). The output is
        # valid and nobody waits for the answer; a raise here would end the build worker that delivers it.
        log.info("build_completed_after_leaving_queue", build_id=build_id, status=int(response.result.status))

    async def fail(
        self, build_id: BuildId, error_msg: str, status: BuildResultStatus = BuildResultStatus.MISC_FAILURE
    ) -> None:
        """Mark build as failed, resolve answer with an error response."""
        async with self.lock:
            for b in self._queue:
                if b.build_id == build_id:
                    if b.answer.done():
                        return
                    b.finished_at = time.monotonic()
                    response = BuildDerivationResponse(
                        result=BuildResult(
                            status=status,
                            error_msg=error_msg,
                            times_built=0,
                            is_non_deterministic=0,
                            start_time=0,
                            stop_time=0,
                            built_outputs={},
                        ),
                    )
                    b.answer.set(response)
                    b.close_log_if_unread()
                    if not b.lost_inputs:
                        # Else its goals build the inputs again: the request goes on (`docs/design/end-notice.md`).
                        self._note_a_request_that_gave_up(b, response.result.status)
                    log.info("build_failed", build_id=build_id, error_msg=error_msg)
                    b.trace.ended(Ending.FAILED, status=int(status), error=error_msg)
                    self._release_nested_locked(b)

                    metrics.BUILDS_COMPLETED.labels(status="failure").inc()

                    return
        raise ValueError(f"Build {build_id} not found")

    def _note_a_request_that_gave_up(self, build: QueuedBuild, status: int) -> None:
        """Record each goal system that this failure ends. Call it under the lock.

        **A request stops at its first failed build, unless it set
        ``keep-going``.** ``Worker::removeGoal`` at ``worker.cc:173`` clears
        ``topGoals`` then, and ``Worker::run`` leaves its loop, so Nix starts
        nothing further for that request.

        pynixd cannot copy the mechanism, because its goals are coroutines and
        the request learns of the failure several awaits later. It copies the
        *decision* instead, and it takes it here, where the failure first
        becomes a fact. :meth:`Executor.run` calls :meth:`complete` and then
        :meth:`trigger`, so this runs before the scheduling pass that would give the
        freed slot to the next build. Issue nixidae/nixidae#325.

        The option set is the one of the client that made the build. A build with no options is
        one that pynixd made itself, and it ends no request.
        """
        if BuildResultStatus(status).is_success:
            return
        # Each holder by its own option: `keepGoing` belongs to one worker
        # (`worker.cc:173`). The build's own options are the first asker's.
        # nixidae/nixidae#1012.
        stopped = {holder for holder in build.holders if not self._keeps_going.get(holder, True)}
        stopped -= self._given_up | build.goes_on_for
        self._given_up |= stopped
        for build_id in {held for holder in stopped for held in self._held.get(holder, ())}:
            other = self._by_id.get(build_id)
            if other is not None and not other.is_done and other.settle(self._given_up):
                self.on_new_reach()

    def nobody_wants(self, build: QueuedBuild) -> bool:
        """Has every goal system that wanted *build* already given up?

        This is the question :meth:`Placer.assign <pynixd.placement.Placer.assign>` asks before it hands
        out a build slot. It is a fact and not a race: the failure that ends a
        request is recorded by :meth:`complete` under this lock, and the scheduling
        pass runs after :meth:`trigger`.

        **A build that a second, live request also wants is still wanted.**
        That is the property nixidae's ``CLAUDE.md`` states -- a build of pynixd serves
        every client that asked for it -- and the subset test is what keeps
        it.

        A build that no goal system holds answers False, because the set is
        empty and every set contains the empty set. Such a build belongs to
        a BuildDerivation request or to pynixd itself, and no goal request ends it.
        """
        return bool(build.holders) and build.holders <= self._given_up and not build.standalone

    async def cancel_unwanted(self, build_id: BuildId) -> None:
        """End a build that no live request wants, and answer everyone waiting.

        **Skipping such a build is not enough, and leaving it pending
        deadlocks.** A build of a request that gave up can still have a goal
        of that request awaiting its answer: :meth:`_realise_input_derivations`
        waits for the input goals of a root, and the root has not answered
        yet, so :meth:`release_request` has not run. ``main:build`` measured it
        -- build 12 of ``nix build -f fod-failing.nix -L x4`` was skipped, never
        cancelled and never completed, and the whole test hit its 300 s cap.

        Resolving the answer is what breaks that: the goal reads a failure,
        the root fails with it, the request answers, and :meth:`release_request` then finds
        nothing left to do. Nix reaches the same end differently --
        ``Goal::amDone`` at ``goal.cc:242`` drops every waitee that is left when
        one fails and ``keep-going`` is off, so those derivations are not built
        either. Issue nixidae/nixidae#325.
        """
        async with self.lock:
            build = self._by_id.get(build_id)
            if build is None or build.is_done:
                return
            # **The client hears nothing about this build.** Nix hears nothing
            # either: the waitees that `Goal::amDone` drops are simply not
            # built, and no goal reports them. `build.sh:167` counts the
            # `error:` lines of the run and expects one, and a reason here
            # made it three -- one for x1, which really failed, and one each
            # for x2 and x3, which this cancelled.
            self._cancel_locked(build, "", log_reason="the request that wanted it stopped")

    def _cancel_locked(self, build: QueuedBuild, error_msg: str, *, log_reason: str | None = None) -> None:
        """Cancel a queued build while ``self.lock`` is held.

        *error_msg* reaches the client, through
        :meth:`EnsureDerivedPathGoal._tell_the_client_it_failed`, which writes a
        block for a goal that another goal waits for. **An empty one writes
        nothing**, because that method guards on the text being there, and
        *log_reason* then keeps the reason in the log line where a person
        reading a run can still find it.
        """
        build.finished_at = time.monotonic()
        build.cancel_worker()
        response = BuildDerivationResponse(
            result=BuildResult(
                status=BuildResultStatus.MISC_FAILURE,
                error_msg=error_msg,
                times_built=0,
                is_non_deterministic=0,
                start_time=0,
                stop_time=0,
                built_outputs={},
            ),
        )
        if not build.answer.done():
            build.answer.set(response)
        build.close_log_if_unread()
        # The reason belongs in the line, because two roads reach this
        # method: a client that disconnected, and a goal system that let go.
        log.info("build_cancelled", build_id=build.build_id, reason=log_reason or error_msg)
        build.trace.ended(Ending.CANCELLED, error=log_reason or error_msg or None)

        metrics.BUILDS_COMPLETED.labels(status="failure").inc()
        self._release_nested_locked(build)

    async def prune(self) -> None:
        """Drop finished builds nobody waits for and nobody streams.

        :meth:`prune_request` below drops one request's builds and has no caller
        left; standalone ``BuildDerivation`` carries no request id at all. So
        every completed build stayed queued with its whole log, and the
        growth benchmark watched memory climb ~50 MiB per chatty build.
        This sweeps them instead: done, no requesting ids of either kind,
        no subscribers. A deduped client still subscribed keeps its build;
        its own finish prunes it. Called after a request lets go, never
        mid-build. Also drops the dedup entry, guarded so a newer build
        that reused the derivation path keeps its own.
        """
        async with self.lock:
            doomed = {
                id(build)
                for build in self._queue
                if build.is_done and not build.scheduler_request_ids and not build.holders and not build.subscribers
            }
            if not doomed:
                return
            self._queue[:] = [build for build in self._queue if id(build) not in doomed]
            for build_id, build in list(self._by_id.items()):
                if id(build) in doomed:
                    del self._by_id[build_id]
                    self._building.discard(build)
                    if self._by_path.get(_dedup_key(build.request)) is build:
                        del self._by_path[_dedup_key(build.request)]
        log.debug("builds_pruned", count=len(doomed))

    async def prune_request(self, request_id: RequestId) -> None:
        """Remove completed builds from the queue if no other request references them.

        Called after a SchedulerBuildRequest resolves. Builds that are still
        referenced by other requests are kept; only the request id is removed
        from their set. Delegates the sweep to :meth:`prune`, then drops the
        request record itself.
        """
        async with self.lock:
            for build in self._queue:
                build.scheduler_request_ids.discard(request_id)
        await self.prune()
        async with self.lock:
            self._requests.pop(request_id, None)
