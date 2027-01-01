"""Builders: what the scheduler places a build on (``docs/design/store-architecture.md``, "Builders").

A builder lives as long as its store serves. A reverse builder that dials
in again is removed and added again (``reverse_server.py``), so it gets a new
builder: the removal drains the old one, and that drain must not reach the
new machine.
"""

from __future__ import annotations

import contextlib
import functools
import math
import time
import weakref
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

import anyio
import structlog

from nix_daemon_protocol.constants import FEATURE_PYNIXD_BUILD_BEAT
from nix_daemon_protocol.derivation_output import OutputKind
from nix_daemon_protocol.drv_output import DrvOutput
from nix_daemon_protocol.logs import LogNext, LogResult, LogStartActivity, LogStartActivityStringly, LogStopActivity
from nix_daemon_protocol.protocol import ActivityType
from pynixd_store.build_stats import BuildObservation
from pynixd_store.drv_hash import basic_output_hashes
from pynixd_store.store_path import StorePath
from pynixd_store.temp_roots import ROOTS_CLOSE_SECONDS

from . import metrics
from .activity import next_activity_id
from .build_beat import BEAT_SILENCE
from .build_grant import admitted
from .build_result import already_valid, result_succeeded
from .constants import NEW_SESSION_LIMIT
from .daemon_extensions import BuildWithTermsRequest
from .deferred import DeferredPath
from .exceptions import (
    BackendError,
    BuilderGone,
    BuildLost,
    InfrastructureError,
    StoreRefuses,
    error_text,
)
from .execution import (
    RemoteOutcome,
    add_temp_roots,
    keeps_build_log,
    log_file_line,
    marked_raised,
    output_paths,
    ran_with,
    say_where_it_builds,
    unvouched,
    with_build_times,
    without_error_prefix,
)
from .input_fetch import FixedInputFetch
from .placement import ms_since
from .pod_size import GROWTH, size_pod
from .serde import BuildDerivationResponse, BuildMode, QueryValidPathsRequest
from .store.build_pod_parts import FARM_ROOT_NAME, RUNNER_ROOT_NAME, farm_references, farm_text, runner_references
from .store.realisation_query import query_realisation_over_wire
from .store.transfer import CopyTimes
from .tracing import Phase

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Awaitable, Callable, Collection, Iterator, Mapping

    from nix_daemon_protocol.aliases import StorePathSet
    from nix_daemon_protocol.ids import StoreId
    from nix_daemon_protocol.logs import LogMessage
    from nix_daemon_protocol.valid_path_info import ValidPathInfo
    from nix_daemon_protocol.wire_ops import WireRequest

    from .build_queue import QueuedBuild
    from .execution import Answers, BuildConn, HoldConn, Placed, Streams, Talks
    from .monitor import ResourceMonitor
    from .output_holds import OutputHolds
    from .pressure import BuildLimit
    from .psi import CpuUtil
    from .serde import SetOptionsRequest
    from .staging import ClosureReader, Staged
    from .store.base import Store
    from .store.build_pods import BuildPodStore, PodAttempt, PodTimes
    from .store.engine_store import EngineStore
    from .store.scheduled import ScheduledStore

__all__ = ["Builder", "PodBuilder", "RemoteBuild"]

log = structlog.get_logger(__name__)

_PULL_ATTEMPTS = 3
PULL_BACKOFF_SECONDS = 2.0
"""The first wait before a pull again; it doubles. A test passes 0, not a
patched :func:`anyio.sleep`: nixidae/nixidae#1019."""
SILENT_BUILD_PROBE = 600.0
"""How long a build on a builder that sends no beat is silent before pynixd asks its store over a new session."""
SILENT_BUILD_ANSWER = NEW_SESSION_LIMIT
"""How long that session may take to open. The store's own limits, for the login and for the handshake, end it first
and count the failure against the store; this one bounds the wait for another caller's dial too, and counts nothing."""
OUTPUT_CHECK_ANSWER = 60.0
"""How long the questions about the outputs of a silent build may take in all, over that session."""
HOOK_PATIENCE = 3600.0
"""How long a post-build hook on a builder may be silent before the outputs count although it has not ended."""
_LATE = 5.0
"""A watch that wakes this much later than it asked for finds its own event loop stopped. What the builder sent
meanwhile waits unread, so its silence says nothing."""
_GRACE = 2.0
"""How long a beat may still be on its way after the builder answered the output check."""
HOLD_LIMIT = 300.0
"""How long a build may take to leave its outputs on its builder: what their closure is, its turn at the store's hold,
a new connection for that, and the roots. Then it pulls them. The build's place on the builder stays taken."""

_FIXED_WEIGHT = 0.3
"""How far one pod moves a pod builder's fixed cost: the mean follows a cluster whose load changes."""


class Builder:
    """A machine the scheduler places builds on, and the store it talks to there.

    *builds_into* is where the outputs of a build here appear: the store
    itself for a remote daemon, the served store for the local builder. It
    also answers which paths the machine holds: a daemon client with no
    daemon has no answer of its own.

    *builds_here*: *builds_into* is the store pynixd serves, so the builder already did there what a build into it
    does: the post-build hook, the log, the signatures, the record. The local builder, and the successor of a
    hand-over (``docs/design/handover-queue.md``).
    """

    def __init__(self, store: ScheduledStore, builds_into: Store, *, builds_here: bool = False) -> None:
        self.store_id: StoreId = store.store_id
        self.store = store
        self.builds_into = builds_into
        self.builds_here = builds_here
        self.draining = False
        """No new build goes here: a drain before removal, or a single-use machine after its build."""
        self.used = False
        """A single-use machine that got its build."""
        self.disk_full_until = 0.0
        """Until when a build failed here for want of disk; read when no disk sample is known."""
        self.setup_seconds: float | None = None
        """What a build here costs beyond its own run and transfers, as measured; ``None`` takes
        :attr:`ranking.remote_setup_seconds`. A pod builder learns its pods' fixed cost (:class:`PodBuilder`)."""

    def __repr__(self) -> str:
        return f"Builder({self.store_id!r})"

    # ── Placement: read from the store until each family moves here ─────

    @property
    def session_only(self) -> bool:
        return self.store.session_only

    @property
    def pool(self) -> str | None:
        return self.store.pool

    @property
    def mandatory_features(self) -> frozenset[str]:
        return self.store.mandatory_features

    @property
    def unreachable_wait(self) -> float:
        return self.store.unreachable_wait

    @property
    def reach_failed_at(self) -> float:
        return self.store.reach_failed_at

    def reach_soon(self) -> None:
        self.store.reach_soon()

    @property
    def own_pods(self) -> bool:
        """Each build has a pod of its own, sized for it, so builds here share no memory limit."""
        return False

    @property
    def node_wait(self) -> str | None:
        return self.store.node_wait

    @property
    def reserved_for(self) -> str | None:
        return self.store.reserved_for

    @property
    def node_name(self) -> str | None:
        return self.store.node_name

    @property
    def most_builds(self) -> int | None:
        return self.store.most_builds

    @property
    def build_slots(self) -> int:
        return self.store.build_slots

    @property
    def runs_daemon(self) -> bool:
        return self.store.runs_daemon

    @property
    def records_its_builds(self) -> bool:
        return self.store.records_its_builds

    @property
    def queues_builds(self) -> bool:
        return self.store.queues_builds

    @property
    def places_builds(self) -> bool:
        return self.store.places_builds

    @property
    def cores(self) -> int | None:
        return self.store.cores

    @property
    def build_cores(self) -> int | None:
        return self.store.build_cores

    @property
    def cpu_util(self) -> CpuUtil | None:
        return self.store.cpu_util

    @property
    def monitor(self) -> ResourceMonitor | None:
        return self.store.monitor

    @property
    def score_penalty(self) -> float:
        return self.store.score_penalty

    @property
    def system_score_penalty(self) -> Mapping[str, float]:
        return self.store.system_score_penalty

    @property
    def priority(self) -> float:
        return self.store.priority

    @property
    def is_healthy(self) -> bool:
        return self.store.is_healthy

    @property
    def no_schedule(self) -> bool:
        return self.store.no_schedule

    @property
    def last_resort(self) -> bool:
        return self.store.last_resort

    @property
    def last_resort_systems(self) -> frozenset[str]:
        return self.store.last_resort_systems

    @property
    def build_limit(self) -> BuildLimit:
        return self.store.build_limit

    @property
    def feature_matrix(self) -> dict[str, set[str]]:
        return self.store.feature_matrix

    @property
    def asked_systems(self) -> frozenset[str]:
        return self.store.asked_systems

    @property
    def in_flight(self) -> int:
        return self.store.in_flight

    def supports_derivation(self, system: str, features: set[str] | None = None) -> bool:
        return self.store.supports_derivation(system, features)

    async def until_idle(self) -> None:
        await self.store.until_idle()


class PodBuilder(Builder):
    """A builder whose every build is a Kubernetes pod of its own (``store/build_pods.py``).

    *pods* is the spec's store: it holds no paths, makes each pod and is armed and swept as a store. The
    builder holds what a build here learns: the fixed cost of a pod.
    """

    def __init__(self, pods: BuildPodStore, builds_into: Store, farm: EngineStore | None) -> None:
        super().__init__(pods, builds_into)
        self.pods = pods
        self.farm = farm
        """Central's own store, which roots the paths a pod's ``/nix`` is a farm of. A bucket store serves too: it
        builds nothing, and the node realises the farm from central either way."""

    @property
    def own_pods(self) -> bool:
        return True

    @contextlib.asynccontextmanager
    async def pod_for(self, build: QueuedBuild, staged: Staged | None = None) -> AsyncIterator[PodAttempt]:
        """A pod of its own for *build*, sized for it, once it registered at central (:meth:`BuildPodStore.attempt`).

        The farm of the pod, if its template takes one, is rooted in :attr:`farm`'s store until the attempt ends;
        *staged* imports the build's deferred inputs for it. The fixed cost is learned when the attempt ends without
        an error.
        """
        spec = self.pods.spec
        size = size_pod(
            cores=spec.pod_cores,
            memory_bytes=spec.pod_memory_bytes,
            model=build.memory_model,
            cores_used=build.cores_used,
            ceilings=(build.options.build_cores if build.options is not None else None, build.cores_ceiling),
            unplaced=build.pod_unplaced,
            cpu_share=spec.cpu_share,
            limited=spec.limit_memory,
            at_least=build.killed_at_bytes and GROWTH * build.killed_at_bytes,
        )
        build.cores_cap, build.expected_peak_bytes = size.cores, size.memory_bytes
        async with contextlib.AsyncExitStack() as held:
            template = await self.pods.pick_template()
            farm_root, runner_root = await self._farm_root(build, template, held, staged)
            async with self.pods.attempt(
                build.request,
                farm_root,
                build.depth,
                template,
                runner_root=runner_root,
                size=size,
                traceparent=build.trace.traceparent(),
            ) as attempt:
                yield attempt
            self.learn_fixed(attempt.times)

    async def _farm_root(
        self, build: QueuedBuild, template: str, held: contextlib.AsyncExitStack, staged: Staged | None
    ) -> tuple[str | None, str | None]:
        """The path the ``/nix`` of *template*'s pod is a farm of (:class:`BuildPodFarmSpec`), and for a runner template
        the path its runner's store is made of; both rooted until *held* closes.

        A node realises them from the local store while the pod waits for its volume, so they must outlive the
        build. The farm refers to each input, so every deferred one comes in first: a path whose reference is not
        valid is refused.
        """
        if self.pods.spec.farm is None:
            return None, None
        if self.farm is None:
            raise InfrastructureError(f"{self.store_id}: a build pod's farm needs central's store to be pynixd's own")
        local = self.farm
        if staged is not None:
            await staged.into_local(StorePath(str(p)) for p in build.request.derivation.input_srcs)
        references = farm_references(build.request, self.pods.template_paths[template])
        runner_root = None
        if (runner := self.pods.runners.get(template)) is not None:
            wanted = runner_references(build.request, runner.shell)
            runner_root = await local.add_text_to_store(RUNNER_ROOT_NAME, farm_text(wanted), wanted)
            # The farm holds it, so the node realises it with the farm, and it is a store path of the volume.
            references |= {runner_root}
        root = await local.add_text_to_store(FARM_ROOT_NAME, farm_text(references), references)
        roots = local.engine.temp_roots()

        async def release() -> None:
            with anyio.CancelScope(shield=True), anyio.move_on_after(ROOTS_CLOSE_SECONDS):
                await roots.close()

        held.push_async_callback(release)
        await roots.add(StorePath(root))
        log.info("build_pod_farm", build_id=build.build_id, root=root, paths=len(references), runner_root=runner_root)
        return root, runner_root

    def learn_fixed(self, times: PodTimes) -> None:
        """Move the fixed cost, which the placement adds to each build here, toward this pod's."""
        fixed = times.fixed()
        if fixed is None:
            return
        old = self.setup_seconds
        self.setup_seconds = fixed if old is None else old + _FIXED_WEIGHT * (fixed - old)
        log.info("build_pod_fixed_seconds", store_id=self.store_id, pod=fixed, store=self.setup_seconds)


def start(build: QueuedBuild, now: float) -> None:
    """*build* starts to build at *now* (:func:`time.monotonic`)."""
    build.started_at = now
    if build.wait_time is not None:
        metrics.QUEUE_WAIT_DURATION.observe(build.wait_time)


class _OutputClock:
    """The log sink of a build on a builder: each message goes to the build's log as it arrives.

    A post never waits for a client, so a client that stops reading does not stall the read of the builder's stream.
    """

    options = None

    def __init__(self, build: QueuedBuild, *, starts_on_activity: bool = False) -> None:
        self._build = build
        self._starts_on_activity = starts_on_activity
        """The build starts at the builder's first build activity, not when the request went: a builder with a queue of
        its own (a hand-over's successor) may keep it waiting, and a client's ``timeout`` counts from the start."""
        self.traceparent = build.trace.traceparent()
        """The build's own span, so a pynixd builder's trace of it joins this one (nixidae/nixidae#1570)."""
        self.log_file: bytearray | None = bytearray() if keeps_build_log(build) else None
        """The text of the log the local store keeps, as bytes: as :class:`LogResult` models a long build log was hundreds
        of thousands of objects for the garbage collector to walk (nixidae/nixidae#1632)."""
        self.open_activities: set[int] = set()
        """The local ids of the builder's activities that have started and not stopped."""
        self._post_build_hooks: set[int] = set()
        """The local ids of the post-build hooks that run on the builder now."""
        self._local_ids: dict[int, int] = {}
        """The builder's activity id, and the id this daemon gave it."""

    @property
    def hook_runs(self) -> bool:
        """Whether the builder runs a post-build hook: the outputs are valid there, and the build has not ended."""
        return bool(self._post_build_hooks)

    async def send(self, msg: LogMessage) -> None:
        now = self._build.last_output_at = time.monotonic()
        if (
            self._starts_on_activity
            and self._build.started_at is None
            and isinstance(msg, LogStartActivity)
            and msg.type == ActivityType.BUILD
        ):
            start(self._build, now)
        local = self._local(msg)
        if local is None:
            return
        if self.log_file is not None and (line := log_file_line(local)) is not None:
            self.log_file += line
        await self._build.post_log(local)

    def _local(self, msg: LogMessage) -> LogMessage | None:
        """*msg* with this daemon's activity ids, or ``None`` for a result or stop of an activity it never saw start.

        A builder's ids are unique on the builder alone: build pods run pynixd in pid namespaces of their own, so
        two pods give the same ``pid << 32`` ids (:func:`next_activity_id`). A client that reads both saw one stop end the
        other's activity, and then aborted on its next result (``progress-bar.cc:348``, nixidae/nixidae#1856). The
        build hook takes the same rule: ``handleJSONLogMessage`` (``logging.cc:446``) starts a local activity for
        each one, and drops a result for an id it never saw.
        """
        if isinstance(msg, (LogStartActivity, LogStartActivityStringly)):
            started = self._local_ids[msg.act_id] = next_activity_id()
            self.open_activities.add(started)
            if isinstance(msg, LogStartActivity) and msg.type == ActivityType.POST_BUILD_HOOK:
                self._post_build_hooks.add(started)
            return msg.model_copy(update={"act_id": started, "parent": self._local_ids.get(msg.parent, 0)})
        if isinstance(msg, (LogStopActivity, LogResult)):
            known = self._local_ids.get(msg.act_id)
            if known is None:
                return None
            if isinstance(msg, LogStopActivity):
                del self._local_ids[msg.act_id]
                self.open_activities.discard(known)
                self._post_build_hooks.discard(known)
            return msg.model_copy(update={"act_id": known})
        return msg

    async def stop_open_activities(self) -> None:
        """Close the activities of an attempt that ended without the builder closing them, so no client shows a
        progress bar that never ends. A retry opens its own."""
        for act_id in sorted(self.open_activities):
            await self._build.post_log(LogStopActivity(act_id=act_id))
        self.open_activities.clear()
        self._local_ids.clear()


def fixed_outputs(build: QueuedBuild) -> set[StorePath]:
    """The outputs of *build* whose path its content address gives."""
    outputs = build.request.derivation.outputs.values()
    return {StorePath(o.path).with_store_prefix() for o in outputs if o.kind is OutputKind.CA_FIXED and o.path}


class _Questions:
    """Whose turn it is to ask one store about a silent build, and the newest refusal of a session for that."""

    def __init__(self) -> None:
        self.lock = anyio.Lock()
        self.refused_at = -math.inf
        self.refusal = ""


class _Asked:
    """A connection as a store that answers an operation (:class:`.realisation_query.Answers`)."""

    def __init__(self, conn: BuildConn) -> None:
        self._conn = conn

    async def execute(self, request: WireRequest) -> Any:
        return await self._conn.call(request, raise_on_error=True)


async def _close(conn: BuildConn) -> None:
    """Close *conn*, also when this task is cancelled."""
    with anyio.CancelScope(shield=True):
        await conn.close()


async def outputs_on(conn: BuildConn, build: QueuedBuild) -> dict[str, StorePath] | None:
    """The outputs of *build* by name when the store behind *conn* holds each one, rooted there for the life of
    *conn*; else ``None``.

    ``None`` too when valid outputs would not prove that the build ended: another build mode than the normal one
    starts with them, and an impure derivation names none. The roots come before the question, so no collection
    takes a path between the two.
    """
    derivation = build.request.derivation
    if build.request.build_mode != BuildMode.NORMAL or derivation.has_impure or not derivation.outputs:
        return None
    outputs = derivation.output_paths()
    if floating := [name for name, path in outputs.items() if not path]:
        hashes = await basic_output_hashes(derivation)
        for name in floating:
            key = DrvOutput(drv_hash=f"sha256:{hashes[name]}", output_name=name)
            realised = await query_realisation_over_wire(_Asked(conn), key, build.request.drv_path)
            if realised is None or not realised.out_path:
                return None
            outputs[name] = StorePath(str(realised.out_path)).with_store_prefix()
    paths = set(outputs.values())
    await add_temp_roots(conn, paths)
    answer = await conn.call(QueryValidPathsRequest(paths=paths, substitute=0), raise_on_error=True)
    return outputs if paths <= set(answer.paths) else None


def in_ms(seconds: float | None) -> int | None:
    return None if seconds is None else round(seconds * 1000)


@dataclass(slots=True)
class InputTimes:
    """Where the time of a build's inputs went (``docs/design/link-speed.md``)."""

    copy: CopyTimes = field(default_factory=CopyTimes)
    imported: float = 0.0
    """The seconds in which the local store got what it had to send, and builders sent what they hold."""

    @contextlib.contextmanager
    def importing(self, copy: CopyTimes | None = None) -> Iterator[None]:
        """Counts the block, without the parts that *copy* counts for itself."""
        started = time.monotonic()
        try:
            yield
        finally:
            own = 0.0 if copy is None else copy.fetch + copy.wait
            self.imported += time.monotonic() - started - own

    def note_on(self, observation: BuildObservation) -> None:
        observation.send_ms = in_ms(self.copy.send)
        observation.fetch_ms = in_ms(self.copy.fetch)
        observation.wait_ms = in_ms(self.copy.wait)
        observation.import_ms = in_ms(self.imported)


class RemoteBuild[T: Talks, L: Answers]:
    """The sequence of a build on a machine that speaks the daemon protocol: the inputs there, the build, the outputs back.

    It owns the copies and the roots between them. *T* is the store it builds on, *L* the local store the inputs
    come from and the outputs go to. :class:`Executor` decides what the answer means: a retry, the records, the
    completion. *current* answers the store under an id now, for a pull again after a reverse builder came back.
    """

    def __init__(
        self,
        *,
        local: L,
        stream: Streams[T | L],
        current: Callable[[StoreId], T | None],
        strip_handled_features: Callable[[QueuedBuild], None],
        pull_backoff: float = PULL_BACKOFF_SECONDS,
        silent_build_probe: float = SILENT_BUILD_PROBE,
        beat_silence: float = BEAT_SILENCE,
        handshake_timeout: float = SILENT_BUILD_ANSWER,
        holds: OutputHolds | None = None,
        by_delta: Callable[[T, ValidPathInfo], bool] = lambda _store, _info: False,
    ) -> None:
        self.local = local
        self._by_delta = by_delta
        """Whether a path may go from the local store to this store as a delta."""
        self.stream = stream
        self.holds = holds
        """Where a build whose outputs no goal needs here leaves them (``docs/design/deferred-outputs.md``);
        ``None`` pulls every output."""
        self.fetch_fixed_inputs = FixedInputFetch[T, L](local, stream)
        self._current = current
        self.strip_handled_features = strip_handled_features
        self.pull_backoff = pull_backoff
        self.silent_build_probe = silent_build_probe
        self.beat_silence = beat_silence
        self._questions: weakref.WeakKeyDictionary[T, _Questions] = weakref.WeakKeyDictionary()
        self.handshake_timeout = handshake_timeout

    async def build(
        self,
        build: QueuedBuild,
        target: T,
        charged: Placed,
        options: SetOptionsRequest | None,
        check: Callable[[BuildDerivationResponse], Awaitable[BuildDerivationResponse]] | None,
        *,
        confined: bool,
        staged: Staged | None = None,
        may_defer: bool = False,
    ) -> RemoteOutcome:
        """The inputs on *target*, the build, and on success the outputs back; measured in :attr:`build.observation`.

        *staged* holds the build's deferred inputs (:meth:`prepare_build`, :meth:`Staged.before_pull`). *may_defer*:
        when no goal needs the outputs here (:meth:`_defers`), they stay on *target*, held for the requests that
        hold the build, and nothing is pulled (``docs/design/deferred-outputs.md``).

        The build connection's daemon worker roots the inputs and the outputs. Before it ends, a transfer
        connection roots the outputs again (:meth:`_hold_outputs`) and holds them until the pull ends. The build
        connection goes back before the pull, so the slot takes the next build while this one pulls: a pull took
        92 s against a build of 40 s for t3code, with the slot idle for all of it. nixidae/nixidae#1075.

        A failed pull is in the outcome, not raised: the build succeeded, and the caller decides.
        """
        async with contextlib.AsyncExitStack() as held:
            async with target.build_conn(options) as conn:
                # After the connection, so the wait for a slot counts as queued.
                observation = build.observation = BuildObservation(
                    store_id=str(charged.store_id),
                    status=-1,
                    queued_ms=ms_since(build.enqueued_at),
                    cores=ran_with(build, target),
                )
                inputs_started = time.monotonic()
                times = InputTimes()
                with build.trace.phase(Phase.INPUTS):
                    observation.inputs_bytes = await self.prepare_build(
                        build, target, conn, staged, times, into_served=charged.builds_here
                    )
                observation.inputs_ms = ms_since(inputs_started)
                times.note_on(observation)
                await say_where_it_builds(build, charged)
                with build.trace.phase(Phase.BUILD):
                    resp, log_file, found = await self._execute(
                        build, target, options, conn, held, queues=charged.queues_builds
                    )
                if check is not None:
                    resp = await check(resp)
                if build.started_at is not None:
                    observation.build_ms = ms_since(build.started_at)
                # Every success, not `BUILT` alone. A builder that already
                # holds the outputs answers `ALREADY_VALID`, and the local
                # store still lacks them. A dynamic derivation's produced
                # `.drv` then failed with "derivation not found" on each run
                # until the builder collected it. nixidae/nixidae#998.
                if not result_succeeded(resp.result):
                    return RemoteOutcome(resp, log_file)
                # Inside the build connection, whose worker still roots the outputs. Those that were *found* do not
                # stay on a store that lost an answer.
                if found:
                    await self._hold_found(held, build, target, resp)
                else:
                    if may_defer and self._defers(build) and await self._leave_on_builder(build, target, resp):
                        return RemoteOutcome(resp, log_file, deferred=True)
                    await self._hold_outputs(held, build, target, resp)
            paths = output_paths(build, resp)
            log.info("pulling_paths", store_id=target.store_id, count=len(paths))
            pull_started = time.monotonic()
            pull_times = CopyTimes()
            build.note_that_it_only_sends()
            try:
                with build.trace.phase(Phase.OUTPUTS):
                    if staged is not None:
                        await staged.before_pull(paths, target)
                    # A fixed output counts by its content address alone: other builds, signed ones too, take it by it.
                    by_name = paths - fixed_outputs(build) if unvouched(build) else paths
                    admit = (
                        functools.partial(admitted, frozenset(str(p.with_store_prefix()) for p in by_name))
                        if confined
                        else None
                    )
                    observation.pull_bytes = await self._pull_with_retries(build, target, paths, admit, pull_times)
            except Exception as e:
                if found:
                    # No answer of the build says that it succeeded, so this ends the attempt and not the build.
                    raise BuildLost(
                        f"{target.store_id} holds the outputs of a build it never answered, and did not send them:"
                        f" {error_text(e)}"
                    ) from e
                if target.link_lost:
                    # The outputs are gone with the machine, so another one builds them. Not `BuilderGone`, which rules the
                    # store out for the build: this can be one of many pods, or a builder that comes back.
                    raise InfrastructureError(
                        f"{target.store_id} went away before pynixd had the outputs of the build: {error_text(e)}"
                    ) from e
                return RemoteOutcome(resp, log_file, pull_error=e)
            observation.pull_ms = ms_since(pull_started)
            observation.receive_ms = in_ms(pull_times.send)
        if charged.builds_here and (observation.inputs_bytes or observation.pull_bytes):
            # Both ends are one store: a byte moved means a validity answer was wrong somewhere.
            log.warning(
                "served_store_builder_copied",
                build_id=build.build_id,
                store_id=charged.store_id,
                inputs_bytes=observation.inputs_bytes,
                pull_bytes=observation.pull_bytes,
            )
        return RemoteOutcome(resp, log_file)

    async def prepare_build(
        self,
        build: QueuedBuild,
        store: T,
        conn: BuildConn,
        staged: Staged | None = None,
        times: InputTimes | None = None,
        *,
        into_served: bool = False,
    ) -> int:
        """Hold the inputs on the builder and send what it lacks; answer the NAR bytes sent, and add to *times*.

        All operations that must happen before the build request is sent
        to the backend daemon. *staged* knows the build's deferred inputs: their closure comes from its view, and
        the local store imports only the ones the builder still lacks before the push
        (``docs/design/deferred-inputs.md``). An output that another builder holds goes straight from there
        (``docs/design/deferred-outputs.md``), but not when the builder builds into the served store: *into_served*.
        """
        self.strip_handled_features(build)
        if await self.has_the_result(build, store, conn):
            return 0
        closures = staged.view if staged is not None else self.local
        times = times if times is not None else InputTimes()

        # The builder substitutes first, and pynixd pushes only what no
        # substituter of the builder holds: a builder next to a cache pulls
        # from it, not over the link from this host. A failed substitution is
        # only a warning on the builder (`store-api.cc:758`), and the push
        # covers it. nixidae/nixidae#1074.
        input_srcs = build.request.derivation.input_srcs
        substitute = True
        if input_srcs:
            paths_to_check = {StorePath(path=str(p)) for p in input_srcs}
            await self.hold_inputs_on(conn, paths_to_check, build.input_closure, closures)
            try:
                with times.copy.fetching():
                    valid_paths = [str(cp) for cp in await store.query_valid_paths(paths_to_check, substitute=True)]
                known = [str(p) for p in input_srcs if str(p) in valid_paths]
            except (BackendError, OSError, ConnectionError) as e:
                # A builder that fell silent while it substituted is asked
                # again by the push, without the download.
                log.warning("builder_substitution_failed", store_id=store.store_id, error=error_text(e))
                known = []
                substitute = False
            missing_paths = {StorePath(str(p)) for p in input_srcs if str(p) not in known}
        else:
            missing_paths = set()
        if not missing_paths:
            return 0
        if substitute and (min_bytes := store.fetch_fixed_inputs_from) is not None:
            fetched = await self.fetch_fixed_inputs(store, conn, missing_paths, min_bytes, closures)
            if fetched.paths:
                await build.post_log_and_fanout(
                    LogNext(
                        text=f"pynixd: {store.store_id} fetched {len(fetched.paths)} fixed-output inputs, "
                        f"{fetched.nar_bytes / 1e9:.1f} GB\n"
                    )
                )
        log.debug("build_sending_inputs", build_id=build.build_id, store_id=store.store_id, count=len(missing_paths))

        async def push(paths: StorePathSet, into: CopyTimes) -> int:
            return await self.stream(
                self.local,
                store,
                paths,
                peer_store_id=store.store_id,
                direction="out",
                substitute=substitute,
                times=into,
            )

        if staged is None:
            return await push(missing_paths, times.copy)
        # A target that builds into the served store needs the whole closure there, and pynixd's signature on it.
        direct = {} if into_served else await self._direct(staged, store, missing_paths)
        held = {path for paths in direct.values() for path in paths}
        with times.importing():
            await staged.into_local(missing_paths - held, target=store)
        # What is here of their closure goes from here: the link to the other builder may be slow.
        near = (
            {info.path for info in await staged.view.query_closure_with_info(held)} - staged.absent.keys()
            if held
            else set()
        )
        moved = await push((missing_paths - held) | near, times.copy)
        for holder, paths in direct.items():
            held -= await self._send_held(build, staged, holder, store, paths, times, substitute=substitute)
        if held:
            with times.importing():
                await staged.into_local(held, target=store)
            # Not in the figures: two sends have no one speed.
            await push(held, CopyTimes())
        return moved

    async def _direct(self, staged: Staged, store: T, paths: StorePathSet) -> dict[T, set[StorePath]]:
        """The paths of *paths* that go to *store* straight from the builder that holds them.

        Not one that *store* may take as a delta from here: then only the files that changed cross.
        """
        direct: dict[T, set[StorePath]] = {}
        for store_id, held in (await staged.held_elsewhere(paths)).items():
            holder = self._current(store_id)
            small = {path for path in held if not self._by_delta(store, staged.absent[path].info)}
            if small and holder is not None and store_id != store.store_id:
                direct[holder] = small
        return direct

    async def _send_held(
        self,
        build: QueuedBuild,
        staged: Staged,
        holder: T,
        store: T,
        paths: set[StorePath],
        times: InputTimes,
        *,
        substitute: bool,
    ) -> set[StorePath]:
        """Send *paths*, which builds left on *holder*, straight to *store*; answer the ones that *store* then has.

        Not through the local store: that takes a path only with its whole closure, also the part that *store* holds. A
        script of 0.1 MB brought a source tree of 719 MB with it, in 40 s (nixidae/nixidae#2493).

        The caller brings the others through the local store, with the retries and the errors of that way.
        """

        def as_recorded(info: ValidPathInfo) -> bool:
            # No other path: the local store may hold that one, and *store* takes what comes here unchecked.
            known = staged.absent.get(info.path)
            return (
                known is not None
                and known.info.info.nar_hash == info.info.nar_hash
                and set(map(str, known.info.info.references)) == set(map(str, info.info.references))
            )

        copy = CopyTimes()
        try:
            with times.importing(copy):
                moved = await self.stream(
                    holder,
                    store,
                    paths,
                    peer_store_id=holder.store_id,
                    direction="through",
                    substitute=substitute,
                    admit=as_recorded,
                    times=copy,
                )
                # A holder that lost a path names no closure for it, and the copy succeeds without it.
                there = paths & await store.query_valid_paths(paths)
        except Exception as e:  # noqa: BLE001 -- the way through the local store follows, and its error counts
            log.warning(
                "held_outputs_not_sent_on", store_id=store.store_id, holder=holder.store_id, error=error_text(e)
            )
            return set()
        finally:
            times.copy.fetch += copy.fetch
            times.copy.wait += copy.wait
        if self.holds is not None:
            built = self.holds.outputs(holder.store_id)
            build.sent_on |= {path: staged.absent[path].info for path in there & built}
        log.info(
            "held_outputs_sent_on",
            store_id=store.store_id,
            holder=holder.store_id,
            paths=len(there),
            lost=len(paths - there),
            nar_bytes=moved,
        )
        return there

    async def has_the_result(self, build: QueuedBuild, store: T, conn: BuildConn) -> bool:
        """Whether a pool's machine holds every output of *build*; it then holds them for the build connection's life.

        Such a machine answers the build with ``ALREADY_VALID`` and reads no input. Only a pool's machine is asked: it
        builds into its own store. Another builder can be a pynixd that gives the build to a machine of its own, which
        lacks the outputs and then needs the inputs from there. A kept store volume has the results
        of earlier machines, and the source tree of one of them is 1.1 million files. The outputs are asked for again
        after the roots: a collection between the first answer and the root can delete one, and the build then needs
        its inputs. ``docs/design/cache-in-a-bucket.md``.

        A pool that keeps large results in a bucket (:attr:`Talks.downloads_results`) lets the machine download them. The roots
        come first there: no collection may take a path between its download and its root.
        """
        if store.pool is None:
            return False
        outputs = set(build.request.derivation.output_paths().values())
        if build.request.build_mode != BuildMode.NORMAL or not outputs or StorePath("") in outputs:
            return False
        started = time.monotonic()
        words = "has the result already"
        try:
            there = outputs <= await store.query_valid_paths(outputs)
            if not there and not store.downloads_results:
                return False
            await add_temp_roots(conn, outputs)
            held = outputs <= await store.query_valid_paths(outputs, substitute=not there)
            if held and not there:
                infos = await store.query_closure_with_info(outputs)
                size = sum(info.info.nar_size for info in infos if info.path in outputs)
                words = f"downloaded the result ({size / 1e9:.1f} GB) in {time.monotonic() - started:.0f} s"
        except (BackendError, OSError, ConnectionError) as e:
            # The question only saves a copy. A builder that is gone fails the next step, which knows what to do.
            log.warning("builder_result_unknown", store_id=store.store_id, error=error_text(e))
            return False
        if held:
            log.info(
                "builder_has_the_result",
                build_id=build.build_id,
                store_id=store.store_id,
                count=len(outputs),
                downloaded=not there,
            )
            await build.post_log_and_fanout(LogNext(text=f"pynixd: {store.store_id} {words}\n"))
        return held

    async def hold_inputs_on(
        self,
        conn: BuildConn,
        inputs: set[StorePath],
        known: Mapping[StorePath, int] | None = None,
        closures: ClosureReader | None = None,
    ) -> None:
        """Root the closure of *inputs* on the builder, for the build connection's life; *known* is that closure, if read.

        Before the validity check, as ``copyPaths`` in ``src/libstore/store-api.cc``
        does: a path the builder holds and its collector deletes between the
        check and the copy is neither sent nor present, and the copy fails on
        it. The whole closure and not the inputs alone, because a root keeps
        alive only the closure of a path that is valid, and an input the
        builder lacks protects none of its references there. Issue #887. *closures* reads the closure: the local
        store, or the view of a build with deferred inputs.
        """
        if known is None:
            closure = await (closures if closures is not None else self.local).query_closure_with_info(inputs)
            known = {info.path: info.info.nar_size for info in closure}
        await add_temp_roots(conn, inputs | known.keys())

    async def _execute(
        self,
        build: QueuedBuild,
        store: T,
        options: SetOptionsRequest | None,
        conn: BuildConn,
        held: contextlib.AsyncExitStack,
        *,
        queues: bool = False,
    ) -> tuple[BuildDerivationResponse, bytes | None, bool]:
        """Call the backend daemon; return the response, the text of the log the local store keeps, and whether the
        store held the outputs of a build that it never answered (:meth:`_while_the_builder_answers`).

        *queues*: the builder is a pynixd with a queue of its own, so the build starts at its first build activity.

        :class:`_OutputClock` posts each message to the build's log as it arrives. The response keeps only the
        terminating :class:`LogError`, which is never streamed.
        """
        if isinstance(build.request, BuildWithTermsRequest) and build.request.name not in conn.features:
            # Placement leaves such a store out by its features. The settings can name one that the daemon never named.
            raise StoreRefuses(f"{store.store_id} does not take a build with terms")
        log.debug("build_executing", build_id=build.build_id, store_id=store.store_id)
        build.last_output_at = time.monotonic()
        if not queues:
            start(build, build.last_output_at)

        sent_at = int(time.time())
        clock = _OutputClock(build, starts_on_activity=queues)
        call = functools.partial(
            conn.call,
            build.request,
            sink=clock,
            traceparent=clock.traceparent,
            options=options,
        )
        conn.caller_watches = True
        try:
            resp, found = await self._while_the_builder_answers(build, store, conn, clock, held, call)
        except BaseException:
            with anyio.CancelScope(shield=True):
                await clock.stop_open_activities()
            raise
        finally:
            conn.caller_watches = False
        if found:
            await clock.stop_open_activities()
        resp = marked_raised(without_error_prefix(with_build_times(resp, sent_at, int(time.time()))))
        for msg in resp.logs.messages:
            await build.post_log(msg)
        # **A failure of the build itself gets no log line here.** The message
        # travels in `BuildResult.error_msg`, and the goal that asked for the
        # build decides what a reader sees. `Goal::amDone` at `goal.cc:214`
        # takes the same decision: it logs the failure of a goal that another
        # goal waits for, and it stays quiet for a goal at the top, because
        # the caller reports that one.
        #
        # pynixd wrote one `pynixd: <line>` for each line of the message. A
        # `BuildPathsWithResults` request then carried a log that `nix-daemon`
        # does not send, and the client printed the same text twice. Issue
        # nixidae/nixidae#227.
        log.debug("build_executed", build_id=build.build_id, status=resp.result.status, error_msg=resp.result.error_msg)
        return resp, None if clock.log_file is None else bytes(clock.log_file), found

    async def _while_the_builder_answers(
        self,
        build: QueuedBuild,
        store: T,
        conn: BuildConn,
        clock: _OutputClock,
        held: contextlib.AsyncExitStack,
        call: Callable[[], Awaitable[BuildDerivationResponse]],
    ) -> tuple[BuildDerivationResponse, bool]:
        """The answer of *call*, or, once *conn* is silent, what *store* says about *build* over a new session.

        ``True`` beside a response that *call* did not give: the store holds the outputs, and *held* keeps them rooted
        there. Raises :exc:`BuilderGone` when the store takes no new session, and :exc:`BuildLost` when it takes one
        and its work on the build has stopped (``docs/design/liveness.md``, parts A and B).

        NIX-DEVIATION (#27): ``Worker::waitForInput`` at ``worker.cc:499-501``
        ends a silent build only at ``max-silent-time``, and then fails it. A
        builder whose SSH answers keepalives while its daemon hangs held 48
        builds for 55 min (nixidae/nixidae#1063). Silence alone is no proof:
        a busy builder compiles for minutes with no output, and its health
        stream stalls too. So pynixd asks the store over a new session, and
        moves the build to another store only when that fails, or when the
        daemon's own beat has stopped. To reverse it, measure a build moved
        off a builder that would have finished it.
        """
        answers: list[BuildDerivationResponse] = []
        silent: list[BuildDerivationResponse | BuilderGone | BuildLost] = []
        try:
            async with anyio.create_task_group() as tg:

                async def run() -> None:
                    answers.append(await call())
                    tg.cancel_scope.cancel()

                async def watch() -> None:
                    silent.append(await self._until_silent_for_good(build, store, conn, clock, held))
                    tg.cancel_scope.cancel()

                tg.start_soon(watch)
                tg.start_soon(run)
        except BaseExceptionGroup as group:
            # The watcher never raises: the one error is the call's, and a caller matches it by its class.
            if len(group.exceptions) == 1:
                error = group.exceptions[0]
                raise error from error.__cause__
            raise
        if answers:
            return answers[0], False
        ended = silent[0]
        # Its call was cut off. Closed here and under a limit: the pool would wait for a peer that reads nothing.
        conn.dirty = True
        await _close(conn)
        if not isinstance(ended, BuildDerivationResponse):
            event = "builder_gone" if isinstance(ended, BuilderGone) else "build_lost"
            log.warning(event, build_id=build.build_id, store_id=store.store_id, error=str(ended))
            raise ended
        log.warning("builder_never_answered", build_id=build.build_id, store_id=store.store_id)
        await build.post_log_and_fanout(
            LogNext(text=f"pynixd: {store.store_id} has the outputs, but never said that the build ended\n")
        )
        return ended, True

    async def _until_silent_for_good(
        self, build: QueuedBuild, store: T, conn: BuildConn, clock: _OutputClock, held: contextlib.AsyncExitStack
    ) -> BuildDerivationResponse | BuilderGone | BuildLost:
        """Wait while *conn* gives a sign of life; then the result *store* holds of *build*, or why it is given up there.

        Never raises. A daemon that names no beat proves nothing by its silence when the store answers a new session,
        so the wait goes on. For one that does, nothing but the end of its work on the request stops the beat.

        One build at a time asks a store: ``sshd`` takes few sessions on a connection. A store that answers no new
        session answers each build that waits its turn.
        """
        since = time.monotonic()
        named = FEATURE_PYNIXD_BUILD_BEAT in conn.standard_features
        questions = self._questions.setdefault(store, _Questions())
        while True:
            heard = max(since, conn.last_read_at)
            silence = self.silent_build_probe if conn.beat_at is None else self.beat_silence
            asleep = time.monotonic()
            if (left := heard + silence - asleep) > 0:
                # No longer than the shorter limit: the first beat can come while this sleeps.
                nap = min(left, self.beat_silence)
                await anyio.sleep(nap)
                if time.monotonic() - asleep - nap > _LATE:
                    since = time.monotonic()
                continue
            # The outputs are valid while a hook uploads them. A hook whose end got lost runs for ever here.
            in_hook = clock.hook_runs and asleep - conn.last_read_at < HOOK_PATIENCE
            asked: HoldConn | None = None
            queued_at = time.monotonic()
            async with questions.lock:
                if conn.last_read_at > heard:
                    continue
                if questions.refused_at > queued_at:
                    return BuilderGone(f"{store.store_id} sent nothing for {silence:g} s and {questions.refusal}")
                try:
                    with anyio.fail_after(self.handshake_timeout):
                        asked = await store.open_hold()
                    outputs = None if in_hook else await self._outputs_on(asked, build, store)
                    if conn.last_read_at > heard:
                        continue
                    if outputs is not None:
                        held.push_async_callback(_close, asked)
                        asked = None
                        return BuildDerivationResponse(result=already_valid(outputs))
                except Exception as e:  # noqa: BLE001 -- any reason: the store takes no new session
                    if conn.last_read_at > heard:
                        continue
                    questions.refused_at = time.monotonic()
                    questions.refusal = f"did not answer a new session: {error_text(e)}"
                    return BuilderGone(f"{store.store_id} sent nothing for {silence:g} s and {questions.refusal}")
                finally:
                    if asked is not None:
                        await _close(asked)
            if named:
                # A daemon that stood still wakes and answers the new session first: its beat lingers in its writer.
                await anyio.sleep(_GRACE)
                if conn.last_read_at > heard:
                    continue
                return BuildLost(
                    f"{store.store_id} gave no sign of life for {silence:g} s, and is not known to have the outputs"
                )
            since = time.monotonic()

    async def _outputs_on(self, conn: HoldConn, build: QueuedBuild, store: T) -> dict[str, StorePath] | None:
        """:func:`outputs_on` under its limit; ``None`` when the store does not say."""
        try:
            with anyio.fail_after(OUTPUT_CHECK_ANSWER):
                return await outputs_on(conn, build)
        except Exception as e:  # noqa: BLE001 -- the question only saves a build; the caller decides without it
            log.warning("output_check_failed", build_id=build.build_id, store_id=store.store_id, error=error_text(e))
            return None

    def _defers(self, build: QueuedBuild) -> bool:
        """Whether the outputs may stay on the builder: no goal needs them here, a request holds the build, and
        the derivation names every output path, so no realisation points at a path the local store lacks."""
        return (
            self.holds is not None
            and not build.wants_here
            and bool(build.holders)
            and all(output.path for output in build.request.derivation.outputs.values())
        )

    async def _leave_on_builder(self, build: QueuedBuild, target: T, resp: BuildDerivationResponse) -> bool:
        """Hold the outputs on *target* for the requests of *build*, and name each path the local store lacks.

        ``False`` when the local store holds the whole closure already, so the pull costs nothing, and when the outputs
        cannot stay: the builder does not hold them, or a goal came meanwhile that needs them here.
        """
        if self.holds is None:
            return False
        outputs = output_paths(build, resp)
        try:
            with anyio.fail_after(HOLD_LIMIT):
                infos = await target.query_closure_with_info(outputs)
                here = await self.local.query_valid_paths({info.path for info in infos})
                absent = {
                    info.path: DeferredPath(info, (), held_by=target.store_id)
                    for info in infos
                    if info.path not in here
                }
                if not absent:
                    return False
                held = await self.holds.hold(target, outputs, build.holders)
        except Exception as e:  # noqa: BLE001 -- the build succeeded; the pull below brings the outputs as before
            log.warning("outputs_hold_failed", build_id=build.build_id, store_id=target.store_id, error=error_text(e))
            return False
        # Again, after the waits. No wait until `held_outputs` says it: a request that joins then joins the hold too.
        if not held or not self._defers(build):
            return False
        build.held_outputs = absent
        metrics.OUTPUTS_DEFERRED.inc(len(outputs))
        log.info(
            "outputs_deferred",
            build_id=build.build_id,
            store_id=target.store_id,
            outputs=len(outputs),
            paths=len(absent),
            nar_bytes=sum(d.info.info.nar_size for d in absent.values()),
        )
        return True

    async def pull_held(self, store_id: StoreId, paths: Collection[StorePath]) -> int:
        """Pull *paths* that a build left on *store_id* (:meth:`_leave_on_builder`); answer the NAR bytes moved.

        The same pull as a build's, with its retries. Raises :exc:`BackendError` when the store is gone.
        """
        store = self._current(store_id)
        if store is None:
            raise BackendError(f"pynixd: store {store_id}, which held {len(paths)} outputs, is gone")
        return await self._pull_with_retries(None, store, set(paths))

    async def _hold_outputs(
        self, held: contextlib.AsyncExitStack, build: QueuedBuild, store: T, resp: BuildDerivationResponse
    ) -> None:
        """Root the outputs on the builder for the pull, past the build connection.

        The daemon worker of the build connection holds a root on each output,
        and it ends with that connection. A transfer connection taken here, in
        *held*, holds the roots instead. It is taken inside the build
        connection, so it is re-entrant, and every acquire of the pull under
        it skips the pool limit as before: a pull holds the builder and waits
        for local, a push the reverse, and full pools would deadlock the two.
        """
        conn = await held.enter_async_context(store.transfer_conn())
        await add_temp_roots(conn, output_paths(build, resp))

    async def _hold_found(
        self, held: contextlib.AsyncExitStack, build: QueuedBuild, store: T, resp: BuildDerivationResponse
    ) -> None:
        """:meth:`_hold_outputs` for outputs that :func:`outputs_on` found, under its limit.

        Their roots hold already. The pull needs the transfer connection all the same: without one it waits for a
        place in the pool, and requests that hang on such a store may hold them all.
        """
        try:
            with anyio.fail_after(OUTPUT_CHECK_ANSWER):
                await self._hold_outputs(held, build, store, resp)
        except Exception as e:
            raise BuildLost(
                f"{store.store_id} holds the outputs of a build it never answered, and gave no session for them:"
                f" {error_text(e)}"
            ) from e

    async def _pull_with_retries(
        self,
        build: QueuedBuild | None,
        store: T,
        paths: StorePathSet,
        admit: Callable[[ValidPathInfo], bool] | None = None,
        times: CopyTimes | None = None,
    ) -> int:
        """The pull, tried again when it fails: the build succeeded, and one dropped stream is no reason to fail it.

        *build* is ``None`` for outputs a build left on *store* (:meth:`pull_held`).

        A 1.6 GB output once failed with "0 bytes read", and the same pull
        worked minutes later. nixidae/nixidae#942. A pull again skips what
        already arrived: it asks the local store which paths it holds.

        Each attempt asks for the store by id. That "0 bytes read" was sg1-n1's
        pynixd restarting: a reverse builder comes back as a new store object
        under the same id, 3.25 s later, and the old object has no connection
        left. The backoff (2 s, then 4 s) outlasts that.
        """
        attempt = 1
        while True:
            try:
                return await self._pull_outputs(store, paths, admit, times)
            except Exception as e:
                if attempt >= _PULL_ATTEMPTS:
                    raise
                log.warning(
                    "output_pull_retrying",
                    build_id=None if build is None else build.build_id,
                    store_id=store.store_id,
                    attempt=attempt,
                    error=error_text(e),
                )
                await anyio.sleep(self.pull_backoff * 2 ** (attempt - 1))
                attempt += 1
                current = self._current(store.store_id)
                if current is not None:
                    store = current

    async def _pull_outputs(
        self,
        store: T,
        paths: StorePathSet,
        admit: Callable[[ValidPathInfo], bool] | None = None,
        times: CopyTimes | None = None,
    ) -> int:
        """Bring the outputs of a backend build into the local store, answering the NAR bytes moved.

        The local store has to hold the paths, and a record of where they came
        from is not enough. A client on a Unix socket never asks pynixd for a
        NAR: ``UDSRemoteStore::narFromPath`` calls ``Store::narFromPath``, which
        reads the store directory through ``LocalFSStore::getFSAccessor``. So
        ``nix copy --from unix://...`` of a backend-built path reported "path
        ... does not exist" and named the local store directory -- issue nixidae/nixidae#199.

        :attr:`ctx.output_locations` still holds, and it still answers for the
        clients that do use the wire, such as ``ssh-ng://`` and the HTTP cache.
        This is the transfer that path mapping cannot replace.

        One route, over the wire, for every backend. A second route copied the
        store directory and then the SQLite rows of the builder database
        straight into the local one, when both ends were pynixd's own stores.
        Issue nixidae/nixidae#197 removed it, and it was wrong in four ways:

        - No NAR was written and no hash was checked, so a truncated copy
          registered as valid.
        - The ``Refs`` copy carried only rows whose referrer was a new output,
          and inserted with ``INSERT OR IGNORE ... SELECT``. A reference whose
          path had no row in the destination yet was dropped in silence.
        - It wrote into a running daemon's database behind that daemon's back.
        - It copied ``ultimate`` verbatim, which marked the local store as the
          builder of a path it never built. Nix sets ``ultimate`` in
          ``unix/build/derivation-builder.cc`` alone -- the local builder -- and
          clears it on every copy. A distributed build leaves ``ultimate =
          false`` in the store that receives the output, and the shortcut said
          ``true``.

        ``stream_paths_store_to_store`` has none of those. It asks for the
        closure, so a reference cannot go missing, and it hands each path to
        the destination daemon, which hashes it and registers it itself.
        """
        if not paths:
            return 0
        log.debug(
            "pull_outputs_streaming",
            store_id=store.store_id,
            count=len(paths),
        )
        return await self.stream(
            store, self.local, paths, peer_store_id=store.store_id, direction="in", admit=admit, times=times
        )
