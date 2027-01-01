"""The scheduling of builds on one machine, on a virtual clock. nixidae/nixidae#1813.

Real: the queue and its order, the placer, the ranking, the build limit, the memory rules. Simulated: the clock, the
machine's figures and the builds, which only take time and hold memory. A pass takes no time here, so a result says
"in the next pass" and never "within a second".

The CPU pressure is what the scenario says, not what its builds would cause: how pressure answers to load is not
measured, and a guess would decide the result.
"""

from __future__ import annotations

import heapq
import itertools
import math
import time
from collections import defaultdict
from dataclasses import dataclass, field, replace
from typing import TYPE_CHECKING, Final

import anyio

from nix_daemon_protocol.ids import LOCAL_STORE_ID, RequestId, StoreId
from pynixd.allocator import BuildAllocator, TelemetryStoreRanker
from pynixd.build_queue import BuildQueue
from pynixd.config import PlacementTraceSettings, PressureSettings, StoreRankingSettings
from pynixd.placement_trace import Outcome, PlacementTrace
from pynixd.pressure import BuildLimit
from pynixd.psi import MemInfo, PsiMetric, PsiSnapshot, SystemHealth
from pynixd.scheduler import running_builds
from pynixd.serde import (
    BasicDerivation,
    BuildDerivationRequest,
    BuildDerivationResponse,
    BuildMode,
    BuildResult,
    BuildResultStatus,
    StorePath,
)
from pynixd.small_lane import in_the_lane
from pynixd_store.build_stats import StoreEstimate
from pynixd_store.memory_model import MemoryModel
from tests._conftest.placement import FakeMonitor, FakeStore, NoEstimates, Spawned, fake_placer, options

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Iterable

    import pytest

    from nix_daemon_protocol.ids import BuildId
    from pynixd.build_queue import QueuedBuild
    from pynixd.placement_trace import PlacementDecision
    from pynixd.tracing import BuildTrace

GIB: Final = 2**30
MIB: Final = 2**20

DYNHETZ_RANKING: Final = StoreRankingSettings(
    time_penalty_per_second=50,
    cpu_reference_seconds=5,
    per_core_load=True,
    local_wins_ties=True,
    min_schedule_score=-1_000_000,
)
"""dynhetz's settings on 2026-12-28, less ``explore_share``: one store leaves nothing to explore."""


@dataclass(frozen=True, slots=True)
class Work:
    """One build: what it does, and what its history says of it."""

    name: str
    seconds: float
    arrives: float = 0.0
    client: int = 1
    peak_bytes: int = 100 * MIB
    grows_after: float = 0.0
    """The seconds after its start in which it holds nothing yet. Then it holds its peak until its end."""
    expected_seconds: float | None = None
    """What the history expects; ``None`` with :attr:`known`: what the build does."""
    known: bool = True
    """Whether the build has a history."""
    prefer_local: bool = False
    failed_on: tuple[StoreId, ...] = ()

    @property
    def predicted_seconds(self) -> float | None:
        if not self.known:
            return None
        return self.seconds if self.expected_seconds is None else self.expected_seconds

    def times(self, count: int, *, every: float = 0.0) -> list[Work]:
        """*count* of this build under names of their own, one each *every* seconds."""
        return [replace(self, name=f"{self.name}-{n:04}", arrives=self.arrives + n * every) for n in range(count)]


OTHER: Final = StoreId("other")
"""The builder beside the local store, with :attr:`Simulation.other_seconds`."""


@dataclass(slots=True)
class Ran:
    """What happened to one build."""

    work: Work
    started: float | None = None
    store: StoreId | None = None
    ended: float | None = None
    beside: int = 0
    """The builds that ran on its store when it started."""
    limit: int = 0
    """The store's build limit when it started."""
    held_by: dict[str, float] = field(default_factory=lambda: defaultdict(float))
    """The seconds each reason of the placement trace held it."""

    @property
    def waited(self) -> float:
        return math.inf if self.started is None else self.started - self.work.arrives


@dataclass(frozen=True, slots=True)
class Machine:
    cores: int = 16
    memory_bytes: int = 64 * GIB
    others_bytes: int = 16 * GIB
    """What the machine's other work holds."""
    ceiling: int = 48
    cpu_some: Callable[[float], float] = lambda _now: 0.0
    """PSI ``cpu`` ``some`` ``avg10`` at a time."""
    io_full: float = 0.0
    """PSI ``io`` ``full`` ``avg10``."""


class _Recorder(PlacementTrace):
    """Keeps each decision in memory."""

    def __init__(self) -> None:
        super().__init__(PlacementTraceSettings())
        self.decisions: list[PlacementDecision] = []

    @property
    def enabled(self) -> bool:
        return True

    def record(self, decision: PlacementDecision, build: BuildTrace) -> None:
        del build
        self.decisions.append(decision)


class _Expected(NoEstimates):
    """Each store's estimate of each build, from its history."""

    def __init__(self, other_seconds: float | None) -> None:
        self.other_seconds = other_seconds
        self.measured = False
        """Whether a ``preferLocalBuild`` goes to the other store when the wait for the local one is long."""

    async def transfer_seconds(self, build: QueuedBuild) -> dict[StoreId, float]:
        build.estimates.setdefault(
            LOCAL_STORE_ID, StoreEstimate(inputs_bytes=0, pull_bytes=0, build_ms=build.expected_duration)
        )
        if self.other_seconds is None:
            return {}
        build.estimates.setdefault(
            OTHER,
            StoreEstimate(
                inputs_bytes=0, pull_bytes=0, build_ms=build.expected_duration, setup_seconds=self.other_seconds
            ),
        )
        if self.measured:
            build.inputs_measured.add(OTHER)
        return {OTHER: self.other_seconds}


class _Started(Spawned):
    def __init__(self, start: Callable[[QueuedBuild], None]) -> None:
        super().__init__()
        self.start = start

    def __call__(self, build: QueuedBuild, store: FakeStore) -> None:
        super().__call__(build, store)
        self.start(build)


class Simulation:
    """One store and its clients. :meth:`run` plays the builds and answers what happened to each, by name.

    With *other_seconds*, an idle builder with room for every build stands beside it, and each build costs that many
    seconds more there.
    """

    def __init__(
        self,
        monkeypatch: pytest.MonkeyPatch,
        machine: Machine | None = None,
        *,
        max_jobs: dict[int, int] | None = None,
        ranking: StoreRankingSettings = DYNHETZ_RANKING,
        other_seconds: float | None = None,
    ) -> None:
        self.other_seconds = other_seconds
        self.machine = machine or Machine()
        self.max_jobs = max_jobs or {}
        """Each client's ``max-jobs``; 64 for one not named."""
        self.now = 1_000.0
        self._zero = self.now
        monkeypatch.setattr(time, "monotonic", lambda: self.now)
        self.queue = BuildQueue()
        self.pressure = PressureSettings()
        self.monitor = FakeMonitor()
        self.store = FakeStore(LOCAL_STORE_ID, monitor=self.monitor)
        self.store.cores = self.machine.cores
        self.limit = self.store.build_limit = BuildLimit("local", self.machine.ceiling, self.pressure)
        self.trace = _Recorder()
        stores = {LOCAL_STORE_ID: self.store}
        self.other = FakeStore(OTHER, monitor=FakeMonitor())
        if other_seconds is not None:
            stores[OTHER] = self.other
        self.expected = _Expected(other_seconds)
        self.placer = fake_placer(
            self.queue,
            BuildAllocator(stores, self.store, TelemetryStoreRanker(ranking)),
            _Started(self._start),
            local=self.store,
            stores=stores,
            settings=ranking,
            estimator=self.expected,
        )
        self.placer.trace = self.trace
        self.ran: dict[str, Ran] = {}
        self.limits: list[tuple[float, int]] = []
        """The build limit after each sample."""
        self.lowest_free_bytes = self.machine.memory_bytes
        """The least memory that was free at any time, below 0 where the builds held more than there is."""
        self._work: dict[BuildId, Work] = {}
        self._events: list[tuple[float, int, Callable[[], Awaitable[None]]]] = []
        self._order = itertools.count()
        self._triggered = False
        self._waiting = False

    @property
    def elapsed(self) -> float:
        return self.now - self._zero

    @property
    def running(self) -> int:
        """The count :attr:`builds_running` gives the build limit."""
        return running_builds(self.queue.queue).get(LOCAL_STORE_ID, 0) - in_the_lane(
            self.queue.building, LOCAL_STORE_ID
        )

    @property
    def free_bytes(self) -> int:
        held = sum(self._holds(build) for build in self._running_on(LOCAL_STORE_ID))
        return self.machine.memory_bytes - self.machine.others_bytes - held

    def _holds(self, build: QueuedBuild) -> int:
        work = self._work[build.build_id]
        grown = build.started_at is not None and self.now >= build.started_at + work.grows_after
        return work.peak_bytes if grown else 0

    async def _note_free(self) -> None:
        self.lowest_free_bytes = min(self.lowest_free_bytes, self.free_bytes)

    def _running_on(self, store_id: StoreId | None) -> list[QueuedBuild]:
        return [build for build in self.queue.building if build.assigned_store_id == store_id]

    async def run(self, work: Iterable[Work], *, until: float) -> dict[str, Ran]:
        """Play *work* for *until* seconds."""
        self._at(0.0, self._sample)
        for one in work:
            if one.name in self.ran:
                raise ValueError(f"two builds named {one.name}")
            self.ran[one.name] = Ran(one)
            self._at(one.arrives, self._arrival(one))
        while self._events and self._events[0][0] <= self._zero + until:
            self.now = self._events[0][0]
            while self._events and self._events[0][0] == self.now:
                await heapq.heappop(self._events)[2]()
            if self._triggered:
                self._triggered = False
                await self._pass()
        self._note_gates(self._zero + until)
        return self.ran

    def _at(self, elapsed: float, event: Callable[[], Awaitable[None]]) -> None:
        heapq.heappush(self._events, (self._zero + elapsed, next(self._order), event))

    def _arrival(self, work: Work) -> Callable[[], Awaitable[None]]:
        async def arrive() -> None:
            """As :meth:`Scheduler.build_derivation`: the memory model arrives after the build is in the queue."""
            seconds = work.predicted_seconds
            build_id, _ = await self.queue.enqueue(
                BuildDerivationRequest(
                    drv_path=StorePath(path=f"/nix/store/{len(self._work):032}-{work.name}.drv"),
                    derivation=BasicDerivation(
                        platform="x86_64-linux",
                        builder="",
                        env={"name": work.name} | ({"preferLocalBuild": "1"} if work.prefer_local else {}),
                    ),
                    build_mode=BuildMode.NORMAL,
                ),
                expected_duration=None if seconds is None else int(seconds * 1000),
                from_goal_path=True,
                goal_request_id=RequestId(work.client),
                options=options(self.max_jobs.get(work.client, 64)),
            )
            self._work[build_id] = work
            self.queue.by_id[build_id].store_failures.update(dict.fromkeys(work.failed_on, 1))
            if work.known:
                self.queue.by_id[build_id].memory_model = MemoryModel(work.peak_bytes, 0.0)
            self._triggered = True

        return arrive

    def _start(self, build: QueuedBuild) -> None:
        work = self._work[build.build_id]
        build.started_at = self.now
        ran = self.ran[work.name]
        ran.started = self.elapsed
        ran.store = build.assigned_store_id
        ran.beside = len(self._running_on(ran.store)) - 1
        ran.limit = self.limit.limit
        self._at(self.elapsed + work.grows_after, self._note_free)
        scope = build.worker
        if scope is None:
            raise RuntimeError("the placer started a build with no worker")
        more = self.other_seconds or 0.0 if ran.store == OTHER else 0.0
        self._at(self.elapsed + work.seconds + more, self._end(build, scope))

    def _end(self, build: QueuedBuild, scope: anyio.CancelScope) -> Callable[[], Awaitable[None]]:
        async def end() -> None:
            await self.queue.complete(
                build.build_id, BuildDerivationResponse(result=BuildResult(status=BuildResultStatus.BUILT))
            )
            build.worker_ended(scope)
            self.ran[self._work[build.build_id].name].ended = self.elapsed
            # As at the end of the build's request. Kept, each pass walks every build that ever ran.
            build.holders.clear()
            await self.queue.prune()
            self._triggered = True

        return end

    async def _sample(self) -> None:
        """As :class:`ScheduledStore` takes a sample: the figures stay until the next one."""
        self.monitor.health = SystemHealth(
            psi=PsiSnapshot(
                cpu=PsiMetric(some_avg10=self.machine.cpu_some(self.elapsed)),
                io=PsiMetric(full_avg10=self.machine.io_full),
            ),
            meminfo=MemInfo(mem_total=self.machine.memory_bytes // 1024, mem_available=max(0, self.free_bytes) // 1024),
            cores=float(self.machine.cores),
            held={build.sample_name: self._holds(build) for build in self._running_on(LOCAL_STORE_ID)},
            # Its default holds the real clock, taken when the class was made.
            timestamp=self.now,
        )
        rose = self.limit.observe(self.monitor.health, self.running, self.now)
        self.limits.append((self.elapsed, self.limit.limit))
        self._triggered |= rose or self._waiting
        self._at(self.elapsed + self.pressure.interval, self._sample)

    async def _pass(self) -> None:
        """As :meth:`Scheduler.schedule`."""
        self.placer.pass_id += 1
        pending = await self.queue.get_pending()
        counts = dict.fromkeys(self.placer.stores(), 0) | running_builds(pending)
        waiting = await self.placer.assign([build for build in pending if not build.is_building], counts)
        self._waiting = bool(waiting)

    def _note_gates(self, end: float) -> None:
        """Turn the decisions of each build into the seconds each reason held it."""
        since: dict[str, tuple[float, str]] = {}
        times = {str(build_id): work for build_id, work in self._work.items()}
        for decision in self.trace.decisions:
            ran = self.ran[times[decision.build_id].name]
            at = self._zero + ran.work.arrives + decision.queued_ms / 1000
            if (before := since.pop(decision.build_id, None)) is not None:
                ran.held_by[before[1]] += at - before[0]
            if decision.outcome is Outcome.WAITING:
                since[decision.build_id] = (at, decision.reason or "")
        for build_id, (at, reason) in since.items():
            self.ran[times[build_id].name].held_by[reason] += end - at
