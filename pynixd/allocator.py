"""Store ranking and build allocation for distributed builds."""

from __future__ import annotations

import math
import time
from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import TYPE_CHECKING, Final, Protocol

import structlog

from .config import StoreRankingSettings
from .system_features import PYNIXD_HANDLED_FEATURES, Derived, effective_required_features, pool_asks

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Container, Iterable, Iterator, Mapping, Sequence

    from nix_daemon_protocol.ids import StoreId
    from pynixd_store.build_stats import StoreEstimate
    from pynixd_store.memory_model import MemoryModel

    from .build_queue import QueuedBuild
    from .psi import CpuUtil, DiskSpace, SystemHealth

log = structlog.get_logger(__name__)

SHORT_OF_DISK = "short of disk"
SILENT = "its health samples stopped"
NO_NODE_NOW = "its node takes no pods now"
UNDER_MIN_SCORE = "score under min_schedule_score"
MIB = 1024 * 1024


# The Protocols name what the allocator reads, so the type checker holds a
# test's fake to the same members as `DaemonStore` and `QueuedBuild`. Each
# member is a property: a read-only member accepts a plain attribute of a
# narrower type, as a fake's `monitor = None`.
class Monitor(Protocol):
    @property
    def health(self) -> SystemHealth: ...
    @property
    def silent(self) -> bool: ...
    @property
    def most_room_bytes(self) -> int: ...


class SessionMember(Protocol):
    """What :func:`outside_the_session` reads of a store."""

    @property
    def store_id(self) -> StoreId: ...
    @property
    def session_only(self) -> bool: ...
    @property
    def pool(self) -> str | None: ...


class Steered(SessionMember, Protocol):
    """What :func:`steered_features` reads of a store."""

    @property
    def mandatory_features(self) -> frozenset[str]: ...


class Monitored(Protocol):
    @property
    def monitor(self) -> Monitor | None: ...


class Candidate(Steered, Protocol):
    """What the allocator reads of a store."""

    @property
    def cpu_util(self) -> CpuUtil | None: ...
    @property
    def monitor(self) -> Monitor | None: ...
    @property
    def score_penalty(self) -> float: ...
    @property
    def system_score_penalty(self) -> Mapping[str, float]: ...
    @property
    def priority(self) -> float: ...
    @property
    def is_healthy(self) -> bool: ...
    @property
    def unreachable_wait(self) -> float: ...
    @property
    def reach_failed_at(self) -> float: ...
    def reach_soon(self) -> None: ...
    @property
    def draining(self) -> bool: ...
    @property
    def no_schedule(self) -> bool: ...
    @property
    def last_resort(self) -> bool: ...
    @property
    def last_resort_systems(self) -> frozenset[str]: ...
    @property
    def own_pods(self) -> bool: ...
    @property
    def node_wait(self) -> str | None: ...
    @property
    def disk_full_until(self) -> float: ...
    @property
    def cores(self) -> int | None: ...
    @property
    def build_cores(self) -> int | None: ...
    def supports_derivation(self, system: str, features: set[str], /) -> bool: ...


class Capable(Protocol):
    """A store as far as its platforms and features go."""

    def supports_derivation(self, system: str, features: set[str], /) -> bool: ...


class Placeable(Protocol):
    """What the allocator reads of a build it places."""

    @property
    def request(self) -> Derived: ...
    @property
    def builders(self) -> frozenset[StoreId] | None: ...
    @property
    def pools(self) -> tuple[str, ...]: ...
    @property
    def not_here(self) -> bool: ...
    @property
    def guest_on(self) -> frozenset[StoreId]: ...
    @property
    def no_guest_room_on(self) -> frozenset[StoreId]: ...
    @property
    def external_systems(self) -> frozenset[str]: ...
    @property
    def leaves_machine(self) -> bool: ...
    @property
    def last_resort_from(self) -> float | None: ...
    def is_blacklisted(self, store_id: StoreId, /) -> bool: ...


class Running(Protocol):
    """What :func:`reserved_memory` reads of a build."""

    @property
    def is_building(self) -> bool: ...
    @property
    def assigned_store_id(self) -> StoreId | None: ...
    @property
    def expected_peak_bytes(self) -> int | None: ...
    @property
    def sample_name(self) -> str: ...
    @property
    def only_sends(self) -> bool: ...


@dataclass(frozen=True)
class ScoreBreakdown:
    """Each term of one store's score for one build. Penalties are negative points."""

    cpu_utilization: float | None
    cpu_idle_points: float
    cpu_psi: float | None
    cpu_psi_points: float
    io_psi: float | None
    io_psi_points: float
    unmonitored_points: float
    in_flight: int
    concurrency_points: float
    assigned_this_pass: int
    herd_points: float
    score_penalty: float
    load_score: float
    """The sum of the terms above: what :attr:`min_schedule_score` reads."""
    threshold: float | None
    passed: bool
    transfer_seconds: float | None
    transfer_points: float
    priority: float
    final_score: float
    cpu_scale: float = 1.0
    """The share of the CPU and herd points the order counts; :attr:`cpu_reference_seconds`."""


def score_store(
    store: Candidate,
    settings: StoreRankingSettings,
    in_flight: int,
    assigned_this_pass: int,
    transfer_seconds: float | None,
    expected_seconds: float | None = None,
    expected_build_seconds: float | None = None,
    system: str | None = None,
) -> ScoreBreakdown:
    """Score *store* for one build, term by term.

    *expected_seconds* is the whole build on this store, *expected_build_seconds*
    the build alone wherever it ran; both from history, ``None`` when unknown.
    *system* is the build's, for the store's :attr:`system_score_penalty`.
    """
    penalty = store.score_penalty + (store.system_score_penalty.get(system, 0) if system is not None else 0)
    cpu = store.cpu_util.utilization if store.cpu_util else None
    cpu_idle_points = (1.0 - cpu / 100.0) * settings.cpu_idle_weight if cpu is not None else 0.0
    psi = store.monitor.health.psi if store.monitor else None
    cpu_psi = psi.cpu.some_avg10 if psi else None
    io_psi = psi.io.some_avg10 if psi else None
    # PSI `avg10` is a percent; the division puts it on the CPU figure's scale.
    # Undivided, 0.77 % of IO stall costs 38.5 of the 100 points an idle CPU
    # earns (nixidae/nixidae#1125).
    cpu_psi_points = -cpu_psi / 100.0 * settings.cpu_pressure_penalty if cpu_psi is not None else 0.0
    io_psi_points = -io_psi / 100.0 * settings.io_pressure_penalty if io_psi is not None else 0.0
    monitored = cpu is not None or psi is not None
    unmonitored_points = 0.0 if monitored else -settings.unmonitored_penalty
    cores = store.monitor.health.cores if store.monitor else None
    if settings.per_core_load and cores:
        concurrency_points = -in_flight / cores * settings.cpu_idle_weight
        herd_points = -assigned_this_pass / cores * settings.cpu_idle_weight
    else:
        concurrency_points = -in_flight * settings.concurrency_penalty
        herd_points = -assigned_this_pass * settings.thundering_herd_penalty
    load_score = (
        cpu_idle_points
        + cpu_psi_points
        + io_psi_points
        + unmonitored_points
        + concurrency_points
        + herd_points
        - penalty
    )
    # The time cost orders the stores and never drops one: it is the cost of
    # this build, not the load of the store. Under the threshold, a 366 MB
    # input put every idle builder below 0, and the build waited 20 minutes
    # for a cost that never falls.
    if settings.time_penalty_per_second is not None and expected_seconds is not None:
        cost_seconds: float | None = expected_seconds
        cost_points = -expected_seconds * settings.time_penalty_per_second
    else:
        cost_seconds = transfer_seconds
        cost_points = -(transfer_seconds or 0.0) * settings.transfer_penalty_per_second
    cpu_scale = (
        min(1.0, expected_build_seconds / settings.cpu_reference_seconds)
        if settings.cpu_reference_seconds and expected_build_seconds is not None
        else 1.0
    )
    # The herd term scales too: twenty 0.2 s builds in one pass do not crowd
    # a store the way twenty compiles do.
    ordered_load = load_score - (1.0 - cpu_scale) * (cpu_idle_points + cpu_psi_points + herd_points)
    return ScoreBreakdown(
        cpu_utilization=cpu,
        cpu_idle_points=cpu_idle_points,
        cpu_psi=cpu_psi,
        cpu_psi_points=cpu_psi_points,
        io_psi=io_psi,
        io_psi_points=io_psi_points,
        unmonitored_points=unmonitored_points,
        in_flight=in_flight,
        concurrency_points=concurrency_points,
        assigned_this_pass=assigned_this_pass,
        herd_points=herd_points,
        score_penalty=penalty,
        load_score=load_score,
        threshold=settings.min_schedule_score,
        passed=settings.min_schedule_score is None or load_score >= settings.min_schedule_score or not monitored,
        transfer_seconds=cost_seconds,
        transfer_points=cost_points,
        priority=store.priority,
        final_score=prefer(ordered_load + cost_points, store.priority),
        cpu_scale=cpu_scale,
    )


def prefer(points: float, priority: float) -> float:
    """*points* moved by a store's *priority*: over 1 is always more, under 1 always less, whatever the sign.

    A product alone turns the priority round below zero, where a busy or unmonitored store is
    (nixidae/nixidae#2107). A priority of 0 puts the store last.
    """
    if points >= 0:
        return points * priority
    return points / priority if priority > 0 else -math.inf


@dataclass
class RankedStore[S: Candidate]:
    """A store with its allocation score."""

    store_id: StoreId
    score: float
    store: S
    breakdown: ScoreBreakdown | None = None


@dataclass(frozen=True)
class ExcludedStore:
    """A store that is no candidate for a build, and why."""

    store_id: StoreId
    reason: str
    breakdown: ScoreBreakdown | None = None


class RankedStores[S: Candidate]:
    """Ordered collection of ranked stores, and the stores the ranking left out."""

    def __init__(self, stores: list[RankedStore[S]], excluded: list[ExcludedStore] | None = None) -> None:
        self._stores = stores
        self.excluded = excluded or []

    def __iter__(self) -> Iterator[RankedStore[S]]:
        return iter(self._stores)

    def __len__(self) -> int:
        return len(self._stores)

    def __bool__(self) -> bool:
        return bool(self._stores)

    def sort(self) -> RankedStores[S]:
        """Return a new instance sorted by score descending."""
        return RankedStores(sorted(self._stores, key=lambda s: s.score, reverse=True), self.excluded)


def pick_store[S: Candidate](
    ranked: list[RankedStore[S]],
    local_id: StoreId,
    *,
    local_slot_full: bool,
    prefer_local: PreferLocal | None = None,
) -> RankedStore[S] | None:
    """The store a build goes to, from the ranked stores with room; ``None`` waits.

    ``DerivationBuildingGoal`` at ``derivation-building-goal.cc:606`` builds a
    ``preferLocalBuild`` derivation locally whenever the machine can, and
    ``acquireResources`` waits for a local slot however long that takes. For a
    client on this machine (:attr:`PreferLocal.wait_for_local`) pynixd does the same.

    NIX-DEVIATION (#27): for a client of another machine, "local" is not its
    machine. pynixd waits unless the expected wait passes :attr:`PreferLocal.weight`
    times the best remote's measured delegation seconds; then it delegates
    (#947). With either number unknown it waits, as Nix does. To reverse it,
    measure such builds that went remote and cost more than the wait.
    """
    usable = [candidate for candidate in ranked if candidate.store_id != local_id or not local_slot_full]
    if prefer_local is None:
        return usable[0] if usable else None
    local = next((candidate for candidate in usable if candidate.store_id == local_id), None)
    if local is not None:
        return local
    if prefer_local.wait_for_local:
        return None
    remote = next((candidate for candidate in usable if candidate.store_id != local_id), None)
    if remote is None:
        return None
    remote_seconds = prefer_local.transfer_seconds.get(remote.store_id)
    if remote_seconds is None or prefer_local.wait_seconds is None:
        return None
    return remote if prefer_local.wait_seconds > remote_seconds * prefer_local.weight else None


def explore_store[S: Candidate](
    ranked: Iterable[RankedStore[S]],
    chosen: RankedStore[S],
    local_id: StoreId,
    *,
    local_slot_full: bool,
    share: float,
    draw: float,
    pick: float,
) -> RankedStore[S] | None:
    """A candidate other than *chosen* when *draw* falls under *share*; *pick* in [0, 1) selects which.

    *ranked* is read only after the draw.
    """
    if draw >= share:
        return None
    others = [
        candidate
        for candidate in ranked
        if candidate.store_id != chosen.store_id and (candidate.store_id != local_id or not local_slot_full)
    ]
    return others[int(pick * len(others))] if others else None


@dataclass(frozen=True)
class PreferLocal:
    """What :func:`pick_store` weighs for a ``preferLocalBuild`` derivation the local store can build."""

    wait_seconds: float | None
    """Until the soonest running local build is expected to free its slot."""
    transfer_seconds: Mapping[StoreId, float]
    weight: float
    wait_for_local: bool = False
    """A client on this machine wants it: no delegation while the local store can build it."""


class StoreRanker(ABC):
    """Abstract base for store ranking strategies."""

    def __init__(self, settings: StoreRankingSettings) -> None:
        self.settings = settings

    @abstractmethod
    def rank_stores[S: Candidate](
        self,
        build: Placeable,
        stores: list[S],
        assigned_this_pass: Mapping[StoreId, int],
        running_builds: Mapping[StoreId, int] | None = None,
        transfer_seconds: Mapping[StoreId, float] | None = None,
        estimates: Mapping[StoreId, StoreEstimate] | None = None,
        expected_build_seconds: float | None = None,
    ) -> RankedStores[S]:
        """Score and sort available stores for the given build."""
        ...


class TelemetryStoreRanker(StoreRanker):
    """Ranks stores using telemetry-driven heuristic scoring."""

    def rank_stores[S: Candidate](
        self,
        build: Placeable,
        stores: list[S],
        assigned_this_pass: Mapping[StoreId, int],
        running_builds: Mapping[StoreId, int] | None = None,
        transfer_seconds: Mapping[StoreId, float] | None = None,
        estimates: Mapping[StoreId, StoreEstimate] | None = None,
        expected_build_seconds: float | None = None,
    ) -> RankedStores[S]:
        """Score stores by CPU, pressure, running builds, herd and transfer penalties."""
        ranked: list[RankedStore[S]] = []
        excluded: list[ExcludedStore] = []
        for store in stores:
            estimate = estimates.get(store.store_id) if estimates else None
            terms = score_store(
                store,
                self.settings,
                running_builds.get(store.store_id, 0) if running_builds else 0,
                assigned_this_pass.get(store.store_id, 0),
                transfer_seconds.get(store.store_id) if transfer_seconds else None,
                expected_seconds=estimate.total_seconds() if estimate else None,
                expected_build_seconds=expected_build_seconds,
                system=build.request.derivation.platform,
            )
            if terms.passed:
                ranked.append(RankedStore(store.store_id, terms.final_score, store, terms))
            else:
                excluded.append(ExcludedStore(store.store_id, UNDER_MIN_SCORE, terms))

        return RankedStores(ranked, excluded).sort()


def disk_needed(disk: DiskSpace, settings: StoreRankingSettings) -> int:
    """The free bytes a build needs on *disk*: :attr:`min_free_bytes` over the host's own ``min-free``.

    Under its ``min-free`` a host's Nix collects before its builds go on, so a
    build that takes it there stalls every build on it.
    """
    return disk.floor_bytes + settings.min_free_bytes


def short_of_disk(store: Candidate, settings: StoreRankingSettings, now: float) -> bool:
    """Whether *store* has too little disk for a build. nixidae/nixidae#1013.

    A measured figure decides when the store's monitor has one. A store that
    reports none is held back for a while after a build failed there with
    "No space left on device".
    """
    monitor = store.monitor
    disk = monitor.health.disk if monitor is not None else None
    if disk is not None:
        return disk.free_bytes < disk_needed(disk, settings)
    return now < store.disk_full_until


def never_fits(store: Candidate, settings: StoreRankingSettings) -> bool:
    """Whether the whole disk of *store* is smaller than what a build needs free: no wait gives it the room."""
    disk = store.monitor.health.disk if store.monitor is not None else None
    return disk is not None and disk.total_bytes < disk_needed(disk, settings)


@dataclass(frozen=True, slots=True)
class DiskWait:
    """Why a build that no store takes waits for disk, or fails for it."""

    never_fits: bool
    """Each store short of disk has less disk in all than it needs free, and no other store may come back."""
    text: str


def _needs(disk: DiskSpace, settings: StoreRankingSettings) -> str:
    """What *disk* needs free, in words."""
    margin = f"ranking.min_free_bytes ({settings.min_free_bytes // MIB} MiB)"
    if disk.floor_bytes:
        return f"under its min-free ({disk.floor_bytes // MIB} MiB) plus {margin}"
    return f"under {margin}"


def disk_wait(
    excluded: Sequence[ExcludedStore], stores: Mapping[StoreId, Candidate], settings: StoreRankingSettings
) -> DiskWait | None:
    """The disk verdict of a build that no store takes, when free disk keeps a store out; else ``None``.

    A store held back by its score, its silence or its nodes may come back, so the
    build waits. A disk smaller than it needs free never qualifies: a build
    that waits for it waits forever.
    """
    short = [stores[e.store_id] for e in excluded if e.reason == SHORT_OF_DISK and e.store_id in stores]
    if not short:
        return None
    disks = [(s.store_id, s.monitor.health.disk if s.monitor is not None else None) for s in short]
    sizes = [(store_id, disk) for store_id, disk in disks if disk is not None]
    never_fits = (
        len(sizes) == len(disks)
        and all(disk.total_bytes < disk_needed(disk, settings) for _, disk in sizes)
        and not any(e.reason in (UNDER_MIN_SCORE, SILENT, NO_NODE_NOW) for e in excluded)
    )
    if never_fits:
        details = ", ".join(
            f"{store_id} has {disk.total_bytes // MIB} MiB in all, {_needs(disk, settings)}" for store_id, disk in sizes
        )
        return DiskWait(never_fits=True, text=f"no store has the disk for a build: {details}")
    details = ", ".join(
        f"{store_id} has {disk.free_bytes // MIB} MiB free, {_needs(disk, settings)}"
        if disk
        else f"{store_id} ran out of space"
        for store_id, disk in disks
    )
    return DiskWait(never_fits=False, text=f"waiting for disk space: {details}")


def memory_room(store: Monitored, reserved_bytes: int) -> int | None:
    """The memory the store's builds may use less what its running builds may still grow by (:func:`reserved_memory`);
    ``None`` when unmeasured. The builds' cgroup bounds it (:attr:`SystemHealth.room`)."""
    monitor = store.monitor
    meminfo = monitor.health.room if monitor is not None else None
    if meminfo is None:
        return None
    return meminfo.mem_available * 1024 - reserved_bytes


def reserved_memory(builds: Iterable[Running], stores: Mapping[StoreId, Monitored]) -> dict[StoreId, int]:
    """What the running builds may still grow by, summed per store: the expected peak of each less what it holds.

    What a build holds is missing from the store's available memory, and both are of one sample. A build that the sample
    does not name counts with its whole peak. One that only sends its outputs holds nothing and needs nothing.
    ``docs/design/reserved-memory.md``.
    """
    reserved: dict[StoreId, int] = {}
    for build in builds:
        on = build.assigned_store_id
        if on is None or not build.is_building or build.only_sends or not build.expected_peak_bytes:
            continue
        monitor = store.monitor if (store := stores.get(on)) is not None else None
        held = monitor.health.held.get(build.sample_name, 0) if monitor is not None else 0
        reserved[on] = reserved.get(on, 0) + max(0, build.expected_peak_bytes - held)
    return reserved


@dataclass(frozen=True)
class MemoryFit[S: Candidate]:
    """The candidates with room for a build's expected peak memory, best first."""

    stores: list[RankedStore[S]]
    short: dict[StoreId, str]
    """The candidates left out, each with why."""
    reason: str | None = None
    """Set when no candidate fits and the most room decides instead."""


UNSEEN_ROOM: Final = 8 * 1024 * MIB
"""The room that a build with no history should have. Of 470 first builds of a name on dynhetz, nine in ten peaked under
5.3 GiB. ``docs/design/unseen-builds.md``."""
UNSEEN_MORE_SECONDS: Final = 60.0
"""How much more a delegation of such a build may cost to a store with that room."""
UNSEEN_SETTLES_SECONDS: Final = 60.0
"""How long such a build counts as :data:`UNSEEN_ROOM` on its store. After that, the store's own figure shows what it
holds."""


def small_build(expected_peak_bytes: int, small_bytes: int) -> bool:
    """Whether a build is small enough that the reservations of other builds do not hold it back.

    The one place that decides "small": at most the headroom placement keeps free beside a build. A rule from
    the build history replaces it (nixidae/nixidae#2336).
    """
    return expected_peak_bytes <= small_bytes


def fit_memory[S: Candidate](
    ranked: list[RankedStore[S]],
    expected_peak_bytes: int | None,
    reserved: Mapping[StoreId, int],
    *,
    small_bytes: int = 0,
    placed: Mapping[StoreId, int] | None = None,
) -> MemoryFit[S]:
    """Leave out each candidate whose room is below the build's expected peak.

    A store with no memory figure fits: an unmeasured store is no reason to
    hold a build back. When no candidate fits, every candidate stays, the
    most room first, so a build never waits on an estimate. User's design,
    nixidae/nixidae#1187.

    A build that peaks at most *small_bytes* needs only the free memory less *placed*: the reservations of the
    running builds are what they may still grow by, and a guest test reserved more than its host had free, so
    builds expected at 0 and 104 MiB waited for it for minutes (nixidae/nixidae#2335). *placed*, a part of
    *reserved*, holds the peaks of the builds this pass placed, which the free memory cannot show yet: without it
    each small build of one pass saw the same figure. A larger build counts all of *reserved*.
    """
    if not expected_peak_bytes:
        return MemoryFit(ranked, {})
    counted = (placed or {}) if small_build(expected_peak_bytes, small_bytes) else reserved
    room = {c.store_id: memory_room(c.store, counted.get(c.store_id, 0)) for c in ranked}
    fits = [c for c in ranked if (free := room[c.store_id]) is None or free >= expected_peak_bytes]
    if fits:
        return MemoryFit(
            fits,
            {
                c.store_id: f"{_mib(room[c.store_id])} MiB free for an expected peak of {_mib(expected_peak_bytes)} MiB"
                for c in ranked
                if c not in fits
            },
        )
    most = sorted(ranked, key=lambda c: room[c.store_id] or 0, reverse=True)
    return MemoryFit(
        most,
        {},
        f"no candidate has memory for an expected peak of {_mib(expected_peak_bytes)} MiB; the most room goes first",
    )


def prefer_room[S: Candidate](
    ranked: list[RankedStore[S]],
    room: Mapping[StoreId, int | None],
    seconds: Mapping[StoreId, float],
    takers: Container[StoreId],
    needs: int,
) -> MemoryFit[S]:
    """For a build that the history knows nothing of: when the first of *ranked* is known to have less room than *needs*,
    put the best of *takers* in its place that has that much and costs at most :data:`UNSEEN_MORE_SECONDS` more.

    ``webkitgtk`` ran for 7 hours on a builder with a few GiB, beside an idle one with far more (nixidae/nixidae#2502).
    *seconds* is what a delegation costs beside the build; a store without a price counts as free. With no such taker the
    ranking stays. Else the other stores known to have little room go too, so that no draw to explore takes one.
    """
    low = {c.store_id for c in ranked if (free := room[c.store_id]) is not None and free < needs}
    if not ranked or not low:
        return MemoryFit(ranked, {})
    first = ranked[0]
    if first.store_id in low:
        most = seconds.get(first.store_id, 0.0) + UNSEEN_MORE_SECONDS
        better = next(
            (
                c
                for c in ranked
                if c.store_id in takers
                and c.store_id not in low
                and room[c.store_id] is not None
                and seconds.get(c.store_id, 0.0) <= most
            ),
            None,
        )
        if better is None:
            return MemoryFit(ranked, {})
        first = better
    return MemoryFit(
        [first, *(c for c in ranked if c is not first and c.store_id not in low)],
        {
            store_id: f"{_mib(max(0, room[store_id] or 0))} MiB free for a build with no history, which may need more"
            for store_id in low
        },
    )


FREE_CORES_BYTES: Final = 256 * MIB
"""A build gets each core that raises its expected peak by no more than this in all, whatever the room. At one core it took
10 times as long, and held its memory as long. ``docs/design/reserved-memory.md``."""


@dataclass(frozen=True)
class CoreChoice:
    """The cores a build gets on its store, and the peak memory reserved for it there."""

    cores: int | None
    """The cap sent to the builder; ``None`` leaves it to the client's ``cores`` and the store's own."""
    peak_bytes: int | None


def choose_cores(
    model: MemoryModel | None,
    room_bytes: int | None,
    store_cores: int | None,
    client_cores: int | None,
    hard_ceiling: int | None,
    most_memory: int | None = None,
) -> CoreChoice:
    """The most cores whose expected peak fits *room_bytes*, at most the store's, the client's and *hard_ceiling*. Never
    fewer than :data:`FREE_CORES_BYTES` over its peak at 1 core gives: to take those away saves next to no memory.

    *hard_ceiling* is sent whatever the choice: a kill's, or the cores the store's Nix declares, which the client's
    ``cores`` would otherwise override on the builder. Without a model or a room, it alone. A build that fits at no
    count still starts: placement gave it the store with the most room. nixidae/nixidae#1558, #1568. With a model, more
    client cores than the store has are capped too: the memory is reserved for the store's. *most_memory* is the build's
    own limit: it never holds more, so more is neither its room nor reserved for it.
    """
    if room_bytes is not None and model is not None:
        room_bytes = max(room_bytes, model.peak(1) + FREE_CORES_BYTES)
    room_bytes = at_most(room_bytes, most_memory) if room_bytes is not None else most_memory
    ceiling = min((c for c in (store_cores, client_cores, hard_ceiling) if c), default=None)
    if model is None:
        return CoreChoice(hard_ceiling, None)
    too_many = client_cores is not None and ceiling is not None and client_cores > ceiling
    sent = ceiling if too_many else hard_ceiling
    if room_bytes is None or ceiling is None:
        return CoreChoice(sent, at_most(model.peak(ceiling or 1), most_memory))
    cores = model.most_cores_within(room_bytes, ceiling) or 1
    return CoreChoice(None if cores == ceiling and sent is None else cores, at_most(model.peak(cores), most_memory))


def unseen_room(limit: int | None) -> int:
    """The room for a build with no history, whose own memory limit is *limit*: it never holds more."""
    return min(UNSEEN_ROOM, limit or UNSEEN_ROOM)


def at_most(count: int | None, limit: int | None) -> int | None:
    """*count*, or *limit* when that is less; ``None`` stays unknown."""
    return count if count is None or limit is None else min(count, limit)


def _mib(count: int | None) -> int:
    return (count or 0) // MIB


def outside_the_session(store: SessionMember, build: Placeable) -> str | None:
    """Why remote *store* is not one of the stores *build* may use, or ``None`` (``pynixd/session_builders.py``)."""
    if store.pool is not None and store.pool in build.pools:
        return None
    if build.builders is not None:
        return None if store.store_id in build.builders else "not one of the client's builders"
    return "another client's builder" if store.session_only else None


def outside_its_reach(store: SessionMember, build: Placeable, *, local: bool) -> str | None:
    """Why *build* may not use *store* at all, or ``None``: :func:`outside_the_session`, and for the *local* store
    :attr:`Reach.not_here <pynixd.reach.Reach.not_here>`."""
    if local:
        return "the client or a rule keeps the build off this host" if build.not_here else None
    return outside_the_session(store, build)


def waived_features(store: Steered, features: set[str]) -> set[str]:
    """*features*, plus those that naming the pool of *store* waives (:func:`pool_asks`)."""
    return features | (store.mandatory_features - pool_asks(store.mandatory_features, named=True))


def steered_features(store: Steered, build: Placeable, features: set[str]) -> set[str]:
    """*features*, plus those that naming a pool waives (:func:`pool_asks`), for a builder of a pool the client named, or
    a machine that takes *build* as a guest (:mod:`~pynixd.sharing`)."""
    if store.pool is not None and (store.pool in build.pools or store.store_id in build.guest_on):
        return waived_features(store, features)
    return features


def builds_externally(build: Placeable) -> bool:
    """An external builder of the local store takes *build* before the platform and feature checks
    (``derivation-building-goal.cc:343``)."""
    return build.request.derivation.platform in build.external_systems


def can_build_here(platform: str, features: set[str], local: Capable | None, external_systems: frozenset[str]) -> bool:
    """Whether the local store could ever build a derivation of *platform* that needs *features*, or an external
    builder of it could.

    A capability, not a placement: health, draining and the queue do not count. *features* are the effective
    ones (:func:`effective_required_features`). *external_systems* are the systems the local store's external
    builders take (:func:`builds_externally`). The goal asks this before the build exists, to let the inputs of a
    build that must go elsewhere wait (``docs/design/deferred-inputs.md``).
    """
    if local is None:
        return False
    if platform in external_systems:
        return True
    return local.supports_derivation(platform, features)


async def can_build_locally(
    platform: str,
    features: set[str],
    local: Capable | None,
    external_systems: Callable[[], Awaitable[frozenset[str]]] | None,
) -> bool:
    """:func:`can_build_here`, reading *external_systems* only when the local store's own platforms say no.

    Every derivation with inputs asks this, so the usual answer must cost one synchronous check: reading the
    external builders reads the Nix configuration.
    """
    if can_build_here(platform, features, local, frozenset()):
        return True
    if external_systems is None:
        return False
    return can_build_here(platform, features, local, await external_systems())


NO_GUEST_ROOM = "has no room now, and a build without a rule does not wait for a machine that a client's rule rented"


class TakesBuilds(Protocol):
    """What :func:`takes_no_build_now` reads of a store."""

    @property
    def no_schedule(self) -> bool: ...
    @property
    def node_wait(self) -> str | None: ...


def takes_no_build_now(store: TakesBuilds) -> bool:
    """Whether placement gives *store* no build now: it takes none at all, or its node takes no pods.

    A build that each other store failed does not wait for such a store: a cordon can last for days.
    nixidae/nixidae#2343.
    """
    return store.no_schedule or store.node_wait is not None


def may_leave_the_regular_stores(build: Placeable, now: float) -> bool:
    """Whether a build pod may take *build* beside regular stores that can build it: it outgrew the memory of one, or
    each has been blocked for too long (:attr:`QueuedBuild.last_resort_from`)."""
    return build.leaves_machine or (build.last_resort_from is not None and now >= build.last_resort_from)


def incapable_reason(store: Candidate, build: Placeable, features: set[str], *, local: bool = False) -> str | None:
    """Why *store* cannot take *build* at all, or ``None`` when it can. *local*: *store* is the local store."""
    if not store.is_healthy:
        return "unhealthy"
    if store.draining:
        return "draining"
    if store.no_schedule:
        return "no_schedule"
    if not (local and builds_externally(build)) and not store.supports_derivation(
        build.request.derivation.platform, steered_features(store, build, features)
    ):
        if store.store_id in build.no_guest_room_on:
            return NO_GUEST_ROOM
        return "lacks the system or a required feature"
    if build.is_blacklisted(store.store_id):
        return "failed this build too often"
    if store.node_wait is not None:
        return NO_NODE_NOW
    return None


def is_last_resort(store: Candidate, platform: str) -> bool:
    """Whether *store* builds *platform* only when no regular store can."""
    return store.last_resort or platform in store.last_resort_systems


class BuildAllocator[S: Candidate]:
    """Orchestrates ranking and selection of stores for builds."""

    def __init__(
        self,
        stores: dict[StoreId, S],
        local_store: S | None,
        ranker: StoreRanker,
    ) -> None:
        self.stores = stores
        self.local_store = local_store
        self.ranker = ranker

    def add_store(self, store: S) -> None:
        """Register a store that arrived after construction.

        The mapping passed in holds the stores of scheduler start; a dynamic
        store (a reverse builder dialling in) never lands in it unless
        somebody puts it there. Without this the allocator ranks a snapshot
        while the scheduler filters the live set, so a compatible builder
        reads as "compatible, keep waiting" for ever. Issue #79.
        """
        self.stores[store.store_id] = store

    def discard_store(self, store_id: StoreId) -> None:
        """Forget a removed store, so no pass ranks a closed connection."""
        self.stores.pop(store_id, None)

    def rank_stores(
        self,
        build: Placeable,
        assigned_this_pass: Mapping[StoreId, int],
        running_builds: Mapping[StoreId, int] | None = None,
        transfer_seconds: Mapping[StoreId, float] | None = None,
        estimates: Mapping[StoreId, StoreEstimate] | None = None,
        expected_build_seconds: float | None = None,
    ) -> RankedStores[S]:
        """Rank stores for a build using the injected ranker."""
        build_features = effective_required_features(build.request)

        # The local store is a candidate like the others. The sort is stable,
        # so its place in this list decides a tie: last by default, as when it
        # was only a fallback (nixidae/nixidae#1001), first with
        # `local_wins_ties`.
        here = [] if self.local_store is None else [self.local_store]
        local_id = None if self.local_store is None else self.local_store.store_id
        remotes = [store for store_id, store in self.stores.items() if store_id != local_id]
        excluded: list[ExcludedStore] = []
        capable: list[S] = []
        settings = self.ranker.settings
        order = [*here, *remotes] if settings.local_wins_ties else [*remotes, *here]
        for store in order:
            local = store is self.local_store
            reason = outside_its_reach(store, build, local=local) or incapable_reason(
                store, build, build_features, local=local
            )
            if reason is None:
                capable.append(store)
            else:
                excluded.append(ExcludedStore(store.store_id, reason))
        # A last-resort store is a candidate only when no other store can
        # build this at all; load and disk do not count. nixidae/nixidae#1018.
        # Build pods also take a build that something keeps off the others for too long. A borrowed machine does not:
        # that is offload.
        platform = build.request.derivation.platform
        now = time.monotonic()

        def waits(store: S) -> bool:
            return is_last_resort(store, platform) and not (store.own_pods and may_leave_the_regular_stores(build, now))

        if any(not is_last_resort(store, platform) and not never_fits(store, settings) for store in capable):
            excluded += [
                ExcludedStore(store.store_id, "last resort, and another store can build it")
                for store in capable
                if waits(store)
            ]
            capable = [store for store in capable if not waits(store)]
        candidates: list[S] = []
        for store in capable:
            if short_of_disk(store, settings, now):
                excluded.append(ExcludedStore(store.store_id, SHORT_OF_DISK))
            elif store.monitor is not None and store.monitor.silent:
                excluded.append(ExcludedStore(store.store_id, SILENT))
            else:
                candidates.append(store)

        ranked = self.ranker.rank_stores(
            build,
            candidates,
            assigned_this_pass,
            running_builds,
            transfer_seconds,
            estimates,
            expected_build_seconds,
        )
        return RankedStores(list(ranked), [*excluded, *ranked.excluded])

    @staticmethod
    def strip_handled_features(build: QueuedBuild) -> None:
        """Remove pynixd-handled features from ``requiredSystemFeatures``.

        Only strips features that pynixd has actually resolved. If the
        derivation still has CA or dynamic outputs, those features are
        kept so the allocator can correctly match stores.

        This prevents sending unresolved CA/dynamic derivations to stores
        whose builders don't support the corresponding protocol operations.
        """

        features = build.request.derivation.required_system_features
        stripped = features & PYNIXD_HANDLED_FEATURES
        if not stripped:
            return

        # Only strip features that the derivation no longer needs
        # (i.e., they were actually resolved by the resolver).
        still_ca = any(o.is_ca for o in build.request.derivation.outputs.values())
        still_dynamic = any(o.is_dynamic_output for o in build.request.derivation.outputs.values())
        if still_ca:
            stripped.discard("ca-derivations")
        if still_dynamic:
            stripped.discard("dynamic-derivations")

        if not stripped:
            return
        remaining = features - stripped
        build.request.derivation.set_required_system_features(remaining)
        log.debug(
            "stripped_handled_features",
            build_id=build.build_id,
            stripped=sorted(stripped),
            remaining=sorted(remaining),
        )
