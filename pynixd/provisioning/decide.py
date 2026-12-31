"""What a provisioner launches and terminates, from the queue and the instances it holds. nixidae/nixidae#1198.

Pure: the provisioner loop reads the queue and its instance table, calls
:func:`decide`, and does what the :class:`Decision` says.

A waiting build counts against the first pool, in configuration order, that
can build it. One that names several pools counts against the first of them
that has a machine for it (:func:`assigned`). A pool launches enough instances to give each waiting build a
slot, less the slots of instances still booting or idle, up to its maximum.
An instance under an interruption notice gives no slot: a replacement starts
before it ends. So does one that lacks what a waiting build needs (:attr:`Held.retiring`). An instance that a build
gave up on gives no slot to that build only (:attr:`Want.gave_up`). An idle instance is terminated once it has been idle for as
long as it took to boot, within the pool's :attr:`idle_seconds` and
:attr:`idle_max_seconds`, and no build waits that it can take. It ends at once when its pool is full and the
builds that wait all gave up on it. One stuck booting past
:attr:`launch_timeout` is terminated too.

A pool with a :attr:`claim_weight` also launches for its backlog: the builds it
takes, queued or waiting on their inputs (:func:`backlog_machines`). It keeps
the machines the backlog pays for, idle or not.

A single-use pool's instance takes one build. Once it has, it gives no slot
but still counts against the pool's maximum, and it is terminated as soon as
that build ends, whether or not builds wait: a build that waits needs a new
instance, not this one.

An instance that still works for its pool after its builds (:attr:`Held.works_until`) is not at its end, whatever
ends it otherwise, and it counts against the pool's maximum.

A guest (:mod:`~pynixd.sharing`) holds a slot, but the machine is there for the builds with a rule. So one of those
waits :attr:`Pool.pressure_wait` for the guest's end before it counts as short of a slot (:attr:`Want.waited`).
"""

from __future__ import annotations

import math
from collections import Counter
from dataclasses import dataclass, field
from enum import StrEnum
from typing import TYPE_CHECKING, Final

from ..config import ImpureCachePluginSpec
from ..system_features import pool_asks

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence, Set

    from nix_daemon_protocol.ids import BuildId, StoreId

    from ..config import ProvisioningPoolSettings


OVERDUE_SECONDS: Final = 60.0
"""How long after the time of its notice a machine may still be there before pynixd ends it."""


class InstanceState(StrEnum):
    PENDING = "pending"
    """Launched; its builder has not registered yet."""
    RUNNING = "running"
    """Its builder is registered and takes builds."""


class EndReason(StrEnum):
    IDLE = "idle"
    LAUNCH_TIMEOUT = "launch-timeout"
    DISCONNECTED = "disconnected"
    """Its builder left; its token admits no second registration."""
    NO_CAPACITY = "no-capacity"
    LAUNCH_FAILED = "launch-failed"
    ORPHAN = "orphan"
    """Live when this pynixd started: its builder lost the pynixd that admitted it."""
    SHUTDOWN = "shutdown"
    USED = "used"
    """A single-use instance ran its build."""
    GONE = "gone"
    """The provider ended it without a notice, or its boot failed."""
    INTERRUPTED = "interrupted"
    """It ended after a notice of its provider."""
    LACKING = "lacking"
    """A build waited that it cannot take: for a feature or system its pool names and it did not prove
    (nixidae/nixidae#2170), or after the build failed on it too often (nixidae/nixidae#2411)."""


@dataclass(frozen=True, slots=True)
class Pool:
    """One kind of machine a provider starts."""

    name: str
    systems: frozenset[str]
    features: frozenset[str] = frozenset()
    mandatory_features: frozenset[str] = frozenset()
    pressure_wait: float = 0.0
    """Seconds a build held by a busy store waits before it counts."""
    max_instances: int = 1
    min_instances: int = 0
    slots: int = 1
    """Builds one instance takes at once."""
    idle_seconds: float = 300.0
    idle_max_seconds: float | None = None
    launch_timeout: float = 600.0
    """Seconds an instance may stay pending before it is given up."""
    single_use: bool = False
    """Each instance takes one build, then ends."""
    claim_weight: float | None = None
    """Boots of an instance a build must be expected to run for this pool to claim it; :func:`claiming_pool`."""
    boot_seconds: float = 60.0
    """The boot :attr:`claim_weight` prices before one is measured."""
    unknown_build_seconds: float = 30.0
    """What the backlog counts for a build with no history; :func:`backlog_machines`."""
    launch_ahead_seconds: float = 0.0
    """How long a build whose inputs are still to come counts as one that waits; :func:`~pynixd.provisioning.demand.early_wants`."""
    housekeeping_seconds: float = 0.0
    """How long after its last build an instance may work for the pool. 0: it does no such work."""

    def idle_limit(self, boot_seconds: float | None) -> float:
        """How long an instance that took *boot_seconds* to register may idle: its boot, within the pool's bounds."""
        limit = max(boot_seconds or 0.0, self.idle_seconds)
        return limit if self.idle_max_seconds is None else min(limit, self.idle_max_seconds)

    def builds(self, want: Want) -> bool:
        """Whether a builder of this pool takes *want*. A build that names other pools never comes here, and one that
        names this pool needs fewer of its :attr:`mandatory_features` (:func:`pool_asks`)."""
        named = self.name in want.pools
        return (
            want.system in self.systems
            and want.features <= self.features
            and (named or not want.pools)
            and pool_asks(self.mandatory_features, named=named) <= want.features
            and (want.held_for is None or want.held_for >= self.pressure_wait)
        )


def results_from(settings: ProvisioningPoolSettings) -> int | None:
    """From which size the pool's machines put a result into their bucket; ``None`` when they put none there."""
    return next(
        (
            plugin.bucket.publish_from
            for plugin in settings.derivation_plugins
            if isinstance(plugin, ImpureCachePluginSpec) and plugin.bucket is not None and plugin.bucket.publish_from
        ),
        None,
    )


def housekeeping_seconds(settings: ProvisioningPoolSettings) -> float:
    """The pool's :attr:`~ProvisioningPoolSettings.housekeeping_seconds`, when its machines have a bucket for results."""
    return settings.housekeeping_seconds if results_from(settings) is not None else 0.0


def pool_of(settings: ProvisioningPoolSettings) -> Pool:
    return Pool(
        name=settings.name,
        systems=frozenset(settings.systems),
        features=frozenset(settings.all_features),
        mandatory_features=frozenset(settings.all_mandatory_features),
        pressure_wait=settings.pressure_wait,
        max_instances=settings.max_instances,
        min_instances=settings.min_instances,
        slots=settings.slots,
        idle_seconds=settings.idle_seconds,
        idle_max_seconds=settings.idle_max_seconds,
        launch_timeout=settings.launch_timeout,
        single_use=settings.single_use,
        claim_weight=settings.claim_weight,
        boot_seconds=settings.boot_seconds,
        unknown_build_seconds=settings.unknown_build_seconds,
        launch_ahead_seconds=settings.launch_ahead_seconds,
        housekeeping_seconds=housekeeping_seconds(settings),
    )


@dataclass(frozen=True, slots=True)
class Want:
    """One build that waits for a store."""

    system: str
    features: frozenset[str] = frozenset()
    held_for: float | None = None
    """For a build a busy store holds, seconds since it was queued; None when no store can take it."""
    pools: tuple[str, ...] = ()
    """The pools that the build's client or a rule named, the first choice first; empty is any pool whose features it
    meets."""
    alone: bool = False
    """The build takes a whole machine: its client's rule says ``share = false``."""
    waited: float | None = None
    """For a build that a client's rule sends to a pool, seconds since it was queued."""
    gave_up: frozenset[StoreId] = frozenset()
    """The builders the build failed on too often: their free slots are none for it. nixidae/nixidae#2411."""
    build_id: BuildId | None = field(default=None, compare=False)


@dataclass(frozen=True, slots=True)
class Held:
    """One instance the provisioner holds, as its table and the scheduler know it."""

    id: str
    pool: str
    state: InstanceState
    launched_at: float
    builds: int = 0
    """Builds it runs now."""
    guests: int = 0
    """Those of them that are guests (:mod:`~pynixd.sharing`)."""
    full: bool = False
    """It takes no more builds, whatever its slots: the build there has it alone."""
    idle_since: float | None = None
    """When its last build ended, or its builder registered; None while it builds. A guest (:mod:`~pynixd.sharing`) does
    not count, so a machine with a build can have one."""
    notice: float | None = None
    """When an interruption ends it: the earliest time that anybody named."""
    free_when_interrupted: bool = False
    """Its provider takes less for it when the interruption ends it than when pynixd does."""
    boot_seconds: float | None = None
    """From launch to registration; None while pending. It includes the provider's launch call and,
    for a CI job, its queue time."""
    used: bool = False
    """A single-use instance that has taken its build."""
    retiring: bool = False
    """It lacks what a waiting build needs: it takes no more builds, and ends once it holds none."""
    store_id: StoreId | None = None
    """Its builder's store, which :attr:`Want.gave_up` names."""
    works_until: float | None = None
    """It runs no build and works for its pool, or has not said yet that it does not: until when that keeps it."""


@dataclass(frozen=True, slots=True)
class Decision:
    launch: dict[str, int] = field(default_factory=dict)
    """Instances to launch, by pool."""
    terminate: dict[str, EndReason] = field(default_factory=dict)
    """Instances to end, by id."""


def choices(pools: Sequence[Pool], want: Want) -> list[Pool]:
    """The pools that may start a machine for *want*, the first choice first. One that names no pool has one choice, the
    first in configuration order."""
    able = [pool for pool in pools if pool.builds(want)]
    return sorted(able, key=lambda pool: want.pools.index(pool.name)) if want.pools else able[:1]


def assigned(
    pools: Sequence[Pool],
    waiting: Sequence[Want],
    held: Sequence[Held],
    now: float,
    cooling: Set[str] = frozenset(),
) -> list[Pool | None]:
    """For each of *waiting*, the pool that it counts against; ``None`` for one that no pool builds.

    Of its :func:`choices`: the first with room for it on a machine that is up or boots, else the first that may start
    one, else the first. A pool in *cooling* starts none now. Each build takes its room from the others, and the builds
    with one choice go first. Without the first question, a pool whose back-off ends would start a machine beside the one
    that another pool boots for the same build.
    """
    options = [choices(pools, want) for want in waiting]
    found = [some[0] if some else None for some in options]
    if all(len(some) < 2 for some in options):
        return found
    machines = {pool.name: [one for one in held if one.pool == pool.name and _lasts(pool, one, now)] for pool in pools}
    slots = {one.id: free_slots(pool, one) for pool in pools for one in machines[pool.name]}
    lent = {one.id: one.guests for ones in machines.values() for one in ones}
    with_room = {name: [one for one in ones if slots[one.id] or lent[one.id]] for name, ones in machines.items()}
    startable = {
        pool.name: 0
        if pool.name in cooling
        else pool.max_instances - len(machines[pool.name]) - working_last(pool, held, now)
        for pool in pools
    }
    planned = dict.fromkeys(startable, 0)
    """The free slots of the machines that the builds before make their pool start."""

    def takes_room(pool: Pool, want: Want) -> bool:
        least = pool.slots if want.alone else 1
        patient = want.waited is not None and want.waited < pool.pressure_wait
        for one in with_room[pool.name]:
            if one.store_id in want.gave_up and one.store_id is not None:
                continue
            if slots[one.id] + (lent[one.id] if patient else 0) >= least:
                from_guests = max(least - slots[one.id], 0)
                slots[one.id] -= least - from_guests
                lent[one.id] -= from_guests
                return True
        if planned[pool.name] >= least:
            planned[pool.name] -= least
            return True
        return False

    def starts_one(pool: Pool, want: Want) -> bool:
        if startable[pool.name] <= 0:
            return False
        startable[pool.name] -= 1
        planned[pool.name] += 0 if want.alone else pool.slots - 1
        return True

    for index in sorted(range(len(waiting)), key=lambda index: len(options[index])):
        want = waiting[index]
        found[index] = next(
            (pool for ask in (takes_room, starts_one) for pool in options[index] if ask(pool, want)), found[index]
        )
    return found


def attribute(
    pools: Sequence[Pool],
    waiting: Sequence[Want],
    held: Sequence[Held] = (),
    now: float = 0.0,
    cooling: Set[str] = frozenset(),
) -> Counter[str]:
    """How many of *waiting* count against each pool (:func:`assigned`)."""
    return Counter(pool.name for pool in assigned(pools, waiting, held, now, cooling) if pool is not None)


def without_slot(pool: Pool, wants: Sequence[Want], held: Sequence[Held]) -> int:
    """How many slots *wants* lack in *held*, when none takes a slot of a builder it gave up on. One that wants a machine
    :attr:`~Want.alone` takes, or lacks, all its slots. One that has not :attr:`~Want.waited` long takes a guest's slot too.

    The builds that gave up on most choose first, as they have the fewest slots to choose from, and those that want a whole
    machine before the others.
    """
    free = {one.id: free_slots(pool, one) for one in held}
    lent = {one.id: one.guests for one in held}
    gave_up = Counter(store_id for want in wants for store_id in want.gave_up)
    if not gave_up and not any(want.alone for want in wants) and not any(lent.values()):
        return max(len(wants) - sum(free.values()), 0)

    def patient(want: Want) -> bool:
        return want.waited is not None and want.waited < pool.pressure_wait

    short = 0
    for want in sorted(wants, key=lambda want: (want.alone, len(want.gave_up), not patient(want)), reverse=True):
        least = pool.slots if want.alone else 1
        usable = [
            one
            for one in held
            if one.store_id not in want.gave_up and free[one.id] + (lent[one.id] if patient(want) else 0) >= least
        ]
        if not usable:
            short += least
            continue
        # One that others gave up on goes first: the rest stay for those builds.
        taken = max(
            usable, key=lambda one: (free[one.id] >= least, 0 if one.store_id is None else gave_up[one.store_id])
        )
        empty = min(least, free[taken.id])
        free[taken.id] -= empty
        lent[taken.id] -= least - empty
    return short


def claiming_pool(
    pools: Sequence[Pool],
    want: Want,
    expected_seconds: float | None,
    boots: Mapping[str, float],
    taken: Mapping[str, int],
    cooling: Set[str],
    free: Set[str],
) -> str | None:
    """The pool that keeps *want* off every store outside it, or None. nixidae/nixidae#1736.

    The first of its :func:`choices` claims a build expected to run at least
    :attr:`claim_weight` of its boots: the measured one in *boots*, else :attr:`boot_seconds`. A build of unknown length
    is short. A pool in *cooling* may not launch now, and one whose builds and claims in *taken* fill every
    slot of :attr:`max_instances` has no machine to give: neither claims, so the build goes elsewhere at once.

    A pool in *free* claims any build, short or not: one of its registered machines ranks for the build and has
    a free slot, so a machine the pool pays for takes work before the stores outside it, and the build waits
    for no boot. nixidae/nixidae#1740. Of several choices the first in *free* counts,
    else the first that has a machine to give.
    """
    some = choices(pools, want)
    if (up := next((pool for pool in some if pool.name in free), None)) is not None:
        return None if up.claim_weight is None else up.name
    pool = next(
        (
            pool
            for pool in some
            if pool.name not in cooling and taken.get(pool.name, 0) < pool.max_instances * pool.slots
        ),
        None,
    )
    if pool is None or pool.claim_weight is None or expected_seconds is None:
        return None
    boot = boots.get(pool.name, pool.boot_seconds)
    return pool.name if expected_seconds >= pool.claim_weight * boot else None


@dataclass(frozen=True, slots=True)
class Backlog:
    """The builds a pool's machines would take, and the stores outside the pool that take them now."""

    known_seconds: float = 0.0
    """The expected seconds of the builds with history."""
    unknown: int = 0
    """Builds with no history."""
    slots: int = 0
    """Build slots of the stores outside the pool that take these builds."""

    def seconds(self, pool: Pool) -> float:
        return self.known_seconds + self.unknown * pool.unknown_build_seconds


def backlog_machines(pool: Pool, backlog: Backlog, boot: float) -> int:
    """How many of *pool*'s machines *backlog* pays for. nixidae/nixidae#1740.

    A machine pays when the backlog, spread over every slot, keeps it busy for :attr:`claim_weight` boots: the
    largest n with ``seconds / (slots + n * pool.slots) >= claim_weight * boot``, up to :attr:`max_instances`. Builds
    each too short to claim a machine (:func:`claiming_pool`) pay for one together. A pool without a weight
    launches for no backlog.
    """
    if pool.claim_weight is None:
        return 0
    paid = (backlog.seconds(pool) / (pool.claim_weight * boot) - backlog.slots) / pool.slots
    return min(max(math.floor(paid), 0), pool.max_instances)


def free_slots(pool: Pool, one: Held) -> int:
    """The builds *one* can still take: all its slots while it boots, none once a single-use one is used."""
    if one.state is InstanceState.PENDING:
        return pool.slots
    if one.full or (pool.single_use and one.used):
        return 0
    return max(pool.slots - one.builds, 0)


def _lasts(pool: Pool, one: Held, now: float) -> bool:
    """Whether *one* stays for builds that wait: it is not about to end, and ended by nothing that :func:`decide` sees."""
    overdue = one.state is InstanceState.PENDING and now - one.launched_at > pool.launch_timeout
    spent = pool.single_use and one.used and one.builds == 0
    return not (overdue or spent or one.retiring or one.notice is not None)


def working_last(pool: Pool, held: Sequence[Held], now: float) -> int:
    """How many of the pool's instances take no more builds and stay for their own work: each one has a place of
    :attr:`~Pool.max_instances`. One under a notice has none, as its replacement starts before it ends."""
    return sum(
        one.pool == pool.name and one.works_until is not None and one.notice is None and not _lasts(pool, one, now)
        for one in held
    )


def _idle(one: Held) -> bool:
    return (
        one.state is InstanceState.RUNNING
        and one.builds == 0
        and one.idle_since is not None
        and one.works_until is None
    )


def decide(
    pools: Sequence[Pool],
    waiting: Sequence[Want],
    held: Sequence[Held],
    now: float,
    paid: Mapping[str, int] | None = None,
    cooling: Set[str] = frozenset(),
) -> Decision:
    """*paid*: by pool, the machines its backlog pays for (:func:`backlog_machines`). *cooling*: the pools that start no
    machine now; the caller holds back what is decided for one."""
    demand: dict[str, list[Want]] = {}
    for want, counts_for in zip(waiting, assigned(pools, waiting, held, now, cooling), strict=True):
        if counts_for is not None:
            demand.setdefault(counts_for.name, []).append(want)
    paid = paid or {}
    launch: dict[str, int] = {}
    terminate: dict[str, EndReason] = {}
    for pool in pools:
        mine = [one for one in held if one.pool == pool.name]
        wants = demand.get(pool.name, [])
        for one in mine:
            if one.state is InstanceState.PENDING and now - one.launched_at > pool.launch_timeout:
                terminate[one.id] = EndReason.LAUNCH_TIMEOUT
            elif one.notice is not None and now >= one.notice + OVERDUE_SECONDS:
                terminate[one.id] = EndReason.INTERRUPTED
            elif one.notice is not None and one.free_when_interrupted:
                continue
            elif one.retiring:
                # Before `used`, which a drained single-use one is too: this end counts for the back-off.
                if _idle(one):
                    terminate[one.id] = EndReason.LACKING
            elif pool.single_use and one.used and one.builds == 0 and one.works_until is None:
                terminate[one.id] = EndReason.USED
        lasting = [one for one in mine if _lasts(pool, one, now)]
        short_of_slots = without_slot(pool, wants, lasting)
        useless = [one for one in lasting if _idle(one) and all(one.store_id in want.gave_up for want in wants)]
        if short_of_slots and useless and len(lasting) >= pool.max_instances:
            terminate[useless[0].id] = EndReason.LACKING
            lasting.remove(useless[0])
        need = max(math.ceil(short_of_slots / pool.slots), paid.get(pool.name, 0) - len(lasting))
        room = pool.max_instances - len(lasting) - working_last(pool, held, now)
        short = max(pool.min_instances - len(lasting), 0)
        count = max(min(max(need, short), room), 0)
        if count:
            launch[pool.name] = count
        spare = len(lasting) - max(pool.min_instances, paid.get(pool.name, 0))
        idle = sorted(
            (
                one
                for one in useless
                if one.id not in terminate
                and one.idle_since is not None
                and now - one.idle_since >= pool.idle_limit(one.boot_seconds)
            ),
            key=lambda one: one.idle_since or 0.0,
        )
        for one in idle[: max(spare, 0)]:
            terminate[one.id] = EndReason.IDLE
    return Decision(launch=launch, terminate=terminate)
