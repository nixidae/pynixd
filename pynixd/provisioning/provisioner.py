"""The provisioner: launches builders for waiting builds and ends the ones it no longer needs. nixidae/nixidae#1198.

Each step reads the builds the last scheduling pass left without a store,
the instances in ``PynixdProvisionedInstance``, and asks :func:`decide`. A launch
writes its row before the provider is called, so a pynixd that dies in
between finds the row at its next start and ends the machine.

A launched machine gets a :class:`JoinTicket` as its user data. Its builder dials
the reverse acceptor and registers by the ticket's token, once: the
acceptor calls :meth:`join`, and :meth:`left` when the builder goes. A builder that
left cannot come back, so its machine ends.

Each step also lists this owner's machines. A machine under an
interruption notice gives no slot, so :func:`decide` launches its replacement,
and its builder drains until :data:`NOTICE_MARGIN` before the notice ends: the
builds that do not finish go back to the queue. A machine the provider
ended ends its row.

Each pool names its provider, so one pynixd can launch EC2 machines for
one pool and macOS machines for another. A row records its provider's
name, and that provider ends the row's machine.

At start, every row still live and every machine tagged with this
pynixd's owner is an orphan: its builder's token was for the pynixd that
died. At shutdown the provisioner ends every machine it holds.
"""

from __future__ import annotations

import contextlib
import dataclasses
import functools
import hashlib
import secrets
import socket
import time
from datetime import UTC, datetime
from typing import TYPE_CHECKING

import anyio
import structlog

from nix_daemon_protocol.ids import StoreId
from pynixd_store.database import DatabaseError
from pynixd_store.provisioning_tables import PENDING

from ..coming_builders import PROVISIONED_PREFIX
from ..psi import HousekeepingState
from ..reverse_server import Admitted
from ..state_models import ProvisionedRow
from ..terms import TERM_FEATURES
from .decide import (
    Decision,
    EndReason,
    Held,
    InstanceState,
    Pool,
    Want,
    assigned,
    backlog_machines,
    choices,
    claiming_pool,
    decide,
    free_slots,
    pool_of,
    results_from,
    working_last,
)
from .demand import (
    backlogs,
    counts,
    demand_of,
    early_wants,
    is_between_passes,
    launchable,
    reaches_pools,
    want_of,
    wants,
)
from .proof import PoolProof
from .provider import INSTANCE_TAG, OWNER_TAG, POOL_TAG, MachineState, NoCapacity, ProviderError, StillHeld
from .ticket import JoinTicket, Lease

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Awaitable, Callable, Mapping, Sequence, Set

    from anyio.abc import TaskGroup

    from nix_daemon_protocol.ids import BuildId
    from pynixd_store.provisioning_tables import InstanceRow, ProvisioningTables

    from ..build_queue import QueuedBuild
    from ..builders import Builder
    from ..config import ProvisioningSettings
    from ..psi import SystemHealth
    from ..scheduler import Scheduler
    from .provider import Machine, Provider

log = structlog.get_logger(__name__)

EARLY_END_WORDS: Mapping[EndReason, str] = {
    EndReason.GONE: "was ended by its provider",
    EndReason.INTERRUPTED: "was taken back by its provider",
    EndReason.DISCONNECTED: "lost its connection",
    EndReason.LAUNCH_TIMEOUT: "did not join in time",
    EndReason.LACKING: "could not take the build",
}
"""Ends that say the machine did not do its job, as a client reads them: each one doubles the pool's wait before its next
launch. The first :attr:`EndReason.INTERRUPTED` one does not: it says nothing of the pool."""
BACKOFF_CEILING = 600.0
SHUTDOWN_SECONDS = 30.0
"""How long ending every machine at shutdown may take; the next start ends what is left."""
DRAIN_SECONDS = 300.0
"""How long the end of a machine waits for a build that still runs there."""
NOTICE_MARGIN = 10.0
"""Seconds before a notice ends that the drain stops waiting: the builds still running
go back to the queue while the builder can still answer."""
WAITS = "waits for a machine of pool "
"""How each reason of this module starts, as a client reads it."""
WAITS_FOR_ANY = "waits for a free builder, or for a machine of pool "
"""The same for a build that another store takes too, when all of them are busy."""
HEARD_AFTER = 1.0
"""How long after a machine's last build its word that it is done counts: a machine says that it works before it
answers the build, on another channel of the same connection."""
LATE_BOOTS = 1.5
"""After how many expected boots a machine that has not joined is late. Of 112 machines that joined on dynhetz by
2026-12-29, 53 took longer than the one before them in their pool, and 5 took 1.5 times as long."""


@dataclasses.dataclass(frozen=True, slots=True)
class Coming:
    """A launched machine that has not joined."""

    pool: str
    launched_at: float
    expected: float
    """The boot expected at its launch, in seconds. It stays, so that a client reads one estimate and not each new one."""
    timeout: float
    """The pool's :attr:`~pynixd.provisioning.decide.Pool.launch_timeout`."""

    @property
    def late_at(self) -> float:
        return self.launched_at + LATE_BOOTS * self.expected

    def late(self, now: float) -> bool:
        return now > self.late_at

    def words(self, now: float) -> str:
        """What a client reads. A client that joins the build later reads the same line again, so it names the time of
        the launch and no time that is left."""
        launched = datetime.fromtimestamp(self.launched_at, UTC).strftime("%H:%M:%S UTC")
        if not self.late(now):
            return f"one started at {launched}, and should take builds about {self.expected:.0f} seconds after that"
        return (
            f"the one that started at {launched} takes longer than the {self.expected:.0f} seconds expected, "
            f"and pynixd ends it after {self.timeout:.0f}"
        )


@dataclasses.dataclass(slots=True)
class AfterBuilds:
    """What the provisioner knows of a machine's work after its builds. It lives from the machine's join to its end."""

    last_end: float
    """When its last build ended, a guest too, or when it joined. The end of the build's worker sets it, not a step that sees
    the machine empty: a step can start before the build ends, and one that hangs sees no short build at all."""
    word: HousekeepingState | None
    """What it said last. A machine that says at its registration that it does such work starts as one that works, until
    its first sample. ``None``: it does no such work, or is older than it."""
    heard_at: float
    runs: int = 0
    """Its builds whose worker has not ended."""


@dataclasses.dataclass(slots=True)
class Notice:
    """An interruption that the provider announced for one machine."""

    heard_at: float
    ends_at: float
    """The earliest end that anybody named. No word without an end takes it back."""


def token_sha256(token: str) -> str:
    return hashlib.sha256(token.encode()).hexdigest()


def store_id_of(instance_id: str) -> StoreId:
    return StoreId(f"{PROVISIONED_PREFIX}{instance_id}")


def boot_seconds(row: InstanceRow) -> float | None:
    """From launch to registration, or None before it registered."""
    if row.registered_at_ms is None:
        return None
    return (row.registered_at_ms - row.launched_at_ms) / 1000


class Provisioner:
    def __init__(
        self,
        settings: ProvisioningSettings,
        providers: Sequence[Provider],
        tables: ProvisioningTables,
        scheduler: Scheduler,
        remove_store: Callable[[StoreId, float], Awaitable[None]],
        controller_key: str | None,
        clock: Callable[[], float] = time.time,
        *,
        enforce_sandbox: bool = False,
    ) -> None:
        self._settings = settings
        self._providers = {provider.name: provider for provider in providers}
        self._pool_providers = {pool.name: pool.provider or settings.provider for pool in settings.pools}
        if missing := set(self._pool_providers.values()) - set(self._providers):
            raise ValueError(f"provisioning: no provider {sorted(missing)} for the pools that name it")
        if enforce_sandbox and (open_ := [pool.name for pool in settings.pools if pool.allow_no_chroot]):
            raise ValueError(
                f"provisioning: pools {open_} have allow_no_chroot, and this pynixd's store has enforce_sandbox"
            )
        self._tables = tables
        self._scheduler = scheduler
        self._remove_store = remove_store
        """With how long to wait for the builds that still run there."""
        self._controller_key = controller_key
        self._clock = clock
        """Wall clock: the rows outlive the process."""
        self._enforce_sandbox = enforce_sandbox
        """The local store's setting, which each machine's store takes too; the acceptor refuses one without it."""
        self._predicted = {pool.name: pool_of(pool) for pool in settings.pools}
        """Each pool as its settings predict it."""
        self._proofs = {name: PoolProof(pool) for name, pool in self._predicted.items()}
        """What each pool's machines proved. In memory: a restart predicts the settings' list again."""
        self.pools = list(self._predicted.values())
        """Each pool as its machines let it be predicted now (:mod:`.proof`)."""
        self._launched_at: dict[StoreId, float] = {}
        """When each machine that joins now was launched, from :meth:`join` to :meth:`_joined_store`."""
        self._retiring: set[str] = set()
        """Machines that end because a waiting build needs what they lack."""
        self._templates = {pool.name: pool.template for pool in settings.pools}
        self._plugins = {
            pool.name: [spec.model_dump(mode="json", exclude_none=True) for spec in pool.derivation_plugins]
            for pool in settings.pools
        }
        """By pool, the plugin specs its tickets carry, as the installer reads them."""
        self._fetch_fixed_inputs_from = {pool.name: pool.fetch_fixed_inputs_from for pool in settings.pools}
        self._keeps_results = frozenset(pool.name for pool in settings.pools if pool.keeps_results)
        self._deferred_optimise = {pool.name: pool.deferred_optimise for pool in settings.pools}
        self._no_chroot = frozenset(pool.name for pool in settings.pools if pool.allow_no_chroot)
        self.owner = settings.owner or socket.gethostname()
        self._wake = anyio.Event()
        self._idle_since: dict[str, float] = {}
        self._after: dict[StoreId, AfterBuilds] = {}
        self._ending: set[str] = set()
        self._counts_for: dict[BuildId, str] = {}
        """The pool that each build of the last step counts against (:func:`assigned`)."""
        self._cooldown: dict[str, float] = {}
        """Pools that may not launch yet, and when they may: the provider refused, or machines ended early."""
        self._early_ends: dict[str, int] = {}
        """Early ends by pool since its last machine ended idle (:data:`EARLY_END_WORDS`)."""
        self._early_end_reason: dict[str, EndReason] = {}
        """Why the last machine of a pool ended early; absent since a launch."""
        self._refused: dict[str, str] = {}
        """Why the last launch of a pool failed, as its clients read it; absent since a launch."""
        self._early_end_at: dict[str, float] = {}
        """When each pool's last early end was that lengthened its wait."""
        self._boots: dict[str, float] = {}
        """The boot of each pool's last machine to register: what :meth:`Scheduler.claim` prices."""
        self._coming: dict[str, Coming] = {}
        """By instance, the machines that boot. This process launched each one: :meth:`reconcile` ends the others."""
        self._paid_before: dict[str, int] = {}
        """What the last step's backlog paid for, by pool: a change is logged."""
        self._notices: dict[str, Notice] = {}
        """By instance, each machine that its provider takes back."""
        self._free_when_interrupted: set[str] = set()
        """The machines that a list of their provider named so once: one list that fails does not change it."""
        self._end_notices: dict[str, str] = {}
        """By instance, where the machine finds its notice itself."""
        self._interrupted_at: dict[str, float] = {}
        """By pool, when the first notice came since a machine of it did its job. A machine launched from then on, as the
        replacement is, that is taken back too counts as an early end."""
        self._draining: dict[str, anyio.CancelScope] = {}
        """The drain of each machine with a notice, which ends :data:`NOTICE_MARGIN` before the machine."""
        self._results_from = {pool.name: results_from(pool) for pool in settings.pools}
        self._group: TaskGroup | None = None
        self._seen: list[tuple[InstanceRow, Held]] = []
        """What the last step read, for :meth:`report`."""
        self.launches_held = False
        """Set while a hand-over runs: a machine launched now would be one the successor ends as an orphan."""

    def wake(self) -> None:
        self._wake.set()

    def attach(self) -> None:
        """Tell the scheduler what the pools take: which builds may wait for a machine, and which must."""
        # Not the feature union in `add_dynamic_features`: that ignores `mandatory_features` and named pools, so a
        # build no pool takes would wait forever and a steered one would fail at once.
        self._scheduler.launchable = lambda build: launchable(self.pools, build)
        single_use = frozenset(pool.name for pool in self.pools if pool.single_use)
        self._scheduler.single_use = lambda store: store.pool in single_use
        self._scheduler.claim = self.claim
        self._scheduler.pool_store_added = self._joined_store
        self._scheduler.pool_build = self._pool_build
        self._scheduler.pool_refusals = self.refusals
        self._scheduler.placer.sharing.takes_guests = self._takes_guests
        weighted = any(pool.claim_weight is not None for pool in self.pools)
        self._scheduler.estimator.needs_build_estimates = weighted
        self._scheduler.ahead.enabled = weighted
        self._scheduler.ahead.early_pools = frozenset(pool.name for pool in self.pools if pool.launch_ahead_seconds)
        self._scheduler.ahead.on_early = self.wake

    def claim(
        self,
        build: QueuedBuild,
        expected_seconds: float | None,
        taken: Mapping[str, int],
        free: Set[str],
    ) -> str | None:
        """The pool whose machine *build* waits for, or None; :func:`claiming_pool`, with this provisioner's state."""
        if self.launches_held or not counts(build):
            return None
        now = self._clock()
        cooling = self._cooling(now)
        held = [one for _, one in self._seen]
        # A machine that takes no more builds and still works has a place that no other can have.
        taken = {pool.name: taken.get(pool.name, 0) + working_last(pool, held, now) * pool.slots for pool in self.pools}
        return claiming_pool(self.pools, want_of(build), expected_seconds, self._boots, taken, cooling, free)

    def _cooling(self, now: float) -> frozenset[str]:
        """The pools in their back-off: they start no machine at *now*."""
        return frozenset(pool for pool, until in self._cooldown.items() if until > now)

    async def run(self) -> None:
        self.attach()
        self._scheduler.trigger()
        self._scheduler.pass_listeners.append(self.wake)
        await self.reconcile()
        try:
            async with self.tasks():
                while True:
                    with anyio.move_on_after(await self._step()):
                        await self._wake.wait()
                    self._wake = anyio.Event()
        finally:
            self._scheduler.pass_listeners.remove(self.wake)
            with anyio.CancelScope(shield=True):
                with anyio.move_on_after(SHUTDOWN_SECONDS):
                    for row in await self._tables.live():
                        await self._end(row, EndReason.SHUTDOWN)
                for provider in self._providers.values():
                    await provider.close()

    @contextlib.asynccontextmanager
    async def tasks(self) -> AsyncIterator[None]:
        """The group the drains run in; :meth:`step` starts none outside it."""
        async with anyio.create_task_group() as group:
            self._group = group
            try:
                yield
            finally:
                self._group = None
                group.cancel_scope.cancel()

    async def reconcile(self) -> None:
        """End every machine a previous run of this pynixd left."""
        for row in await self._tables.live():
            await self._end(row, EndReason.ORPHAN)
        for provider in self._providers.values():
            try:
                machines = await provider.machines({OWNER_TAG: self.owner})
            except ProviderError:
                log.warning("provisioning_reconcile_list_failed", provider=provider.name, exc_info=True)
                continue
            for machine in machines:
                if not machine.gone:
                    log.info("provisioning_orphan_terminated", provider=provider.name, provider_id=machine.provider_id)
                    await self._terminate(provider, machine.provider_id)

    async def _step(self) -> float:
        """:meth:`step`, or a heartbeat's wait when the store database refuses.

        Contention on ``db.sqlite`` is expected under a burst of builds, and a
        loop that raises ends the daemon (nixidae/nixidae#1582). A step that
        stops part way leaves what a crash leaves: each row is written before
        its provider call, and the next step reads every row again.
        """
        try:
            return await self.step()
        except DatabaseError:
            log.warning("provisioning_step_failed", exc_info=True)
            return self._settings.heartbeat

    async def step(self) -> float:
        """Launch and end what :func:`decide` says; answer how long until a timer could change the answer."""
        now = self._clock()
        self._predict(now)
        rows = await self._tables.live()
        listed = await self._listed()
        await self._end_untracked(listed, {row.id for row in rows})
        converging = await self._converge(listed)
        machines = {machine.tags[INSTANCE_TAG]: machine for _, machine in listed if INSTANCE_TAG in machine.tags}
        for row in list(rows):
            machine = machines.get(row.id)
            if row.provider_id is not None and machine is not None and machine.state is MachineState.ENDED:
                if machine.error is not None:
                    # Else a builder that fails at start shows only as a `gone` row, launched again and again.
                    log.warning("provisioning_machine_failed", instance=row.id, pool=row.pool, error=machine.error)
                await self._end(row, EndReason.GONE)
                rows.remove(row)
        held = [self._held(row, now, machines.get(row.id)) for row in rows]
        self._seen = list(zip(rows, held, strict=True))
        for row, one in zip(rows, held, strict=True):
            if one.notice is not None:
                # It goes before it takes a build; `decide` launches another.
                self._coming.pop(row.id, None)
                self._drain(row, one.notice)
        queue = self._scheduler.queue
        no_candidate = self._scheduler.no_candidate
        busy = self._scheduler.held_by_pressure - no_candidate
        waiting = wants(
            (
                build
                for build in queue.queue
                if build.build_id in no_candidate or build.build_id in busy or is_between_passes(build)
            ),
            busy,
            time.monotonic(),
        )
        if early := self._scheduler.ahead.early:
            queued = {str(build.request.drv_path) for build in queue.queue if not build.is_done}
            queued |= {str(build.request.drv_path) for build in queue.building}
            waiting += early_wants(self.pools, early, queued, time.monotonic())
        cooling = self._cooling(now)
        firsts = list(zip(waiting, assigned(self.pools, waiting, held, now, cooling), strict=True))
        held = [self._retire(row, one, firsts) for row, one in zip(rows, held, strict=True)]
        self._seen = list(zip(rows, held, strict=True))
        self._counts_for = {
            want.build_id: pool.name
            for want, pool in zip(waiting, assigned(self.pools, waiting, held, now, cooling), strict=True)
            if pool is not None and want.build_id is not None
        }
        decision = decide(self.pools, waiting, held, now, self._paid(), cooling)
        by_id = {row.id: row for row in rows}
        for instance_id, reason in decision.terminate.items():
            await self._end(by_id[instance_id], reason)
        for pool_name, count in decision.launch.items():
            if self.launches_held:
                break
            if self._cooldown.get(pool_name, 0.0) > now:
                if (ended := self._early_end_reason.get(pool_name)) is not None:
                    await self._tell_waiting(
                        pool_name, f"the last one {EARLY_END_WORDS[ended]}, and the next one comes later"
                    )
                elif (refused := self._refused.get(pool_name)) is not None:
                    # A build that came since, or one that read of a machine which another build then took.
                    await self._tell_waiting(pool_name, refused)
                continue
            for _ in range(count):
                self._early_end_reason.pop(pool_name, None)
                self._refused.pop(pool_name, None)
                if not await self._launch(pool_name, now):
                    # From now, not from the start of the step: a launch that ran into its limit took longer than this.
                    self._cool(pool_name, self._clock() + self._settings.heartbeat)
                    break
                await self._tell_coming(pool_name)
        for pool in self.pools:
            await self._tell_coming(pool.name)
        await self._tell_full(decision, waiting, held)
        until = self._until_next(held, now)
        return until if converging is None else min(until, converging)

    def _paid(self) -> dict[str, int]:
        """By pool, the machines its backlog pays for (:func:`backlog_machines`). nixidae/nixidae#1740."""
        weighted = [pool for pool in self.pools if pool.claim_weight is not None]
        if not weighted:
            return {}
        stores = list(self._scheduler.stores.values())
        slots = {
            pool.name: sum(
                store.build_slots
                for store in stores
                if store.pool != pool.name
                and store.is_healthy
                and any(store.supports_derivation(system, set()) for system in pool.systems)
            )
            for pool in weighted
        }
        found = backlogs(
            self.pools, self._scheduler.queue.queue, self._scheduler.ahead.tallies(), slots, self._counts_for
        )
        paid = {
            pool.name: backlog_machines(pool, found[pool.name], self._boots.get(pool.name, pool.boot_seconds))
            for pool in weighted
        }
        for pool in weighted:
            if paid[pool.name] != self._paid_before.get(pool.name, 0):
                backlog = found[pool.name]
                log.info(
                    "provisioning_backlog_pays",
                    pool=pool.name,
                    machines=paid[pool.name],
                    seconds=round(backlog.seconds(pool)),
                    unknown=backlog.unknown,
                    slots=backlog.slots,
                    ahead=len(self._scheduler.ahead),
                )
        self._paid_before = paid
        return paid

    async def live_count(self) -> int:
        """Machines whose row is live: launched and not yet ended."""
        return len(await self._tables.live())

    def report(self) -> list[ProvisionedRow]:
        """The machines the last step saw, for ``pynixd state``."""
        now = self._clock()
        pools = {pool.name: pool for pool in self.pools}
        return [
            ProvisionedRow(
                id=row.id,
                pool=row.pool,
                state=str(one.state),
                store=row.store_id,
                provider_id=row.provider_id,
                age_s=round(now - one.launched_at, 1),
                builds=one.builds,
                shares=None if one.store_id is None else self._scheduler.placer.sharing.answer(one.store_id),
                idle_s=None if one.idle_since is None else round(now - one.idle_since, 1),
                notice_s=None if one.notice is None else round(one.notice - now, 1),
                boot_s=None if one.boot_seconds is None else round(one.boot_seconds, 1),
                idle_limit_s=None
                if one.boot_seconds is None or one.pool not in pools
                else round(pools[one.pool].idle_limit(one.boot_seconds), 1),
                housekeeping=None if (after := self._after.get(store_id_of(row.id))) is None else after.word,
            )
            for row, one in self._seen
        ]

    async def _listed(self) -> list[tuple[Provider, Machine]]:
        """This owner's machines, with the provider that listed each; none of a provider that does not answer."""
        found: list[tuple[Provider, Machine]] = []
        for provider in self._providers.values():
            try:
                listed = await provider.machines({OWNER_TAG: self.owner})
            except ProviderError:
                log.warning("provisioning_list_failed", provider=provider.name, exc_info=True)
                continue
            found.extend((provider, machine) for machine in listed)
        return found

    async def _converge(self, listed: Sequence[tuple[Provider, Machine]]) -> float | None:
        """Have each provider bring its live machines to what their launch asked; the soonest it wants to look again."""
        waits: list[float] = []
        for provider in self._providers.values():
            live = [machine for owner, machine in listed if owner is provider and not machine.gone]
            if not live:
                continue
            try:
                wait = await provider.converge(live)
            except ProviderError:
                log.warning("provisioning_converge_failed", provider=provider.name, exc_info=True)
                wait = self._settings.heartbeat
            if wait is not None:
                waits.append(wait)
        return min(waits, default=None)

    async def _end_untracked(self, listed: Sequence[tuple[Provider, Machine]], tracked: Set[str]) -> None:
        """Terminate each machine of this owner that no live row tracks.

        A row is written before its launch, so no machine of a launch in flight is untracked. One is left when
        a terminate failed after its row ended, or when a launch that never answered was not found by its tag.
        Without this, only the next start's :meth:`reconcile` or the builder's own idle guard ended it.
        """
        for provider, machine in listed:
            if machine.gone or machine.tags.get(INSTANCE_TAG) in tracked:
                continue
            log.warning(
                "provisioning_untracked_terminated",
                provider=provider.name,
                instance=machine.tags.get(INSTANCE_TAG),
                provider_id=machine.provider_id,
            )
            await self._terminate(provider, machine.provider_id)

    def _drain(self, row: InstanceRow, notice: float) -> None:
        """Give the machine no new build from this moment on, and bring what it holds here. Called again, only the earlier
        end counts."""
        store_id = store_id_of(row.id)
        # A machine that registers now has no store yet: the pass that its store asks for wakes the next step.
        if self._group is None or (store := self._scheduler.stores.get(store_id)) is None:
            return
        seconds = max(notice - self._clock() - NOTICE_MARGIN, 0.0)
        ends = anyio.current_time() + seconds
        if (until := self._draining.get(row.id)) is not None:
            until.deadline = min(until.deadline, ends)
            return
        log.info("provisioning_draining", instance=row.id, seconds=round(seconds, 1))
        until = self._draining[row.id] = anyio.CancelScope(deadline=ends)
        store.draining = True
        self._group.start_soon(functools.partial(self._scheduler.drain_store, store_id, until=until))
        self._group.start_soon(self._scheduler.bring_held, store_id, self._results_from.get(row.pool))

    def _notice(self, instance_id: str, said: float | None, now: float) -> float | None:
        """When the machine ends, after somebody said *said*: the earliest end that anybody named."""
        known = self._notices.get(instance_id)
        if said is not None:
            if known is None:
                known = self._notices[instance_id] = Notice(now, said)
                log.info("provisioning_notice", instance=instance_id, seconds=round(said - now, 1))
            known.ends_at = min(known.ends_at, said)
        return None if known is None else known.ends_at

    def _held(self, row: InstanceRow, now: float, machine: Machine | None) -> Held:
        store_id = store_id_of(row.id)
        if machine is not None and machine.free_when_interrupted:
            self._free_when_interrupted.add(row.id)
        there = [build for build in self._scheduler.queue.building if build.assigned_store_id == store_id]
        pending = row.state == PENDING
        # Outputs a build left there are the next build's inputs (docs/design/deferred-outputs.md).
        holding = self._scheduler.queue.holds.holding(store_id)
        if pending or holding or not all(build.guest for build in there):
            self._idle_since.pop(row.id, None)
            idle_since = None
        else:
            idle_since = self._idle_since.setdefault(row.id, now)
        return Held(
            id=row.id,
            store_id=store_id,
            pool=row.pool,
            state=InstanceState.PENDING if pending else InstanceState.RUNNING,
            launched_at=row.launched_at_ms / 1000,
            builds=len(there),
            guests=sum(build.guest for build in there),
            full=any(build.placed_share is False for build in there),
            idle_since=idle_since,
            notice=self._notice(row.id, None if machine is None else machine.notice, now),
            free_when_interrupted=row.id in self._free_when_interrupted,
            boot_seconds=boot_seconds(row),
            used=self._used(store_id),
            works_until=self._works_until(row, now),
        )

    def _works_until(self, row: InstanceRow, now: float) -> float | None:
        """:attr:`Held.works_until`. A machine whose samples stopped counts by its last word."""
        after = self._after.get(store_id_of(row.id))
        pool = next((pool for pool in self.pools if pool.name == row.pool), None)
        if after is None or after.word is None or pool is None or not pool.housekeeping_seconds:
            return None
        if after.runs:
            return now + pool.housekeeping_seconds
        if after.word is HousekeepingState.DONE and after.heard_at >= after.last_end + HEARD_AFTER:
            return None
        until = after.last_end + pool.housekeeping_seconds
        return until if now < until else None

    def _pool_build(self, store_id: StoreId, change: int) -> None:
        """A build's worker started on a store (1), or ended there (-1)."""
        if (after := self._after.get(store_id)) is not None:
            after.runs += change
            after.last_end = self._clock()

    def _heard(self, store_id: StoreId, health: SystemHealth) -> None:
        """Take what a sample says of the machine's end, and of its work after its builds."""
        if (after := self._after.get(store_id)) is None:
            return
        if health.ends_in is not None:
            self._heard_of_the_end(store_id, health.ends_in)
        before, after.word, after.heard_at = after.word, health.housekeeping, self._clock()
        if after.word is HousekeepingState.WORKING:
            return
        if before is HousekeepingState.WORKING and health.housekeeping_said:
            log.info("provisioning_housekeeping", store_id=store_id, said=health.housekeeping_said)
        if any(one.store_id == store_id and one.works_until is not None for _, one in self._seen):
            self.wake()

    def _heard_of_the_end(self, store_id: StoreId, seconds: float) -> None:
        instance_id, now = store_id.removeprefix(PROVISIONED_PREFIX), self._clock()
        is_news = instance_id not in self._notices
        self._notice(instance_id, now + seconds, now)
        if is_news:
            # Now, and not at the next step: a pass in between would place a build there.
            if (store := self._scheduler.stores.get(store_id)) is not None:
                store.draining = True
            self.wake()

    def _takes_guests(self, store_id: StoreId) -> bool:
        """Whether a guest may still start on the machine: not past its idle time, which a guest does not renew."""
        one = next((one for _, one in self._seen if one.store_id == store_id), None)
        pool = None if one is None else next((pool for pool in self.pools if pool.name == one.pool), None)
        if one is None or pool is None or pool.single_use or one.notice is not None:
            return False
        return one.idle_since is None or self._clock() - one.idle_since < pool.idle_limit(one.boot_seconds)

    def _retire(self, row: InstanceRow, one: Held, firsts: Sequence[tuple[Want, Pool | None]]) -> Held:
        """*one*, retiring when a waiting build of its pool needs what its machine lacks. *firsts*: the waiting builds, each
        with its pool.

        A machine that lacks a feature no build waits for stays, and takes the builds it can.
        """
        if one.state is not InstanceState.RUNNING or one.pool not in self._proofs:
            return one
        if row.id not in self._retiring:
            store_id = store_id_of(row.id)
            proof = self._proofs[one.pool]
            if all(pool is None or pool.name != one.pool or proof.takes(store_id, want) for want, pool in firsts):
                return one
            log.info("provisioning_retiring", instance=row.id, pool=row.pool, builds=one.builds)
            self._retiring.add(row.id)
            if (builder := self._scheduler.stores.get(store_id)) is not None:
                builder.draining = True
        return dataclasses.replace(one, retiring=True)

    def _used(self, store_id: StoreId) -> bool:
        """Whether the scheduler stopped a single-use builder taking builds (:attr:`Scheduler.single_use`)."""
        builder = self._scheduler.stores.get(store_id)
        return builder is not None and builder.used

    def _until_next(self, held: list[Held], now: float) -> float:
        pools = {pool.name: pool for pool in self.pools}
        deadlines = [self._settings.heartbeat]
        for one in held:
            pool = pools.get(one.pool)
            if pool is None:
                continue
            if one.state is InstanceState.PENDING:
                deadlines.append(one.launched_at + pool.launch_timeout - now)
            elif one.idle_since is not None and not one.builds:
                deadlines.append(one.idle_since + pool.idle_limit(one.boot_seconds) - now)
            if one.works_until is not None:
                deadlines.append(one.works_until - now)
        deadlines.extend(one.late_at - now for one in self._coming.values())
        deadlines.extend(at - now for proof in self._proofs.values() if (at := proof.next_change(now)) is not None)
        # One that is past gives no deadline: it would end every wait at once. A machine that something keeps is past its
        # idle time at each step.
        return min(left for left in deadlines if left >= 0) + 0.05

    async def _launch(self, pool_name: str, now: float) -> bool:
        if not any(one.pool == pool_name for one in self._coming.values()):
            # Only a build that read nothing of a machine: at a pool with none free, each try would print this again.
            await self._tell(pool_name, "pynixd asks for one now", only_first=True)
        instance_id = f"{pool_name}-{secrets.token_hex(4)}"
        token = secrets.token_urlsafe(32)
        provider = self._providers[self._pool_providers[pool_name]]
        await self._tables.record_launch(
            instance_id, pool_name, provider.name, token_sha256(token), at_ms=int(now * 1000)
        )
        # The prediction, not the narrowed pool: a machine that never declares a feature can never prove it back.
        pool = self._predicted[pool_name]
        ticket = JoinTicket(
            token=token,
            acceptor_host=self._settings.acceptor_host,
            acceptor_port=self._settings.acceptor_port,
            controller_key=self._controller_key,
            # Not the features of terms: the machine says itself which it can hold. An installer that is older than the term
            # would declare what it cannot do.
            system_features=sorted(pool.features - TERM_FEATURES),
            max_jobs=pool.slots,
            derivation_plugins=self._plugins[pool_name],
            deferred_optimise=self._deferred_optimise[pool_name],
            enforce_sandbox=self._enforce_sandbox,
            only_no_chroot=pool_name in self._no_chroot,
        )
        tags = {OWNER_TAG: self.owner, INSTANCE_TAG: instance_id, POOL_TAG: pool_name}
        # Before the call: a machine can join while the call, or the write after it, still runs.
        self._coming[instance_id] = Coming(
            pool_name, now, self._boots.get(pool_name, pool.boot_seconds), pool.launch_timeout
        )
        again = f"; pynixd tries again every {self._settings.heartbeat:.0f} seconds"
        try:
            machine = await provider.launch(self._templates[pool_name], tags, ticket.model_dump_json())
        except NoCapacity as error:
            self._coming.pop(instance_id, None)
            log.info("provisioning_no_capacity", pool=pool_name, error=str(error))
            why = (
                "the last one still holds its disk"
                if isinstance(error, StillHeld)
                else "its provider has none free now"
            )
            self._refused[pool_name] = f"{why}{again}"
            await self._tell_waiting(pool_name, self._refused[pool_name])
            await self._tables.ended(instance_id, EndReason.NO_CAPACITY, at_ms=self._ms())
            return False
        except ProviderError:
            self._coming.pop(instance_id, None)
            log.warning("provisioning_launch_failed", pool=pool_name, exc_info=True)
            self._refused[pool_name] = f"the launch failed, and pynixd's log has the error{again}"
            await self._tell_waiting(pool_name, self._refused[pool_name])
            await self._tables.ended(instance_id, EndReason.LAUNCH_FAILED, at_ms=self._ms())
            return False
        if machine.end_notice is not None:
            self._end_notices[instance_id] = machine.end_notice
        await self._tables.set_provider_id(instance_id, machine.provider_id)
        log.info("provisioning_launched", pool=pool_name, instance=instance_id, provider_id=machine.provider_id)
        return True

    async def _tell_full(self, decision: Decision, waiting: Sequence[Want], held: Sequence[Held]) -> None:
        """Tell the builds that wait for a pool with all its machines at work."""
        for pool in self.pools:
            wants = [
                want
                for want in waiting
                if want.build_id is not None and self._counts_for.get(want.build_id) == pool.name
            ]
            least = pool.slots if any(want.alone for want in wants) else 1
            # As `decide` counts them: one that goes away gives its place to another.
            lasting = [
                one
                for one in held
                if one.pool == pool.name
                and one.id not in decision.terminate
                and one.notice is None
                and not one.retiring
            ]
            places = pool.max_instances - working_last(pool, held, self._clock())
            full = len(lasting) >= places and not any(free_slots(pool, one) >= least for one in lasting)
            if wants and full and pool.name not in decision.launch:
                await self._tell_waiting(
                    pool.name, f"it may have {pool.max_instances} at once, and each one is at work", pressed=False
                )

    async def _tell_coming(self, pool_name: str) -> None:
        """Tell the builds that wait for *pool_name* when the first of its machines that boot should take builds. A late
        one counts only when all are late. A build that read of one of them keeps it: a machine launched later can be
        expected sooner, and the clients would read of one and the other in turn."""
        now = self._clock()
        coming = [one for one in self._coming.values() if one.pool == pool_name]
        coming = [one for one in coming if not one.late(now)] or coming
        if coming:
            first = min(coming, key=lambda one: one.launched_at + one.expected)
            await self._tell(pool_name, first.words(now), {one.words(now) for one in coming})

    async def _tell_waiting(self, pool_name: str, why: str, *, pressed: bool = True) -> None:
        """Tell the builds that wait for *pool_name* why no machine comes. While one boots, :meth:`_tell_coming` has the
        word: two reasons in turn would print a line at each step."""
        if not any(one.pool == pool_name for one in self._coming.values()):
            await self._tell(pool_name, why, pressed=pressed)

    async def _tell(
        self,
        pool_name: str,
        why: str,
        holds: Set[str] = frozenset(),
        *,
        only_first: bool = False,
        pressed: bool = True,
    ) -> None:
        """Tell *why* to the clients of each build that is demand for *pool_name*, unless they read one of *holds* last.
        *only_first*: only when they read nothing of a machine yet. *pressed*: also when another store takes the build
        too, and all of them are busy. One pool speaks to a build, the one that :func:`assigned` counts it for. The provider's own words stay in the log: they
        can name the account's subnets and limits, and a client need not be trusted."""
        told = {(pool_name, words) for words in holds | {why}}
        for build in list(self._scheduler.queue.queue):
            free = build.build_id in self._scheduler.no_candidate
            if not free and build.build_id not in self._scheduler.held_by_pressure:
                continue
            others = not free and not build.not_here
            if build.told_machine is None:
                build.told_refusals.clear()
            # A build with a reason of its own keeps it: two reasons in turn would print a line at each pass.
            if (
                (others and not pressed)
                or (build.told_wait is not None and (only_first or build.told_machine is None))
                or build.told_machine in told
                # Two pools that both have none take turns.
                or (pool_name, why) in build.told_refusals
            ):
                continue
            want = demand_of(build, not free, time.monotonic())
            if want is not None and self._pool_of(build, want) == pool_name:
                subject = WAITS_FOR_ANY if others else WAITS
                await build.tell_wait(f"{subject}'{pool_name}': {why}", (pool_name, why))
                if holds:
                    build.told_refusals.clear()
                else:
                    build.told_refusals.add((pool_name, why))

    def _pool_of(self, build: QueuedBuild, want: Want) -> str | None:
        """The pool that *build* counts against: that of the last step, or its first choice when it came since or has
        other pools now."""
        names = [pool.name for pool in choices(self.pools, want)]
        counted = self._counts_for.get(build.build_id)
        return counted if counted in names else next(iter(names), None)

    async def _end(self, row: InstanceRow, reason: EndReason) -> None:
        if row.id in self._ending:
            return
        self._ending.add(row.id)
        self._coming.pop(row.id, None)
        has_store = row.store_id is not None and reason is not EndReason.DISCONNECTED
        if reason in {EndReason.GONE, EndReason.DISCONNECTED} and row.id in self._notices:
            reason = EndReason.INTERRUPTED
        try:
            log.info("provisioning_ending", instance=row.id, pool=row.pool, reason=str(reason))
            if has_store:
                # A machine that its provider ended answers nobody, and this step waits.
                gone = reason in {EndReason.GONE, EndReason.INTERRUPTED}
                await self._remove_store(store_id_of(row.id), 0.0 if gone else DRAIN_SECONDS)
            provider = self._providers.get(row.provider)
            if provider is None:
                # The settings no longer name it: nothing here can end the machine, which its own limits bound.
                log.warning("provisioning_provider_unknown", instance=row.id, provider=row.provider)
            else:
                provider_ids = (
                    [row.provider_id] if row.provider_id is not None else await self._tagged(provider, row.id)
                )
                for provider_id in provider_ids:
                    await self._terminate(provider, provider_id)
            await self._tables.ended(row.id, reason, at_ms=self._ms())
            self._back_off(row, reason)
            self._idle_since.pop(row.id, None)
            self._after.pop(store_id_of(row.id), None)
            self._draining.pop(row.id, None)
            self._notices.pop(row.id, None)
            self._end_notices.pop(row.id, None)
            self._free_when_interrupted.discard(row.id)
            self._retiring.discard(row.id)
            self._launched_at.pop(store_id_of(row.id), None)
            if (proof := self._proofs.get(row.pool)) is not None:
                proof.left(store_id_of(row.id))
        finally:
            self._ending.discard(row.id)
        self.wake()

    def _back_off(self, row: InstanceRow, reason: EndReason) -> None:
        """A machine ended by its provider, or lost, launches no replacement at once: on dynhetz a builder
        terminated by hand was replaced 22 s later, eleven times in five minutes (nixidae/nixidae#1445).

        Machines launched before the last early end count as part of it: ten that one loaded host spoils say no more
        than one does, and each doubling the wait would stop the pool for its ceiling."""
        pool, now = row.pool, self._clock()
        if reason in {EndReason.IDLE, EndReason.USED}:
            self._early_ends.pop(pool, None)
            self._early_end_reason.pop(pool, None)
            self._interrupted_at.pop(pool, None)
        if reason not in EARLY_END_WORDS:
            return
        if reason is EndReason.INTERRUPTED and (notice := self._notices.get(row.id)) is not None:
            first = self._interrupted_at.setdefault(pool, notice.heard_at)
            if row.launched_at_ms < int(first * 1000):
                return
        self._early_end_reason[pool] = reason
        count = self._early_ends.get(pool, 0)
        if count == 0 or row.launched_at_ms / 1000 > self._early_end_at[pool]:
            count = self._early_ends[pool] = count + 1
            self._early_end_at[pool] = now
        self._cool(pool, now + min(self._settings.heartbeat * 2 ** (count - 1), BACKOFF_CEILING))

    def _cool(self, pool: str, until: float) -> None:
        """Launch nothing for *pool* before *until*, and run a pass: what the pool claimed goes elsewhere now."""
        self._cooldown[pool] = max(self._cooldown.get(pool, 0.0), until)
        self._scheduler.trigger()

    async def _tagged(self, provider: Provider, instance_id: str) -> list[str]:
        """The machine of a row whose launch never answered, found by its tag."""
        try:
            machines = await provider.machines({OWNER_TAG: self.owner, INSTANCE_TAG: instance_id})
        except ProviderError:
            log.warning("provisioning_list_failed", instance=instance_id, exc_info=True)
            return []
        return [machine.provider_id for machine in machines if not machine.gone]

    async def _terminate(self, provider: Provider, provider_id: str) -> None:
        try:
            await provider.terminate(provider_id)
        except ProviderError:
            # The next start's reconcile finds it by its owner tag.
            log.warning("provisioning_terminate_failed", provider_id=provider_id, exc_info=True)

    def _ms(self) -> int:
        return int(self._clock() * 1000)

    async def join(self, token: str) -> Admitted | None:
        row = await self._tables.by_token(token_sha256(token))
        if row is None:
            return None
        store_id = store_id_of(row.id)
        at_ms = self._ms()
        if not await self._tables.registered(row.id, store_id, at_ms=at_ms):
            return None
        self._coming.pop(row.id, None)
        boot = (at_ms - row.launched_at_ms) / 1000
        self._boots[row.pool] = boot
        self._launched_at[store_id] = row.launched_at_ms / 1000
        pool = next((pool for pool in self.pools if pool.name == row.pool), None)
        # A row of a pool the settings no longer name keeps no rule: it builds nothing new for long.
        pool_or_none = pool or Pool(name=row.pool, systems=frozenset())
        idle = pool_or_none.idle_limit(boot)
        log.info("provisioning_joined", instance=row.id, store_id=store_id, boot_s=round(boot, 1), idle_s=idle)
        self.wake()
        return Admitted(
            store_id,
            frozenset() if pool is None else pool.mandatory_features,
            # The machine's own guard must not end it while a build ahead keeps it.
            Lease(
                idle_seconds=max(idle, pool_or_none.launch_ahead_seconds),
                boot_seconds=boot,
                housekeeping_seconds=pool_or_none.housekeeping_seconds or None,
                end_notice=self._end_notices.get(row.id),
            ),
            pool=row.pool,
            fetch_fixed_inputs_from=self._fetch_fixed_inputs_from.get(row.pool),
            downloads_results=row.pool in self._keeps_results,
        )

    def _joined_store(self, store: Builder) -> None:
        now = self._clock()
        launched_at = self._launched_at.pop(store.store_id, now)
        does_it = store.store.works_after_builds
        self._after[store.store_id] = AfterBuilds(now, HousekeepingState.WORKING if does_it else None, now)
        store.store.sample_listeners.add(functools.partial(self._heard, store.store_id))
        if store.store_id.removeprefix(PROVISIONED_PREFIX) in self._notices:
            # Before the pass that the new store asks for, which would give it the builds that wait.
            store.draining = True
        if store.pool is None or (proof := self._proofs.get(store.pool)) is None:
            return
        lacks = proof.joined(store.store_id, store.feature_matrix, launched_at, now)
        if lacks:
            log.warning(
                "provisioning_machine_lacks",
                pool=store.pool,
                store_id=store.store_id,
                systems=sorted(lacks.systems),
                features=sorted(lacks.features),
            )
        self._predict(now)

    def _predict(self, now: float) -> None:
        """Take each pool as its proofs let it be predicted at *now*, and run a pass when that changed."""
        before = {pool.name: pool for pool in self.pools}
        self.pools = [proof.pool(now) for proof in self._proofs.values()]
        changed = [pool for pool in self.pools if pool != before[pool.name]]
        if not changed:
            return
        # The builds that waited for these pools are placed, or fail, by what the pools predict now.
        self._scheduler.trigger()
        self.wake()
        for pool in changed:
            lacks = self._proofs[pool.name].lacks(now)
            if pool.systems >= before[pool.name].systems and pool.features >= before[pool.name].features:
                log.info("provisioning_pool_restored", pool=pool.name)
            else:
                log.warning(
                    "provisioning_pool_narrowed",
                    pool=pool.name,
                    systems=sorted(lacks.systems),
                    features=sorted(lacks.features),
                )

    def refusals(self, build: QueuedBuild) -> list[str]:
        """Why each pool that *build* could wait for launches no machine for it now."""
        if not reaches_pools(build):
            return []
        want, now = want_of(build), self._clock()
        found = (proof.refusal(want, now) for proof in self._proofs.values())
        return [refusal for refusal in found if refusal is not None]

    async def left(self, store_id: StoreId) -> None:
        for row in await self._tables.live():
            if row.store_id != store_id:
                continue
            if row.id in self._notices and row.id in self._free_when_interrupted:
                # Its row ends with the machine, or :data:`OVERDUE_SECONDS` after the notice.
                log.info("provisioning_left_to_its_provider", instance=row.id)
                self.wake()
            else:
                await self._end(row, EndReason.DISCONNECTED)
