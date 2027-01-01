"""ScheduledStore: a store the scheduler places builds on, with a daemon or without one.

The scheduler reads what a store builds, its host's pressure, its build limit
and its health, through :attr:`daemon_client`. :class:`DaemonStore` adds the wire to a Nix
daemon; a daemonless local store has the facts and no wire. nixidae/nixidae#1325.
"""

from __future__ import annotations

import dataclasses
import math
import time
from abc import abstractmethod
from enum import IntEnum
from typing import TYPE_CHECKING, Any

import anyio
import structlog

from nix_daemon_protocol.store_dir import store_prefix

from .. import metrics, wire
from ..config import PressureSettings
from ..constants import FEATURE_REALISATION_WITH_PATH
from ..exceptions import BackendError
from ..monitor import build_volume, local_disk
from ..pressure import BuildLimit
from ..read_watch import ReadWatch, used_by
from ..serde import DrvOutput, Realisation, StorePath
from ..system_features import BUILTIN_SYSTEM
from ..terms import TERM_FEATURES
from .base import Store

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Set as AbstractSet
    from contextlib import AbstractAsyncContextManager
    from pathlib import Path

    from pynixd_store.active_builds import ActiveBuilds
    from pynixd_store.store_layout import StoreLayout

    from ..config import StoreSpecBase
    from ..connection import Connection
    from ..monitor import ResourceMonitor
    from ..psi import BuildsSample, CgroupMemory, CpuUtil, DiskSpace, MemInfo, ReclaimSample, SystemHealth
    from ..serde import SetOptionsRequest
    from .pool import ConnectionPool

__all__ = ["ProbeState", "ScheduledStore"]

log = structlog.get_logger(__name__)

_CB_THRESHOLD: int = 3
_CB_MAX_COOLDOWN: float = 300.0


class ProbeState(IntEnum):
    """Tracks the protocol probing state of a DaemonStore connection."""

    NOT_PROBED = 0
    PROBING = 1
    PROBED = 2
    FAILED = 3


@dataclasses.dataclass(eq=False, slots=True)
class ProbeAttempt:
    """One try to learn what a store is. It always ends, and whoever waits for it reads its own outcome: a reconnect
    puts another attempt in its place while they wait (nixidae/nixidae#2388)."""

    state: ProbeState = ProbeState.NOT_PROBED
    ended: anyio.Event = dataclasses.field(default_factory=anyio.Event)
    failure: str = ""
    """What the store did wrong. Empty in a ``FAILED`` attempt whose asker left: that says nothing about the store, so
    the next caller tries."""
    scope: anyio.CancelScope | None = None

    def end(self, state: ProbeState, failure: str = "") -> None:
        """Set the outcome, once: a later call changes nothing."""
        if not self.ended.is_set():
            self.state = state
            self.failure = failure
            self.ended.set()

    def supersede(self) -> None:
        """End the attempt for a newer one. Its waiters and its own asker go on to that one."""
        self.end(ProbeState.FAILED)
        if self.scope is not None:
            self.scope.cancel()


class ScheduledStore(Store):
    """What the scheduler reads of a store, with or without a daemon under it."""

    runs_daemon: bool = False
    """Whether a Nix daemon answers this store; :class:`DaemonStore` sets it."""

    queues_builds: bool = False
    """Whether a build sent here may wait behind limits of the store's own before it starts, so it starts at the
    store's first build activity: a successor of a hand-over runs a scheduler of its own."""

    works_after_builds: bool = False
    """Whether the machine says in its samples what it does after its builds (:attr:`ReverseStoreSpec.works_after_builds`)."""
    downloads_results: bool = False
    """Whether the machine may find a large result in the bucket of its pool (:attr:`ReverseStoreSpec.downloads_results`)."""

    places_builds: bool = False
    """Whether the store places each build on stores of its own, so ``InputRejected`` from it says that none of them
    takes the build, not that the derivation is wrong: a successor of a hand-over."""

    records_its_builds: bool = False
    """Whether the store writes each build's observation into this pynixd's records itself, so pynixd writes none
    for a build there: a successor of a hand-over shares the database (``docs/design/handover-queue.md``)."""

    MAX_CONNECTIONS: int = 64
    """How many connections the pool may hold at once.

    A connection to a Unix-socket daemon costs a process on this machine and
    nothing on a far one, so 64 is a bound on memory rather than a limit
    somebody else imposes. A subclass whose transport has its own ceiling
    lowers this; :class:`SSHSubprocessStore` does. Issue #43."""

    TRANSFER_CONNECTIONS: int | None = None
    """How many of :attr:`MAX_CONNECTIONS` the transfer pool takes; the build pool
    takes the rest. ``None`` is a quarter, at least 2.

    Two pools, because a build holds its connection for the whole build: on
    an SSH builder with 8 slots, 8 running builds held every read to it until
    :attr:`read_timeout`. Issue #97."""

    def _pool_sizes(self, spec: StoreSpecBase) -> tuple[int, int]:
        """``(build, transfer)`` slots: the spec's numbers, or this class's."""
        total = max(2, spec.max_connections or self.MAX_CONNECTIONS)
        transfer = spec.transfer_connections or self.TRANSFER_CONNECTIONS or max(2, total // 4)
        transfer = max(1, min(transfer, total - 1))
        return total - transfer, transfer

    def __init__(self, spec: StoreSpecBase) -> None:
        super().__init__(spec)
        self.store_path = spec.store_path
        self.layout: StoreLayout = spec.layout()
        """The three directories of this store. Issue nixidae/nixidae#215.

        A store that is not local has no layout of its own, so it takes the
        chroot layout of its root. Nothing reads the state directory of such
        a store: the temporary roots and the SQLite fast paths belong to the
        local store that pynixd serves.
        """
        self.priority = spec.priority
        self.score_penalty = spec.score_penalty
        self.system_score_penalty = dict(spec.system_score_penalty)
        self.last_resort = spec.last_resort
        self.last_resort_systems = frozenset(spec.last_resort_systems)
        self.mandatory_features = frozenset(spec.mandatory_features)
        self.fetch_fixed_inputs_from = spec.fetch_fixed_inputs_from
        self.unreachable_wait = spec.unreachable_wait
        self.gc_enabled = spec.gc_enabled
        self.gc_max_age = spec.gc_max_age
        self.gc_min_life = spec.gc_min_life
        self.gc_full_usage = spec.gc_full_usage
        self.gc_target_usage = spec.gc_target_usage
        self.gc_allow_execute = spec.gc_allow_execute
        self.no_schedule = spec.no_schedule
        self.version: int = wire.PROTOCOL_VERSION
        self.nix_version: str = ""

        fm = spec._effective_feature_matrix()
        self._feature_matrix: dict[str, set[str]] | None = fm
        if spec.probe is not None:
            self._probe = spec.probe
        else:
            self._probe = fm is None

        build_slots, _ = self._pool_sizes(spec)
        self.pressure_settings: PressureSettings = spec.pressure or (
            spec.settings.pressure if spec.settings else PressureSettings()
        )
        self.build_limit = BuildLimit(str(self.store_id), build_slots, self.pressure_settings)
        self.on_capacity: Callable[[], None] | None = None
        """Called when the build limit rises; the scheduler sets it to its trigger."""
        self.builds_running: Callable[[], int] | None = None
        """The builds that hold a slot here, as the scheduler counts them for its gate. ``None``: no
        scheduler places builds here, so none run."""
        metrics.STORE_PRESSURE.register(self)
        self.monitor: ResourceMonitor | None = None
        self.consecutive_failures: int = 0
        self.cooldown_until: float = 0.0
        self.silent_reads: int = 0
        """Reads that ended with nothing from the store, since the last one it answered (:meth:`record_silence`)."""
        self.silence_cooldown_until: float = 0.0
        self._silence_counted_at: float = -math.inf
        self.reach_failed_at: float = math.inf
        """When the last reconnect that failed started (:meth:`reach_soon`). A store with no reconnect loop
        answers no reconnect, so a build's wait for it ends at its deadline."""
        self.build_dir: Path | None = None
        """Nix's ``build-dir`` where the settings name one: it can be on a volume that is smaller than the store's."""
        self.active_builds: ActiveBuilds | None = None
        """The builds that this pynixd's own builder runs in this store."""
        self.disk_floor_bytes: int = 0
        """The ``min-free`` of this store's Nix, when pynixd knows it; each disk sample of its host carries it."""
        self.build_cores: int | None = None
        """The ``cores`` of this store's Nix, when it declares one: no build gets more."""
        self.read_watch = ReadWatch()
        self.disk_reclaim: ReclaimSample | None = None
        """The last GC plan's free and reclaimable bytes; each disk sample of its host turns it into room."""
        self.sample_listeners: set[Callable[[SystemHealth], None]] = set()
        """Each hears every sample of this store's host: a ``PynixdHostHealthStream`` session. nixidae/nixidae#1016."""
        self._features: set[str] = set()
        self.probe_attempt: ProbeAttempt = ProbeAttempt()
        self._on_reconnect: Callable[[], Awaitable[None]] | None = None
        """Called after a reconnect; the instance sets it. A store with no connection never calls it."""

    def disk_sampler(self) -> Callable[[], Awaitable[DiskSpace | None]]:
        """A sampler of the filesystem that keeps a build away first, on this machine: this store's, carrying
        :attr:`disk_floor_bytes` and the room, or that of :attr:`build_dir`."""
        statvfs = local_disk(self.layout.real_store_dir, lambda: self.disk_floor_bytes)

        async def sample() -> DiskSpace | None:
            disk = await statvfs()
            running = 0 if self.active_builds is None else self.active_builds.count
            built_in = (
                None
                if self.build_dir is None
                else await build_volume(self.build_dir, self.layout.real_store_dir, running)
            )
            if disk is not None and built_in is not None and built_in.free_bytes < disk.free_bytes - disk.floor_bytes:
                return built_in
            if disk is None or self.disk_reclaim is None:
                return disk
            room, age = self.disk_reclaim.room(disk.floor_bytes, time.monotonic())
            return dataclasses.replace(disk, room_bytes=room, room_age_s=round(age, 1))

        return sample

    def build_memory_sampler(self) -> Callable[[], Awaitable[CgroupMemory | None]] | None:
        """A sampler of the cgroup this store's builds run in; ``None`` unless the store is on this machine."""
        return None

    async def sample_builds(self, available_bytes: int) -> BuildsSample:
        """What the builds here hold, and which get nowhere for lack of memory, where builds may use *available_bytes*
        more."""
        builds = () if self.active_builds is None else self.active_builds.snapshot()
        used = await anyio.to_thread.run_sync(used_by, builds) if builds else {}
        return self.read_watch.sample(used, available_bytes, time.monotonic())

    # ── What the store builds ─────────────────────────────────────────────

    @property
    def node_wait(self) -> str | None:
        """Why no build can start here until a node of the cluster takes pods again, in words for the client; else
        ``None``. Unlike a drain, it ends."""
        return None

    @property
    def reserved_for(self) -> str | None:
        """The feature that a build must require to run here, while the builder's node is reserved; else ``None``.
        docs/design/reserved-nodes.md."""
        return None

    @property
    def node_name(self) -> str | None:
        """The Kubernetes node this store's builder runs on, when it says so."""
        return None

    @property
    def most_builds(self) -> int | None:
        """The most builds that the builders of :attr:`node_name` run, all together; ``None`` for no such limit.
        docs/design/reserved-nodes.md."""
        return None

    @property
    def build_slots(self) -> int:
        """How many builds this store runs at once now: its build limit, or less where its node allows less."""
        limit = self.build_limit.limit
        return limit if self.most_builds is None else min(limit, self.most_builds)

    @property
    def link_lost(self) -> bool:
        """Whether the builder's own connection closed, before the store leaves: it counts as away then
        (:class:`~pynixd.coming_builders.ComingBuilders`). Only a store that the builder dialled has one."""
        return False

    @property
    def features(self) -> AbstractSet[str]:
        """Set of daemon-advertised protocol features."""
        return self._features

    @property
    def feature_matrix(self) -> dict[str, set[str]]:
        """Mapping of system → feature-set probed from the daemon."""
        if self._feature_matrix is not None:
            return self._feature_matrix
        return {}

    @feature_matrix.setter
    def feature_matrix(self, value: dict[str, set[str]]) -> None:
        """Override the probed feature matrix."""
        self._feature_matrix = value

    @property
    def systems(self) -> set[str] | None:
        """Set of systems this store can build for, or None if unrestricted."""
        fm = self._feature_matrix
        if fm is not None:
            return set(fm.keys()) if fm else None
        return None

    @systems.setter
    def systems(self, value: set[str] | None) -> None:
        """Override the set of systems this store can build for."""
        if self._feature_matrix is not None:
            if value is None:
                self._feature_matrix = {}
                return
            old = self._feature_matrix
            self._feature_matrix = {s: old.get(s, set()) for s in value}
        elif value is not None:
            self._feature_matrix = {s: set() for s in value}

    def supports_system(self, system: str) -> bool:
        """Check if this store can build for the given system."""
        fm = self._feature_matrix
        if fm is None:
            return True
        return system in fm

    def supports_derivation(self, system: str, features: set[str] | None = None) -> bool:
        if not self.mandatory_features <= (features or set()):
            return False
        if (reserved := self.reserved_for) is not None and reserved not in (features or set()):
            return False
        fm = self._feature_matrix
        if fm is not None:
            sys_features = fm.get(system)
            if sys_features is None and system == BUILTIN_SYSTEM and fm:
                # Every machine takes `builtin`: `Machine::systemSupported`
                # at `machines.cc:42`, and `derivation-building-goal.cc:421`
                # for the local one. The daemon itself runs the builder.
                sys_features = set().union(*fm.values())
            if sys_features is None:
                return False
            if not features:
                return True
            return features.issubset(sys_features)
        if not features:
            return True
        return features.isdisjoint({"kvm", "apple-virt"} | TERM_FEATURES)

    # ── Resource metrics ────────────────────────────────────────────

    def on_pressure_sample(self, health: SystemHealth) -> None:
        """Move the build limit for one sample of this store's host, and pass the sample on."""
        running = 0 if self.builds_running is None else self.builds_running()
        if self.build_limit.observe(health, running, time.monotonic()) and self.on_capacity is not None:
            self.on_capacity()
        for listener in tuple(self.sample_listeners):
            listener(health)

    @property
    def pressure(self) -> float | None:
        return None

    @property
    def meminfo(self) -> MemInfo | None:
        """System memory info, or None if unavailable."""
        return self.monitor.health.meminfo if self.monitor else None

    @property
    def cpu_util(self) -> CpuUtil | None:
        """CPU utilization from cgroupv2, or None if unavailable."""
        return self.monitor.health.cpu_util if self.monitor else None

    @property
    def cores(self) -> int | None:
        """The cores one build may use: the host's or its cgroup quota's, at most the store's :attr:`build_cores`."""
        cores = self.monitor.health.cores if self.monitor else None
        return min((c for c in (math.ceil(cores) if cores else None, self.build_cores) if c), default=None)

    # ── Circuit breaker ─────────────────────────────────────────────

    @property
    def is_healthy(self) -> bool:
        """Whether the store is not in cooldown, for failed connections or for silent reads."""
        return time.monotonic() >= max(self.cooldown_until, self.silence_cooldown_until)

    def reach_soon(self) -> None:
        """Try to reach the store now, past any reconnect delay. A store with no reconnect loop has nothing to try."""

    def record_success(self) -> None:
        """Forget the failures of connections: a new one finished its handshake.

        Not the silent reads: a store that answers no read can still finish a handshake (:meth:`record_answer`).
        """
        if self.consecutive_failures > 0:
            log.info("store_recovered", store_id=self.store_id, consecutive_failures=self.consecutive_failures)
        self.consecutive_failures = 0
        self.cooldown_until = 0.0

    def record_failure(self) -> None:
        """Count a connection that failed, new or in use; :data:`_CB_THRESHOLD` in a row start a cooldown."""
        self.consecutive_failures += 1
        self.cooldown_until = self._cooldown("connection", self.consecutive_failures, self.cooldown_until)
        self._schedule_reconnect()

    def record_silence(self, window: float) -> None:
        """Count a read that got nothing from the store; at most one in *window* seconds, the limit of a read.

        One stall of this process's own loop ends every read that waits at once.
        """
        now = time.monotonic()
        if now - self._silence_counted_at < window:
            return
        self._silence_counted_at = now
        self.silent_reads += 1
        self.silence_cooldown_until = self._cooldown("silence", self.silent_reads, self.silence_cooldown_until)
        self._schedule_reconnect()

    def record_answer(self) -> None:
        """Forget the silent reads: the store answered one."""
        if self.silent_reads:
            log.info("store_answers_again", store_id=self.store_id, silent_reads=self.silent_reads)
            self.silent_reads = 0
            self.silence_cooldown_until = 0.0

    def _cooldown(self, reason: str, failures: int, until: float) -> float:
        """When the cooldown after *failures* in a row ends; *until*, the present end, below the threshold."""
        if failures < _CB_THRESHOLD:
            return until
        cooldown = min(30.0 * 2.0 ** (failures - _CB_THRESHOLD), _CB_MAX_COOLDOWN)
        log.warning(
            "store_cooldown",
            store_id=self.store_id,
            reason=reason,
            consecutive_failures=failures,
            cooldown=cooldown,
        )
        return time.monotonic() + cooldown

    def _schedule_reconnect(self) -> None:
        """A failure here asks nothing to reconnect: there is no connection."""

    # ── Connections ─────────────────────────────────────────────────

    @property
    def pools(self) -> tuple[ConnectionPool, ...]:
        return ()

    async def until_idle(self) -> None:
        """Return once no pool of this store has a connection out."""
        while busy := [pool for pool in self.pools if pool.active_connections]:
            await busy[0].until_idle()

    @property
    def pool_stats(self) -> str:
        """Human-readable pool statistics string."""
        return " ".join(f"{pool.lane}: {pool.stats}" for pool in self.pools)

    @abstractmethod
    def build_conn(self, options: SetOptionsRequest | None = None) -> AbstractAsyncContextManager[Connection]:
        """A connection for a build."""

    @abstractmethod
    def transfer_conn(self, options: SetOptionsRequest | None = None) -> AbstractAsyncContextManager[Connection]:
        """A connection for a transfer."""

    async def open_hold(self) -> Connection:
        """A connection outside the pools that holds built outputs here for a request (``output_holds.py``); any task
        may close it."""
        return await self.create_conn()

    @abstractmethod
    async def answer_handshake(self) -> None:
        """Open one new session and close it; raise when nothing answers."""

    # ── Realisation requests ─────────────────────────────────────────

    def query_this_store_cannot_key(self, request: Any) -> bool:
        """Whether a QueryRealisation (op 43) holds only the old shape, and this store reads the new.

        NIX-DEVIATION (#27): a Nix 2.35 daemon refuses that request, because
        ``Serialise<DrvOutput>::read`` throws (``worker-protocol.cc:493``, 2.35.3).
        Nix 2.34 then aborts its daemon worker on the error reply, so a 2.34
        daemon that substitutes from pynixd dies (nixidae/nixidae#1354).
        pynixd answers "no realisation" instead. A query that misses is a
        correct answer: the client builds, or asks its next substituter. The
        cost is a rebuild of a content-addressed output that this store holds
        under the new key. Measure such rebuilds from 2.34 clients to reverse
        this. A registration (op 42) in the old shape still refuses.
        """
        return (
            FEATURE_REALISATION_WITH_PATH in self.features
            and request.keyed_drv_output is None
            and getattr(request, "drv_output", None) is not None
        )

    async def request_in_the_shape_this_store_reads(self, request: Any) -> Any:
        """Fill the missing shape of op 42/43, or refuse.

        **Every hop negotiates apart, and a verbatim forward crosses one.**
        The client decoded this request under its own set, and the pooled
        connection will encode it under this store's. The two shapes of a
        realisation reference share no byte: the old one carries the hash of
        the derivation and the new one the path. A request that holds only
        the shape the store did not agree to would reach the wire as an
        empty string -- a ``None`` scalar writes ``""`` -- or as a model the
        writer cannot fill. Never as the value the client sent. Issue #84.

        pynixd's own queries carry both shapes and pass through untouched:
        :func:`realisations_of` of ``goals/realisations.py`` and
        :meth:`_register_realisations` of ``goals/ensure.py`` fill each field, and
        the codec drops the one the store did not agree to. Only a request
        from a client can hold one shape alone.

        New to old fills the hash from the derivation, which this store
        holds. Old to new has no answer anywhere: the old shape carries the
        hash and not the path, and no index maps one to the other. That
        direction refuses loudly instead of writing an empty path. A query
        in that direction does not get here: :meth:`query_this_store_cannot_key`
        answers it first.
        """
        store_reads_new = FEATURE_REALISATION_WITH_PATH in self.features
        keyed = request.keyed_drv_output
        old = getattr(request, "drv_output", None) or getattr(request, "realisation", None)
        if store_reads_new and old is not None and keyed is None:
            raise BackendError(
                f"store {self.store_id} offers 'realisation-with-path-not-hash' but the request carries "
                "only the old shape; the derivation path cannot be recovered from the output hash",
            )
        if not store_reads_new and keyed is not None and old is None:
            update: dict[str, object] = {"drv_output": await self._old_drv_output_id(keyed)}
            if getattr(request, "unkeyed_realisation", None) is not None:
                update["realisation"] = await self._old_realisation(keyed, request.unkeyed_realisation)
            elif hasattr(request, "unkeyed_realisation"):
                raise BackendError(
                    f"store {self.store_id} does not offer 'realisation-with-path-not-hash' and the request "
                    "carries half of the new shape: the key without the body",
                )
            return request.model_copy(update=update)
        return request

    async def _old_drv_output_id(self, keyed: Any) -> DrvOutput:
        """The old-shape id of a new-shape derivation output.

        The hash comes from the derivation this store holds, read the way
        :func:`realisations_of` of ``goals/realisations.py`` reads it. A derivation
        the store does not hold, or whose closure gives no hash, refuses:
        the all-zero id that Nix writes when it has no hash would query a
        realisation that was never registered.
        """
        drv_path = str(keyed.drv_path)
        output_name = keyed.output_name
        parsed = await self.read_derivation(drv_path)
        hashes = await self.output_hashes(parsed) if parsed is not None else None
        digest = hashes.get(output_name) if hashes else None
        if digest is None:
            raise BackendError(
                f"store {self.store_id} does not offer 'realisation-with-path-not-hash' and the hash of "
                f"{drv_path}!{output_name} is not computable",
            )
        return DrvOutput(f"sha256:{digest}!{output_name}")

    async def _old_realisation(self, keyed: Any, unkeyed: Any) -> Realisation:
        """The old-shape whole of a new-shape key and body.

        The JSON of :class:`Realisation` carries the bare ``<hash>-<name>``, while
        :class:`UnkeyedRealisation` carries the whole path; :func:`_bare_path` of
        :mod:`nix_daemon_protocol.build_result` is that translation.
        """
        bare = str(unkeyed.out_path).removeprefix(store_prefix())
        return Realisation(
            id=await self._old_drv_output_id(keyed),
            out_path=StorePath(bare),
            signatures=sorted(unkeyed.signatures),
        )

    # ── Lifecycle ───────────────────────────────────────────────────

    async def probe(self) -> None:
        """There is nothing to probe: the spec or nix.conf says what the store builds."""
        self.probe_attempt.end(ProbeState.PROBED)

    @property
    def probes_at_start(self) -> bool:
        """Whether the start asks the store what it is. If not, the first request does."""
        return True

    async def start(self, sync_paths: bool = True) -> None:
        if self._started:
            return
        if self.probes_at_start:
            await self.probe()
        if self.monitor:
            self.monitor.start(self._background)
        self._started = True

    async def close(self) -> None:
        if self.monitor is not None:
            # A monitor that outlives its store asks a closed store for ever.
            self.monitor.stop()
            self.monitor = None
