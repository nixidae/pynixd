"""The shape of a ``pynixd state`` answer.

The daemon builds a :class:`StateReport` and sends its JSON; the CLI parses the same
model back. Every section is optional and unknown keys are ignored, so a
client reads an older or newer daemon's answer without failing on it.
"""

from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, ConfigDict, JsonValue

KNOWN_SECTIONS: tuple[str, ...] = (
    "queue",
    "builds",
    "stores",
    "experiments",
    "sessions",
    "clients",
    "upstream",
    "transfers",
    "totals",
    "benchmark",
    "provisioning",
    "gc",
    "loop",
    "database",
)
"""Section names :func:`pynixd.state.collect` answers. New sections extend this tuple."""

WaitReason = Literal["unwanted", "local_slot", "pressure", "memory", "no_store", "scheduling"]
"""What a pending build waits for. :data:`WAITS_FOR` words each one."""

WAITS_FOR: dict[str, str] = {
    "unwanted": "nothing: every request that wanted it gave up, the next pass cancels it",
    "local_slot": "a local slot: each request that wants it runs its max-jobs of local builds",
    "pressure": "room: each store it can build on runs as many builds as its host takes now, or has too little free "
    "memory for it (#98)",
    "memory": "memory on the local store: a preferLocalBuild build for a client on this machine expects a larger "
    "peak than the free memory less what the running builds may still grow by (#2335)",
    "no_store": "a store: none can take it now, and a builder for its system may still register",
    "scheduling": "a scheduling pass or a free compatible store",
}


class _Model(BaseModel):
    model_config = ConfigDict(extra="ignore", frozen=True)


class QueueCounts(_Model):
    """Builds by state, from a walk of the queue (#89)."""

    scheduler: bool = True
    pending: int = 0
    building: int = 0
    done: int = 0


class BuildRow(_Model):
    """One unfinished build, and what holds it (#92)."""

    id: int
    drv: str
    state: Literal["pending", "building"]
    age_s: float
    store: str | None = None
    requests: dict[int, int | None] = {}
    """Each live request that wants it, and that request's ``max-jobs``."""
    goal_holders: int = 0
    """Goal requests that hold the build, given-up ones included."""
    subscribers: int = 0
    retries: int = 0
    store_failures: dict[str, int] = {}
    """Failures per store; a store at the retry limit takes this build no more."""
    building_s: float | None = None
    small: bool = False
    """Whether the history expects a short build that holds little memory, which may take a lane."""
    lane: bool = False
    """Whether it runs in the lane for small builds, beside the store's build limit."""
    not_here: bool = False
    """Whether the local store may never take it."""
    pools: list[str] = []
    """The pools that its clients or a rule named, the first choice first."""
    builders: list[str] | None = None
    """The builders that its clients or a rule named, the only ones that may take it besides :attr:`pools` and the local
    store; ``None``: pynixd's own."""
    rule: str | None = None
    """The rule that named the pools or builders: a file of the host (``rules.files``), or a client's option."""
    terms: str | None = None
    """What its builder must hold it to beside the derivation, such as ``a memory limit of 16 GiB`` (docs/design/build-terms.md)."""
    guest: bool = False
    """Whether it runs on a machine that a client's rule rented for another build, and does not keep it."""
    leaves_in_s: dict[int, float] = {}
    """The seconds that each request with a ``pool.timeout`` still waits for a machine (docs/design/build-routes.md)."""
    blocked_by: dict[str, str] = {}
    """What keeps each builder that could build it from every build now: a :class:`~pynixd.blocked.Blocked` for a
    pending build."""
    no_candidate_s: float | None = None
    """How long no builder at all could take it; ``None``: one is only full, or a pool may rent a machine for it."""
    waits_for: str | None = None
    """A :data:`WaitReason` for a pending build. A plain string, because a daemon
    from before the keys sent the sentence itself."""


class ClientRow(_Model):
    """One live session, and the operation it runs now (#92)."""

    transport: str
    user: str
    pid: int | None = None
    request: int | None = None
    """The goal request it runs now: a key of :attr:`BuildRow.requests`."""
    connected_s: float
    op: str | None = None
    op_s: float | None = None
    watching: bool = False
    """Whether :attr:`op` only watches this machine: a peer's health stream, a state query. It holds no work, and a
    controller holds its health stream open for as long as it is connected (nixidae/nixidae#2045)."""
    holds_roots: bool = False
    """Whether the session holds temporary roots: a controller keeps the outputs of a build here for the next
    build (``docs/design/deferred-outputs.md``), with no operation in flight."""


class UpstreamRow(_Model):
    """One operation waiting on a store, and how long the store is silent (#93)."""

    store: str
    conn: str
    op: str
    op_s: float
    silent_s: float


class PoolRow(_Model):
    """One connection pool of a store: ``build`` or ``transfer``. Issue #97."""

    slots: int
    in_use: int = 0
    waiting: int = 0
    """Operations waiting for a free slot now."""
    longest_wait_s: float = 0.0


class LimitRow(_Model):
    """A store's build limit and the sample that set it. Issue #98."""

    limit: int
    ceiling: int
    reason: str
    sample_age_s: float | None = None
    cpu_some: float | None = None
    memory_full: float | None = None
    io_full: float | None = None
    """PSI ``avg10``, in percent."""
    available_mb: int | None = None
    load1: float | None = None
    disk_free_mb: int | None = None
    """Free space of the store's filesystem. nixidae/nixidae#1013."""
    disk_total_mb: int | None = None
    disk_floor_mb: int | None = None
    """The host's own ``min-free``: under it, its Nix collects before builds go on."""
    disk_room_mb: int | None = None
    """Free plus reclaimable, less the floor, at the host's last GC plan: an upper bound (:attr:`DiskSpace.room_bytes`)."""
    disk_room_age_s: float | None = None


class DeferredOptimiseRow(_Model):
    """A store's deferred ``auto-optimise-store`` pass (:class:`~pynixd_store.deferred_optimise.OptimiseProgress`)."""

    busy: bool = False
    paths: int = 0
    files_linked: int = 0
    bytes_freed: int = 0
    link_seconds: float = 0.0
    waiting: bool = False
    """The pass waits for a build on the store to end."""
    wait_seconds: float = 0.0
    drain_started_at: float | None = None
    """Wall clock."""
    drain_finished_at: float | None = None
    """Wall clock."""


class SyncRow(_Model):
    """How a store syncs its new paths (:class:`~pynixd_store.background_sync.SyncState`)."""

    configured: str
    """The store's ``sync`` setting: ``path`` or ``background``."""
    covering: bool = False
    """New paths skip their own sync: a step does it."""
    failed: bool = False
    """A ``syncfs`` failed: each path syncs on its own until the next start checks the store."""
    unsynced: int | None = None
    """How many paths may not be on the disk yet, after the last step. The next start checks them."""
    step_at: float | None = None
    """Wall clock: when the last step that ended began."""
    synced_at: float | None = None
    """Wall clock: when the last ``syncfs`` began. A step with no new path runs none."""
    sync_seconds: float | None = None


class StoreRow(_Model):
    healthy: bool
    managed: bool | None = None
    """``True`` for a local store pynixd manages, ``False`` for a relay to a Nix daemon, ``None`` for any other store."""
    systems: list[str] = []
    pools: dict[str, PoolRow] = {}
    limit: LimitRow | None = None
    deferred_optimise: DeferredOptimiseRow | None = None
    """``None`` for a store that links its outputs before the build answers, or not at all."""
    starting_s: float | None = None
    """Seconds its start has run, while it runs; ``None`` once it started or failed."""
    start_error: str | None = None
    """Why its last start failed, until a start succeeds; the restart loop tries again meanwhile."""
    sync: SyncRow | None = None
    """``None`` for a store that writes no files here."""


class LoopRow(_Model):
    """How long the event loop went without running a ready task (:class:`~pynixd.health.LoopLagMonitor`).

    Every field is ``None`` in a process that does not measure it.
    """

    window_max_s: float | None = None
    """The largest stall in the health window."""
    lifetime_max_s: float | None = None
    """The largest stall since the process started."""
    lifetime_max_at: float | None = None
    """When that stall ended, wall clock."""


class HolderRow(_Model):
    who: str
    """The write or the read, and the function that wants it."""
    held_s: float


class DatabaseRow(_Model):
    """One queue of a store's SQLite database (:attr:`LocalStoreDB.queues <pynixd_store.local_store_db.LocalStoreDB.queues>`)."""

    store: str
    kind: str
    """``pool``: the connections that read. ``write``: the turn to write."""
    slots: int
    in_use: int
    waiting: int
    longest_wait_s: float
    holders: list[HolderRow] = []
    """Who has a slot now, the longest first."""


class ExperimentRow(_Model):
    """One experiment a store has turned on (``pynixd/experiments.py``)."""

    store: str
    switch: str
    """The store spec field."""
    value: JsonValue
    details: dict[str, JsonValue] = {}
    """The fields that qualify the switch, as the experiment declares them."""
    issue: int


class StoreTransfer(_Model):
    bytes_in: int = 0
    bytes_out: int = 0
    paths_in: int = 0
    paths_out: int = 0
    wire_bytes_in: int = 0
    wire_bytes_out: int = 0


class Transfers(_Model):
    bytes_received: int = 0
    paths_received: int = 0
    bytes_served: int = 0
    paths_served: int = 0
    stores: dict[str, StoreTransfer] = {}


class Totals(_Model):
    builds_completed: dict[str, int] = {}
    sessions_accepted: dict[str, int] = {}


class Allocation(_Model):
    site: str
    """The traceback, innermost frame first, as ``file:line`` joined by ``" <- "``."""
    size: int
    count: int


class Benchmark(_Model):
    tracing: bool = False
    tracemalloc_current: int | None = None
    tracemalloc_peak: int | None = None
    gc_objects: int | None = None
    top: list[Allocation] = []
    """The largest live allocation sites, by traceback. Empty when not tracing."""


class ProvisionedRow(_Model):
    """One machine the provisioner holds, as its last step saw it. nixidae/nixidae#1198."""

    id: str
    pool: str
    state: str
    store: str | None = None
    provider_id: str | None = None
    age_s: float
    builds: int = 0
    """Builds it runs now."""
    shares: bool | None = None
    """Whether it takes other builds too, by the last client's rule that used it; None for one that no rule used."""
    idle_s: float | None = None
    """How long it has run no build, or guests only; None while it runs another build or boots."""
    notice_s: float | None = None
    """Seconds left of an interruption notice. The daemon leaves a None out of its answer."""
    boot_s: float | None = None
    """Seconds from launch to registration; None while it boots."""
    idle_limit_s: float | None = None
    """How long it may idle before it ends: its boot time, within the pool's bounds."""
    housekeeping: str | None = None
    """A :class:`~pynixd.psi.HousekeepingState`: whether it still works for its pool after its builds. None for one that
    does no such work."""


class GCRunRow(_Model):
    """A run of the collector in progress. nixidae/nixidae#2016."""

    action: str
    """``dry_run`` or ``execute``."""
    phase: str
    """A :class:`~pynixd.gc_activity.GCPhase`."""
    phase_s: float
    age_s: float
    droppable_paths: int | None = None
    """Paths its plan may delete."""
    batch_paths: int | None = None
    """Paths this pass deletes: a target ends it before the whole plan."""
    batch_done: int = 0
    deleted_paths: int = 0
    deleted_bytes: int = 0
    """Over all passes of the run, as the store counts each delete."""


class GCLastRow(_Model):
    """The last run that deleted, or tried to."""

    ended_s: float
    """Seconds since it ended."""
    took_s: float
    paths: int
    bytes: int
    error: str | None = None


class GCSection(_Model):
    """The local store's collector, and how full what holds the store is."""

    used_bytes: int | None = None
    """Of the store's file system, or of its bucket. None until something reads it."""
    capacity_bytes: int | None = None
    usage_age_s: float | None = None
    used_percent: float | None = None
    high_watermark_percent: float | None = None
    """``gc_high_watermark``: over it, a pass starts."""
    target_percent: float | None = None
    """``gc_target_usage``: a pass stops there."""
    max_age_s: int | None = None
    """``gc_max_age``: the pass at ``gc_interval`` takes paths idle for longer."""
    min_life_s: int | None = None
    """``gc_min_life``: a pass keeps the paths used within it."""
    recent_paths: int | None = None
    """The dead paths that kept the last run over its target, because something used them within ``gc_min_life``.
    ``None`` when the target was in reach."""
    recent_bytes: int | None = None
    execute_permitted: bool = False
    """``gc_allow_execute``: without it, no pass deletes."""
    running: list[GCRunRow] = []
    last: GCLastRow | None = None


class FederatedError(_Model):
    error: str


class StateReport(_Model):
    queue: QueueCounts | None = None
    builds: list[BuildRow] | None = None
    stores: dict[str, StoreRow] | None = None
    experiments: list[ExperimentRow] | None = None
    sessions: dict[str, int] | None = None
    clients: list[ClientRow] | None = None
    upstream: list[UpstreamRow] | None = None
    transfers: Transfers | None = None
    totals: Totals | None = None
    benchmark: Benchmark | None = None
    provisioning: list[ProvisionedRow] | None = None
    gc: GCSection | None = None
    loop: LoopRow | None = None
    database: list[DatabaseRow] | None = None
    federated: dict[str, FederatedError | StateReport] | None = None
    """Each other store's answer. :class:`FederatedError` first: with unknown keys
    ignored, ``{"error": ...}`` would also parse as an empty report."""
