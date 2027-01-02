"""Pydantic-settings model for the PYNIXD_CONFIG JSON file and env vars."""

from __future__ import annotations

import itertools
import json
import os
import re
from dataclasses import replace
from enum import StrEnum
from pathlib import Path
from typing import TYPE_CHECKING, Annotated, Any, ClassVar, Literal, Self

from pydantic import (
    BaseModel,
    ByteSize,
    ConfigDict,
    Field,
    ModelWrapValidatorHandler,
    PositiveInt,
    PrivateAttr,
    SecretStr,
    TypeAdapter,
    ValidationError,
    field_validator,
    model_validator,
)
from pydantic_core import InitErrorDetails, PydanticCustomError
from pydantic_settings import (
    BaseSettings,
    PydanticBaseSettingsSource,
    SettingsConfigDict,
)

from nix_daemon_protocol.ids import LOCAL_STORE_ID, StoreId
from pynixd_store.builder.capabilities import MEMORY_LIMIT_FEATURE, RULE_PLUGINS_FEATURE, TREE_NAMES_FEATURE
from pynixd_store.builder.extra import SET_BY_PYNIXD, target_refusal
from pynixd_store.builder.plugin import CONTAINERFILE_FEATURE, EXTRA_PREFIX, IMPURE_CACHE_FEATURE, overlap
from pynixd_store.builder.settings import UNSANDBOXED_FEATURE, enforcement_error
from pynixd_store.developer import Subsystem
from pynixd_store.s3_url import DEFAULT_REGION, S3URLError, https_url, object_url, parse as parse_s3_url
from pynixd_store.store_layout import Overlay, StoreLayout

from .constants import (
    ACCEPT_ANY_HOST_KEY,
    SSH_KEEPALIVE_COUNT_MAX,
    SSH_KEEPALIVE_INTERVAL,
    SSH_KNOWN_HOSTS_FILE,
    SSH_NG_BUILDER_CONNECT_TIMEOUT,
    STALL_TRACEBACK_MAX_BYTES,
)
from .experiments import Experiment
from .nix_config import NixConfig
from .store_mode import Storage
from .unknown_settings import Location, SettingsNotes, dotted, split_unknown

STABLE_CACHE = "https://cache.nixos.org"
"""The cache :attr:`gc_stable` holds stable by default: it removes nothing."""

REMOVED_STORE_KEYS: dict[str, str] = {
    "op_routes": "pynixd answers every operation of a store it manages, and its daemon every operation of a relay",
    "daemon": "a store pynixd manages runs no Nix daemon, and a relay always sends to one",
    "use_db": "pynixd reads the database of a store it manages, and a relay's daemon reads its own",
    "pynixd_writes": "pynixd writes a store it manages, and a relay's daemon writes its own",
}
"""Keys a local store spec does not take any more, and why. :attr:`PynixdSettings.allow_unknown_settings` does
not skip them: an old config that set one would load as a store in the other cell, and move its writes with no error."""


class ScheduleMode(StrEnum):
    """How pynixd assigns builds: auto-detect, proxy-only, or scheduler-only."""

    auto = "auto"
    proxy = "proxy"
    scheduler = "scheduler"


class NoLocalJobs(StrEnum):
    """What a client's ``--max-jobs 0`` makes of a build pynixd could run locally.

    ``remote-only`` is Nix: ``Worker::waitForBuildSlot`` at ``worker.cc:262``
    grants no local slot under 0, and ``worker.cc:351`` fails when no builder
    can take the build. NIX-DEVIATION (#27): the other two build locally
    where Nix fails or delegates. ``remote-first`` builds locally only when no
    remote store could ever take the build; ``one-slot`` reads 0 as 1, which
    ``src/libstore/build/worker.cc`` never does. Each is opt-in,
    and the default stays Nix's. nixidae/nixidae#1003.
    """

    remote_only = "remote-only"
    remote_first = "remote-first"
    one_slot = "one-slot"


if TYPE_CHECKING:
    from collections.abc import Iterable

    from .store import (
        DaemonStore,
        ExternalUnixStore,
        GhaCacheStore,
        HTTPBinaryCacheStore,
        LocalBinaryCacheStore,
        LocalStore,
        LocalStoreSubstituter,
        NixkubeStoreRequest,
        S3BinaryCacheStore,
        SSHSocketStore,
        SSHSubprocessStore,
        Store,
    )
    from .store.build_pods import BuildPodStore
    from .store.s3_binary_cache import PoolResultsStore
    from .store.served import ServedLocalStore
    from .substituters import CacheSubstituter, Substituter


def _feature_matrix_from_config(
    systems: set[str] | None,
    system_features: set[str],
) -> dict[str, set[str]] | None:
    """Convert config-level systems + system_features into a feature_matrix.

    Returns None if both are empty/default (meaning: probe at startup).
    """
    if systems and system_features:
        return {s: set(system_features) for s in systems}
    if systems:
        return {s: set() for s in systems}
    if system_features:
        raise ValueError(
            "system_features specified without systems; specify systems to create a feature_matrix",
        )
    return None


class StoreRankingSettings(BaseModel):
    """Configurable weights for the telemetry-driven store ranking algorithm."""

    cpu_idle_weight: float = 100.0
    """Points for CPU availability: (1.0 - cpu_utilization) * cpu_idle_weight."""

    cpu_pressure_penalty: float = 50.0
    """Penalty for CPU PSI ``some avg10``, a percent: -(cpu_psi / 100 * cpu_pressure_penalty)."""

    io_pressure_penalty: float = 50.0
    """Penalty for IO PSI ``some avg10``, a percent: -(io_psi / 100 * io_pressure_penalty)."""

    concurrency_penalty: float = 50.0
    """Penalty per running build: -(running_builds * concurrency_penalty)."""

    thundering_herd_penalty: float = 100.0
    """Penalty per build assigned in current scheduling pass: -(assigned * penalty)."""

    remote_setup_seconds: float = Field(default=1.0, ge=0.0)
    """Seconds every delegation to a remote store is expected to cost before
    and after its build, beside the bytes it moves: the connection, the
    handshake, the input query and the output copy. Measured phases leave this
    out: a trivial ``runCommand`` delegated to sg1 records 0 bytes to send, yet
    the client waits for each round trip (nixidae/nixidae#1125). A guess, not a
    measurement."""

    transfer_penalty_per_second: float = 10.0
    """Penalty per expected second of delegation, measured per store: -(seconds * penalty).

    The local store pays none. 10 makes a 10 s transfer weigh one fully busy
    CPU (:attr:`cpu_idle_weight`). A guess, not a measurement: nixidae/nixidae#1001.
    """

    time_penalty_per_second: float | None = None
    """Penalty per expected second of the whole build on each store, the local store included.

    The seconds are :attr:`StoreEstimate.total_seconds`: inputs, dispatch, build
    and pull, from the build's history. Where a store has one, it replaces
    :attr:`transfer_penalty_per_second`, which prices only a remote's transfer.
    ``None`` keeps the transfer cost alone. nixidae/nixidae#1125.
    """

    cpu_reference_seconds: float | None = None
    """The expected build seconds at which the CPU terms count in full.

    A shorter build gains less from an idle CPU and crowds a store less, so
    its CPU idle, CPU pressure and herd points scale by
    ``expected / cpu_reference_seconds``. The scaled
    points order the stores; :attr:`min_schedule_score` reads the unscaled load,
    so a full store stays full. ``None`` counts them in full.
    nixidae/nixidae#1125.
    """

    per_core_load: bool = False
    """Price a running build, and one assigned in this pass, at one core's share of :attr:`cpu_idle_weight`.

    A store then fills when its builds match its cores, and not after the
    one or two builds that :attr:`concurrency_penalty` and :attr:`thundering_herd_penalty`
    allow an idle store at any size. Those two stay the price for a store
    whose cores are unknown. nixidae/nixidae#1125.
    """

    local_wins_ties: bool = False
    """The local store ranks first among equal scores; otherwise last, as a fallback (nixidae/nixidae#1001)."""

    explore_share: float = Field(default=0.0, ge=0.0, le=1.0)
    """The fraction of builds that go to a random roomy candidate other than
    the best-ranked one. A store's estimate for a derivation shape changes
    only when the store builds that shape, so with none an estimate that went
    stale stays stale (nixidae/nixidae#1125). Buildbarn and icecream do the
    same.

    Only a store whose estimate is over 24 hours old, or absent, is a
    candidate, and never a machine of a pool (nixidae/nixidae#2337). A store
    whose setup time and transfers alone take as long as the whole
    build on the best store is none either (nixidae/nixidae#2433). The
    age is read with the estimates of :attr:`time_penalty_per_second`: when
    nothing reads those, every store counts as old, and none as too slow."""

    prefer_local_weight: float = 10.0
    """A ``preferLocalBuild`` derivation waits for a local slot until the wait
    passes this many times the best remote's delegation seconds. A guess, not
    a measurement: nixidae/nixidae#1001."""

    unmonitored_penalty: float = 1000.0
    """Penalty for a store with no CPU or pressure figure: -(unmonitored_penalty).

    Such a store still gets builds, and a :attr:`min_schedule_score` does not apply
    to it, but it ranks under every store pynixd can see. That holds for a
    builder that refuses SFTP and exec, and for one with ``monitor = false``.
    10 times :attr:`cpu_idle_weight`: a monitored store wins until its own
    penalties pass this. A guess, not a measurement: nixidae/nixidae#1016.
    """

    min_free_bytes: int = 2 * 1024**3
    """A store whose last sample shows less free disk than this, over its host's own ``min-free``, gets no build.

    A pynixd peer reports its ``min-free`` with each sample (:attr:`DiskSpace.floor_bytes`); other hosts count 0.
    nixidae/nixidae#1013.
    """

    memory_headroom_bytes: int = Field(default=1024**3, ge=0)
    """Memory left free beside a build's expected peak when placement picks its cores; the pressure limiter's
    :attr:`min_available_memory_mb` by default. nixidae/nixidae#1558."""

    disk_full_hold_seconds: float = 600.0
    """How long a store that reports no disk figure is held back after "No space left on device"."""

    keep_failed_on_builders: bool = True
    """Send a client's ``--keep-failed`` to the builders.

    ``False`` where no client can read a builder's disk, such as a pod: the build directory goes, and the client
    hears that. Each kept one would fill the builder until the pod ends. nixidae/nixidae#2310."""

    no_local_jobs: NoLocalJobs = NoLocalJobs.remote_only
    """What a client's ``--max-jobs 0`` means; :class:`NoLocalJobs` has the three answers."""

    min_schedule_score: float | None = None
    """The load score under which a store gets no build; ``None``: the score orders the stores and drops none.

    The build limit (:class:`PressureSettings`) is what protects a machine. A minimum also holds a build back when
    no other store can take it: the score counts work that is not pynixd's, and at 0 a machine with every core
    busy starts nothing until that work ends, and an idle one of any size takes two builds.
    nixidae/nixidae#2023."""


class PlacementTraceSettings(BaseModel):
    """Each placement decision as a trace span. nixidae/nixidae#1070."""

    enabled: bool = False
    """Off unless asked for. It needs :attr:`TracingSettings.endpoint`. pynixd then prices each store for each build,
    and makes one span of about 2 kB for each decision."""

    max_age: float = 7 * 24 * 3600.0
    """Seconds that a decision of an older pynixd stays in the store database, where that one wrote them."""

    sweep_interval: float = Field(default=600.0, gt=0)
    """Seconds between two sweeps of old rows, also when the trace is off."""

    sweep_chunk: int = 500
    """Decisions one sweep transaction deletes, with their stores.

    A sweep deletes the oldest rows in chunks of this size, one transaction
    each, so the write lock of the store database stays short and the freed
    pages are contiguous.
    """

    repeat_interval: float = 30.0
    """A waiting build sends the same decision again after this many seconds.

    A pass ranks every pending build again, so each pass would otherwise
    send one decision for each waiting build. A changed outcome or reason
    goes at once.
    """


class TracingSettings(BaseModel):
    """OpenTelemetry spans of each build's life, sent over OTLP/HTTP. nixidae/nixidae#1570."""

    endpoint: str | None = None
    """The OTLP/HTTP traces URL, such as VictoriaTraces' ``http://host:10428/insert/opentelemetry/v1/traces``.
    ``None`` sends nothing and starts no exporter."""

    bearer_token_file: Path | None = None
    """A file that holds a bearer token, sent as ``Authorization: Bearer <token>``. Read once, at start."""

    service_name: str = "pynixd"
    """The ``service.name`` of each span."""

    queue_size: int = Field(default=8192, ge=1)
    """Ended spans the exporter's thread holds. Past it, each new span drops the oldest one, and
    ``pynixd_tracing_spans_dropped_total`` counts it. A busy host ends about 6,000 in 5 s."""

    schedule_delay: float = Field(default=5.0, gt=0)
    """Seconds between two exports, unless a full batch goes first."""

    export_timeout: float = Field(default=10.0, gt=0)
    """Seconds one export request may take."""

    shutdown_timeout: float = Field(default=5.0, ge=0)
    """Seconds pynixd waits at exit for the last spans to go out. A dead endpoint delays exit by no more."""

    slow_op_seconds: float = Field(default=1.0, ge=0)
    """A client operation other than a build or a transfer becomes a span when it takes this long, or fails."""

    builders: bool = False
    """Fetch the spans of the machines that :attr:`PynixdSettings.provisioning` rents, and send them to :attr:`endpoint`
    too. Their ``service.name`` is :attr:`service_name` with ``-builders`` after it. ``docs/design/builder-traces.md``."""


class DeveloperSettings(BaseModel):
    """Options for a person who works on pynixd, or looks for a fault in it. Any of them can change or go away in any
    version, and no deployment needs one."""

    trace: list[Subsystem | Literal["all"]] = Field(default_factory=list)
    """Write each decision of these parts to the log, whatever :attr:`PynixdSettings.log_level` is: ``builds``,
    ``scheduling``, ``yielding``, or ``all``."""

    @property
    def subsystems(self) -> frozenset[Subsystem]:
        return frozenset(Subsystem) if "all" in self.trace else frozenset(map(Subsystem, self.trace))


class PodRequestSettings(BaseModel):
    """How a pod's memory request follows the builds here, by ``pods/resize``. nixidae/nixidae#1544.

    The pod is a placeholder on this node, and not pynixd's own: the scheduler preempts a pod of low priority for
    one that does not fit beside its request, and a preempted builder loses every build it runs. A placeholder of a
    lower priority goes in its place, and :attr:`PressureSettings.memory_floor_mb` makes the builds give way.
    """

    model_config = ConfigDict(extra="forbid")

    selector: str
    """The label selector of the placeholder pods, one on each node; pynixd takes the one on ``KUBE_NODE_NAME``."""
    builders: str | None = None
    """The label selector of the builder pods, pynixd's own (``KUBE_POD_NAME``) among them. With it, a new builder asks
    also for what the one before it still holds, until that pod is gone."""
    container: str
    """The placeholder's container."""
    base_mb: int = Field(default=1, ge=1)
    """MiB the placeholder asks for with no build."""
    step_mb: int = Field(default=512, ge=1)
    """The request moves in steps of this many MiB, so a build that grows is a few patches."""
    lower_after: float = Field(default=30.0, ge=0)
    """Seconds the builds hold less before the request falls. A rise is written at the next sample."""


class SwapHoldSettings(BaseModel):
    """Where pynixd finds two settings of the machine's kernel. nixidae/nixidae#2208.

    While builds run and for 30 s after, pynixd holds ``vm.swappiness`` at 1 and the multi-generational LRU off, then
    writes the machine's own values back. A ``vm.swappiness`` of 0 stays, and then pynixd changes neither. With
    :attr:`PressureSettings.machine_memory_socket`, the files are arguments of the program at the other end, and none is
    set here.
    """

    model_config = ConfigDict(extra="forbid")

    swappiness: Path = Path("/proc/sys/vm/swappiness")
    """``vm.swappiness``, as a file that pynixd may write."""
    lru_gen: Path = Path("/sys/kernel/mm/lru_gen/enabled")
    """A kernel without the multi-generational LRU has no such file, and needs none."""
    saved: Path | None = None
    """A file for the machine's own values meanwhile, so that the next pynixd restores what a killed one left. It must not
    outlive a boot."""


class PressureSettings(BaseModel):
    """How the pressure of a builder moves its build limit. Issue #98.

    A store runs at most its build limit of builds, between 1 and the size of
    its build pool. Each signal has a high mark and a low mark. Past a high
    mark the limit falls; under every low mark, with each slot in use, it
    rises; between the two it holds, so one noisy sample cannot flap it.

    Pressure is PSI ``avg10`` in percent of wall time, for the whole machine.
    """

    enabled: bool = True
    """Off: the limit is the build pool size, and nothing moves it."""

    interval: float = 2.0
    """Seconds between two samples. The kernel updates ``avg10`` every 2 s."""

    memory_full_high: float = 2.0
    """The high mark of ``memory`` ``full``; :attr:`memory_full_low` is the low one."""
    memory_full_low: float = 0.5
    """``memory`` ``full``: each task stalls on memory. Past 2 % the machine thrashes."""

    memory_full_below_available: float = 0.25
    """``memory`` ``full`` counts only while ``MemAvailable`` is under this share of ``MemTotal``.

    Swap-in of idle pages stalls their owners, and the kernel counts that as
    host-wide ``full``: dynhetz read ``full avg10=1.67`` with 38 of 64 GB free and
    17 GB swapped out, which held the limit at 1. nixidae/nixidae#1260."""

    io_full_high: float = 25.0
    """The high mark of ``io`` ``full``; :attr:`io_full_low` is the low one."""
    io_full_low: float = 10.0
    """``io`` ``full``. Network storage idles at several percent; dynhetz measured 3 %."""

    cpu_some_high: float = 60.0
    """``cpu`` ``some`` at or past this holds the limit. CPU pressure never lowers
    it: a builder with every core busy is the goal, and it does not thrash."""

    load_per_core_high: float = 1.5
    """The 1-minute load average per core that holds the limit, read only on
    a builder with no PSI."""

    min_available_memory_mb: int = 1024
    """``MemAvailable`` under this lowers the limit, and twice this holds it."""

    memory_floor_mb: int | None = Field(default=None, ge=0)
    """MiB of the machine's memory that builds in pynixd's own sandbox leave free; ``None``: no limit.

    pynixd moves ``memory.max`` of the cgroup that holds its builds as the machine's free memory moves, and gives the
    builds no swap. At the limit the kernel ends one whole build, and nothing outside the builds. A build that ends so
    runs again with fewer cores, then on another store. pynixd's own limits, such as a pod's, count too. It needs a
    delegated cgroup, and does nothing for a store whose Nix daemon builds. nixidae/nixidae#1544."""

    others_cgroup: Path | None = Path("/sys/fs/cgroup")
    """The cgroup of the machine's other work, for :attr:`memory_floor_mb`; ``None``: other work gives nothing way, and only
    the limits that pynixd sees count. The default is all of the machine.

    The floor stays free below the ``memory.max`` of this cgroup too. And its page cache counts as free for builds, so pynixd
    drops page cache ahead of them until the floor is free, and the kernel need not swap out other work to make room: that
    of its builds first, then its own, then that of this cgroup. This cgroup gives way only while builds run and shortly
    after. While other work reads back at once what it lost, pynixd waits, and
    :attr:`swap_hold` alone keeps it out of swap. It needs Linux 6.9, and to write the ``memory.reclaim``.

    Name a slice here when the machine protects one with ``MemoryMin=`` or ``MemoryLow=``: a request above it takes from
    what is not protected alone. In a container, a directory with the ``memory.max``, ``memory.current``, ``memory.stat``
    and ``memory.reclaim`` of a cgroup that it cannot see. The kubelet limits all pods together to the node's memory less
    what it reserves for the system, and at that limit the kernel takes the builder's whole container. nixkube's NRI plugin
    mounts the first three of all pods at ``/run/nixkube/kubepods``. nixidae/nixidae#1544, nixidae/nixidae#2276."""

    machine_memory_socket: Path | None = None
    """The Unix socket of a ``pynixd machine-memory`` that drops the page cache of :attr:`others_cgroup` in pynixd's place;
    ``None``: pynixd does it. Whoever writes a ``memory.reclaim`` chooses the amount, and may have other work swapped out.
    So a pynixd in a container gets no such file, and says only that the machine is short. With :attr:`swap_hold` too, it
    says when builds run, and the other end holds those settings. While nobody listens there, other work keeps its page
    cache, and the kernel may swap. nixkube's node builder has it in a container of its own."""

    swap_hold: SwapHoldSettings | None = None
    """Have the kernel swap only as its last resort while builds run; ``None``: its settings stay. Else a build that writes
    large files can have other work swapped out, whatever memory is free. It needs a delegated cgroup.
    nixidae/nixidae#2208."""

    yield_cpu: bool = False
    """Whether builds in pynixd's own sandbox get only the CPU that the machine's other work leaves idle.

    Without it they count as pynixd does: a pod, or a service, with its one weight. pynixd moves ``cpu.max`` of the cgroup
    that holds its builds. On a machine whose other work wants every core they keep :attr:`yield_cpu_least_cores`. It
    needs a delegated cgroup. nixidae/nixidae#1544."""

    yield_cpu_least_cores: float = Field(default=0.05, gt=0)
    """The cores that all builds together keep with :attr:`yield_cpu`, however busy the machine is. More ends builds
    sooner on a busy machine, and takes as much from the other work."""

    yield_disk_ms: float | None = Field(default=None, gt=0)
    """Milliseconds an I/O of the disk may wait before builds in pynixd's own sandbox give way; ``None``: no limit.

    While something else uses the disk and it answers more slowly than this, pynixd lowers ``io.max`` of the cgroup that
    holds its builds. Alone on the disk they are not limited. It works without an I/O scheduler. pynixd also learns how
    long each neighbour waits while builds do next to nothing. For one that is slower than this by itself, a wait above
    its usual ones counts in place of this (:attr:`yield_disk_slowdown`).

    The limit is on the file system of Nix's ``build-dir`` when that is set, else on the store's. Set it only when builds
    alone write that file system: other work there waits for the data of the builds, and a limit makes that longer. With
    a ``build-dir`` elsewhere, what a build writes to its outputs has no limit. nixidae/nixidae#1544."""

    yield_disk_slowdown: float = Field(default=0.1, ge=0)
    """How much longer than usual a neighbour may wait beside builds, for one that is slower than :attr:`yield_disk_ms`
    by itself: 0.1 is a tenth. What its wait varies by itself comes on top. More makes builds faster on a slow disk,
    and the neighbour slower."""

    yield_disk_least_mb: int = Field(default=5, ge=1)
    """The MiB each second that builds may read, and may write, with :attr:`yield_disk_ms`, however long others wait."""

    yield_disk_least_ios: int = Field(default=20, ge=1)
    """The I/Os each second that builds keep in the same way, for reads and for writes. A build that syncs many small
    files, as a database's test does, gets about one file for each."""

    pod_request: PodRequestSettings | None = None
    """In a Kubernetes pod that builds: keep a placeholder pod's memory request at what the builds hold, so the
    scheduler counts it. ``None``: it counts nothing. It needs :attr:`memory_floor_mb`. nixidae/nixidae#1544."""

    build_cgroup: Path | None = None
    """The cgroup v2 directory the local store's builds run in, such as
    ``/sys/fs/cgroup/system.slice/nix-daemon.service``. Its memory limits, and its ancestors', bound the room, and its
    ``memory.pressure`` and ``io.pressure`` are the memory and IO signals. ``None``: the host's, or
    for a store that pynixd manages, the cgroup that it makes for its builds. The NixOS module sets the daemon's unit for a
    store whose builds the daemon runs. Leave it ``None`` with :attr:`memory_floor_mb`: placement reads the limit of this
    cgroup, and the floor moves the limit of pynixd's own. nixidae/nixidae#1568."""

    builds_parent: Path | None = None
    """The cgroup v2 directory below which builds in pynixd's own sandbox run, such as
    ``/sys/fs/cgroup/builds.slice/nixkube.service``; ``None``: below pynixd's own.

    The kernel weighs a cgroup against its siblings alone. In a pod, or in a service, builds have that one's weight against
    the machine's other work. Below a cgroup with a low ``CPUWeight`` and ``IOWeight`` they come after it, and pynixd itself
    does not. It must be a unit that systemd delegates (``Delegate=``) with ``cpu``, ``io`` and ``memory``, whose own process
    is in a ``DelegateSubgroup=``. A container has to be privileged. The store does not start without it, and a build that
    gets no cgroup there fails here. nixidae/nixidae#2324."""

    @model_validator(mode="after")
    def _the_other_end_has_the_files(self) -> PressureSettings:
        if self.machine_memory_socket is not None and self.swap_hold is not None and self.swap_hold.model_fields_set:
            raise ValueError(
                "with pressure.machine_memory_socket, the files of pressure.swap_hold are arguments of"
                " `pynixd machine-memory`: set swap_hold = {}"
            )
        return self

    decrease_factor: float = 0.5
    """A fall sets the limit to this share of the builds that run."""

    increase_step: int = 1
    """A rise past slow start adds this many builds."""

    settle: float = 10.0
    """Seconds after a change before the next one. ``avg10`` needs about 10 s to
    show what a change did; a shorter wait reacts to the old load."""

    agent: bool = True
    """Sample an SSH builder with ``pynixd-agent``. Off, or on a builder that
    cannot run it, pynixd polls the same files over SFTP."""

    agents: dict[str, Path] | None = None
    """System to ``pynixd-agent`` binary. ``None`` reads ``PYNIXD_AGENTS``, which the
    package sets to the agent of its own system."""

    initial_limit: int | None = None
    """The limit of the first sample. ``None`` takes the core count of the
    builder, or 1 when it is unknown. Until the first fall the limit doubles
    at each rise, from this number."""


class StoreSpecBase(SettingsNotes):
    """Common settings shared by all store specs."""

    internal_fields: ClassVar[frozenset[str]] = frozenset({"settings"})

    store_id: StoreId | None = None
    """The store's name in logs, metrics and ``pynixd state``. ``None`` takes its key in :attr:`stores`."""
    systems: set[str] | None = None
    """The systems the store builds, such as ``x86_64-linux``. ``None`` asks the store at startup with probe builds,
    for ``x86_64-linux``, ``aarch64-linux`` and ``aarch64-darwin``. Name every system of a store that builds another
    one, such as ``i686-linux``."""
    system_features: set[str] = Field(default_factory=set)
    """The features the store builds for each of :attr:`systems`, such as ``kvm``. Needs :attr:`systems`."""
    feature_matrix: dict[str, set[str]] | None = None
    """The features for each system, where they differ: ``{"x86_64-linux": ["kvm"], "i686-linux": []}``."""
    nix_bin: str = "nix"
    """The ``nix`` program that the store runs, a name or a path."""
    idle_ttl: float = 10.0
    """Seconds an unused connection stays in the pool."""
    read_timeout: float = 300.0
    """Seconds a pure database read may wait for this store's answer.

    Only reads that take no lock: a GC, a build and anything that waits on
    the GC lock can be silent for a long time and are never cut off.
    ``pynixd state`` shows those instead (#93).
    """
    max_lifetime: float = 300.0
    """How long a pooled connection may serve before the pool retires it.

    A worker of the daemon holds a temporary root for each path that it
    builds or substitutes, and it releases those roots when it exits. A
    pooled connection keeps that worker alive, so a connection in steady
    use holds every root it ever made. Zero turns the rule off. Issue #20.
    """
    priority: float = 1.0
    """For a builder, a factor on its final score: over 1 it gets more builds, under 1 fewer. Among substituters,
    the lowest number is asked first."""
    trusted: bool = True
    """Import a substitute from this store without checking its signatures, as Nix's ``?trusted=1``.

    A store in the configuration is a builder or a peer, and its outputs are
    unsigned, so it is trusted by default (nixidae/nixidae#1008).
    A binary cache is not. A store that a substituter URL opens takes the
    URL's :attr:`trusted`, false when absent, as in Nix (:mod:`pynixd.store_url`).
    """
    want_mass_query: bool | None = None
    """``?want-mass-query=``: whether ``QuerySubstitutablePaths`` asks this store (``store-api.cc:526``).

    ``None`` is Nix's default: false, and a binary cache reads it from its ``nix-cache-info``
    (``binary-cache-store.cc:66``, which only sets the default).
    """
    score_penalty: int = 0
    """Points taken from the store's score, so that it ranks under an equal store."""
    system_score_penalty: dict[str, int] = Field(default_factory=dict)
    """:attr:`score_penalty` for one system's builds only, added to it: a store that should rank under another
    for that system, and as usual for every other."""
    mandatory_features: set[str] = Field(default_factory=set)
    """Features a derivation must require to build here: column 7 of a machines line (``Machine::mandatoryMet``)."""
    fetch_fixed_inputs_from: int | None = Field(default=None, ge=0)
    """NAR bytes from which a fixed-output input this builder lacks is fetched here, not pushed; ``None``: never.

    The builder builds the input's fixed-output derivation, so it downloads from upstream and checks the hash.
    For a builder whose link to the internet is faster than its link to pynixd: an EC2 builder took the
    Chromium sources at 9 MB/s from dynhetz. A fetch that fails falls back to the push.
    ``docs/design/fixed-input-fetch.md``."""
    unreachable_wait: float = Field(default=600.0, ge=0)
    """Seconds a build waits for this store while no new connection to it succeeds, or while the store is in
    cooldown, before the build counts the store as failed.

    A connection that fails before a request reaches the store is no attempt of the build: the store is
    restarting, or another replica takes it over. The circuit breaker keeps the build off the store meanwhile,
    and the scheduler runs a pass when the wait ends. nixidae/nixidae#1901."""
    pool: str | None = None
    """The provisioning pool that launched this builder (a reverse store); a client's ``builders`` may name it."""
    last_resort: bool = False
    """Build here only what no other store can: capability, never offload.

    A derivation goes to a last-resort store only when no other healthy
    store that takes builds supports its system and features, or each that does
    already failed it. Load, disk and the ranking do not count: a busy
    regular store means wait, not move. For borrowed machines, such as the
    nix-community builders. nixidae/nixidae#1018.

    A store of build pods also takes a build that outgrew its machine, or whose
    regular stores all had no memory for builds, too little disk or no health
    sample for 10 minutes.
    """
    last_resort_systems: set[str] = Field(default_factory=set)
    """Systems this store builds as :attr:`last_resort` does, and every other system as usual.

    For a system the store runs slowly, such as aarch64-linux under QEMU
    binfmt: a native builder takes it while one is registered.
    """
    gc_enabled: bool = True
    """Whether the garbage collector works on this store."""
    gc_max_age: int | None = Field(default=None, ge=0)
    """Seconds since last reference after which a dead path may be collected.

    ``None`` keeps the substituter rule: nothing leaves unless a :attr:`gc_defer`
    store or the cold tier holds it. A number picks the age rule instead, which needs no
    substituter: dead and unreferenced for that long goes, live and fresh
    stays. Over :attr:`gc_target_usage` the age does not protect a path: every
    dead path may go, until the target. Setting it is the operator taking
    ownership of the store's old paths, on a store whose losses do not matter or whose caches can replace
    them. The same age deletes the derivation plugins' state when no target
    applies to it (``docs/glossary.md``, Plugin State).
    """
    gc_min_life: int | None = Field(default=None, gt=0)
    """Seconds since last reference during which a pass keeps a dead path, even over :attr:`gc_target_usage`.

    ``None`` takes a large path minutes after its last use, because a pass orders by bytes times idle time. A path
    counts as young when a young path refers to it. A pass that then frees too little ends over its target and logs
    ``gc_target_out_of_reach``. Only over :attr:`gc_full_usage` the young ones go too, the oldest and largest first.
    It needs :attr:`gc_max_age`, and is not longer. nixidae/nixidae#2362.
    """
    gc_full_usage: float = Field(default=0.95, gt=0, le=1)
    """Disk usage fraction over which :attr:`gc_min_life` protects no path, until the usage is at the fraction again.

    A full disk stops every build, and to build a young path again costs less. A target over it takes its place.
    """
    gc_target_usage: float | None = Field(default=None, gt=0)
    """Disk usage fraction at which a collection pass stops early: the low watermark.

    On a bucket store the fraction is of :attr:`LocalSocketStoreSpec.bucket_capacity`.

    ``None`` deletes the whole plan at once. A number bounds the pass by
    pressure instead: at or under the fraction it deletes no path, and over it
    the paths with the most bytes times idle time go first, until the usage is
    at the fraction. A pass that cannot read the usage deletes no path. The
    paths that refer to a deleted path go with it, and their bytes count. On a disk, a number at or above one deletes no path. Over the target after the paths, the
    derivation plugins' state on the same disk goes, oldest first (``docs/glossary.md``,
    Plugin State).
    """
    gc_allow_execute: bool = False
    """Whether the collector may delete.

    Off, the hourly pass and the watermark delete nothing, and ``pynixd gc --execute``
    is refused. ``pynixd gc`` still says what a pass would delete.
    """
    gc_defer: bool = False
    """Whether a path this store holds may leave the local store.

    Off everywhere, so a store that nothing declares drops nothing. An
    air-gapped lab therefore keeps every path until somebody names a
    substituter to defer to. The flag sits on the spec and not in a list of
    settings, because a substituter that :meth:`Server.__init__` reads out of
    ``nix.conf`` has no spec: naming one of those would need a second naming
    scheme over the generated store ids.
    """
    gc_stable: bool | None = None
    """Whether this store keeps every path it ever held, so a path it holds needs no cold-tier copy.

    ``None`` is the store kind's default: true for ``https://cache.nixos.org``, which removes nothing,
    false for the rest. A cold tier (:attr:`gc_cold`) uploads a closure without the paths a stable store
    holds. nixidae/nixidae#1417.
    """
    no_schedule: bool = False
    """Send no build to this store. It still serves paths."""

    @model_validator(mode="after")
    def _min_life_within_the_age(self) -> Self:
        if self.gc_min_life is None:
            return self
        if self.gc_max_age is None:
            raise ValueError("gc_min_life needs gc_max_age: only the age rule orders paths by their last use")
        if self.gc_min_life > self.gc_max_age:
            raise ValueError("gc_min_life must not be over gc_max_age: a path that old may go at any time")
        return self

    probe: bool | None = None
    """Whether to find the store's systems and features with probe builds. ``None`` probes when the configuration names
    none."""
    store_path: Path = Path("/")
    """The root of a chroot store, which ``nix daemon --store`` takes.

    ``/`` is the store of the machine. Three specs declared this with the same
    default, and ``store/daemon.py`` read it with :func:`getattr` because the base
    did not have it.
    """
    pressure: PressureSettings | None = None
    """This store's pressure settings; ``None`` takes :attr:`PynixdSettings.pressure`."""
    max_connections: int | None = None
    """Connections to this store at once, both pools. ``None`` takes the
    transport's default: 64 on a Unix socket, ``MaxSessions`` less two over SSH
    sessions. The build pool's share is the ceiling of the build limit, so a
    high number here lets pressure decide. An idle nix-daemon worker costs
    about 1 MiB (issue #98)."""
    transfer_connections: int | None = None
    """How many of :attr:`max_connections` serve transfers and reads; ``None`` is a
    quarter, at least 2."""
    settings: PynixdSettings | None = None
    reconnect: bool = True
    """Try a store that failed again, with a growing delay."""
    reconnect_min_delay: float = 1.0
    """Seconds before the first new try."""
    reconnect_max_delay: float = 300.0
    """The longest delay between two tries, in seconds."""

    def layout(self) -> StoreLayout:
        """The three directories of the store that this spec names.

        A store that is not relocated has the layout of the chroot that
        :attr:`store_path` names, and ``/`` is the store of the machine.
        :class:`LocalSocketStoreSpec` overrides this, because only a local store can
        put its store directory and its state directory in two places.
        """
        return StoreLayout.chroot(self.store_path)

    def _effective_feature_matrix(self) -> dict[str, set[str]] | None:
        if self.feature_matrix is not None:
            return self.feature_matrix
        return _feature_matrix_from_config(self.systems, self.system_features)

    def stable_by_default(self) -> bool:
        """What :attr:`gc_stable` is when unset."""
        return False

    def reference_key(self) -> object | None:
        """What makes two substituter URLs one store, or ``None`` when no URL names this kind.

        Nix's ``StoreConfig::getReference``: another ``?trusted=`` is another store.
        :mod:`pynixd.store_url` compares a URL's spec with every running store by it.
        """
        return None

    store_class: ClassVar[str | None] = None
    """The :mod:`pynixd.store` name :meth:`to_store` builds, for :meth:`load_backend`; ``None`` for a store no client names."""

    def load_backend(self) -> None:
        """Import the module of :attr:`store_class`. It blocks: a store a client names loads in a worker thread, not on the
        event loop, and a daemon loads no backend that neither its settings nor a client name."""
        if self.store_class is not None:
            from .store import load  # noqa: PLC0415 -- `store` imports this module

            load(self.store_class)

    def to_store(self, store_id: str) -> Store:
        raise NotImplementedError(f"{type(self).__name__} must implement to_store()")

    def to_substituter(self, store: Store) -> Substituter:
        """*store*, which this spec made, as a substituter with this spec's policy."""
        from .substituters import Substituter

        return Substituter(store, priority=self.priority, trusted=self.trusted)


class BuildVmSpec(BaseModel):
    """A sandboxed build in a libkrun microVM, around the namespace helper (nixidae/nixidae#1186).

    The guest sees only the build's input closure, through a read-only DAX share, so it keeps no copy of the
    store in its own memory. A build without the sandbox, a build for another system, and a ``uid-range`` or
    ``reapi`` build stay on the host (:func:`pynixd_store.builder.site.choose_site`), and so do a fixed-output and
    an impure build unless :attr:`network` is on.

    On a Mac the guest builds aarch64-linux and, through Rosetta, x86_64-linux, and nothing for darwin
    (nixidae/nixidae#1149). :attr:`network` is an error there. The Mac refuses a fixed-output or impure Linux
    build, so a remote builder must take it.
    """

    memory_mib: int = Field(default=2048, gt=0)
    """The guest's memory. Freed pages go back to the host (free page reporting)."""
    cpus: int = Field(default=2, gt=0, le=255)
    """Virtual CPUs of each microVM."""
    dax_window_mib: int = Field(default=4096, ge=0)
    """The address space the guest maps the store through. It costs no host memory. On a Mac it must be
    above 0: libkrun fails to map an empty window and the guest does not boot (measured)."""
    disk_gib: int = Field(default=1024, gt=0)
    """The build directory's size: a sparse image on the host's disk (XFS with a 64 MiB log; ext4 on a Mac),
    which costs what the build writes. A build that fills it fails with ENOSPC; the host's memory never holds
    it."""
    network: Annotated[
        bool,
        Experiment(
            replaces="a fixed-output or impure build runs in the namespace helper alone",
            issue=1186,
            tests=("tests/functional/test_build_vm.py",),
        ),
    ] = False
    """Run fixed-output and impure builds in the VM too, on a NIC that passt serves.

    passt carries the guest's TCP, UDP and ICMP out through the host's own sockets, and the guest's DNS to the
    host's resolver. NIX-DEVIATION (#27): Nix's fixed-output sandbox shares the host's network namespace
    (``linux-derivation-builder.cc:576``: ``CLONE_NEWNET`` for a sandboxed derivation alone), so a fetch reaches every service on the host's loopback and can listen
    on the host's interfaces. In the VM a fetch reaches neither: passt maps no host loopback and forwards no
    port to the guest. A fetch from ``http://127.0.0.1:...`` fails here and works in Nix. Measure how many
    fixed-output builds fetch from the host's loopback to reverse it. A sandboxed build gets no NIC.
    """


class DarwinBuildVmSpec(BaseModel):
    """A sandboxed darwin build in a macOS guest started from a snapshot (nixidae/nixidae#1168).

    The guest runs the darwin helper, profile and all, and sees the build's input closure alone through a
    read-only share. A build without the sandbox, a build for another system and a recursive build stay on the
    host (:func:`pynixd_store.builder.site.choose_site`).
    """

    snapshot: Path
    """A directory ``darwin_builder.py save`` made with ``PYNIXD=1`` (``vivarium/docs/design/macos-guest-spike``)."""


class RunnerSandboxSpec(BaseModel):
    """A build pod's runner container (:mod:`pynixd_store.builder.runner`, nixidae/nixidae#1560)."""

    top: Path = Path("/build/runner")
    """The build's top directory; the runner mounts its ``build`` directory at ``/build`` by subPath."""
    ready: Path = Path("/build/runner-ready")
    """The file the controller's postStart hook waits for: the runner starts once it exists."""
    container: str = "runner"
    """The container's name in the pod template."""
    root: Path = Path("/nix/runner")
    """The runner's chroot in the controller's farm: nixkube binds the runner's store at ``root/nix/store``."""
    launch: Path | None = None
    """The directory shared with the runner's ``/bin/launcher`` (:data:`pynixd_store.builder.runner.LAUNCH_LOG`). Set, the
    build's log and exit status come through it, and the controller needs no access to the Kubernetes API."""


class OverlaySpec(BaseModel):
    """A ``local-overlay://`` store: :attr:`store_path` is the merged directory, an OverlayFS mount that pynixd does not make.

    pynixd builds the daemon's store URI from these, as it does ``--store <root>`` for a chroot store.
    """

    lower_store: Path
    """The root of the lower store, a plain local store: its paths are at ``<lower_store>/nix/store``."""
    upper_layer: Path
    """OverlayFS's upper directory."""
    check_mount: bool = True
    """``check-mount``: the daemon refuses to start when the mount's lowerdir or upperdir is not these."""
    remount_hook: Path | None = None
    """``remount-hook``: run with the store directory after a delete under the upper layer."""


class KubernetesRouteSpec(BaseModel):
    """The holder steers selector-less Services to its pod: ``docs/design/kubernetes-ha-routing.md``.

    The pod needs :attr:`PynixdSettings.pod_name`, :attr:`PynixdSettings.pod_ip` and
    :attr:`PynixdSettings.pod_namespace` from the downward API, and a Role with ``endpointslices`` and ``leases``.
    """

    model_config = ConfigDict(extra="forbid")

    services: list[str] = Field(min_length=1)
    """The Services the holder writes an EndpointSlice ``<service>-holder`` for."""
    ports: dict[str, int] = Field(min_length=1)
    """The ports of this pod, by the name each Service gives its port: a slice matches a Service's ports by name."""
    lease_name: str | None = "pynixd"
    """The Kubernetes Lease that mirrors the PostgreSQL lease, for ``kubectl get lease``. ``None`` writes none."""


class LeaseSpec(BaseModel):
    """The lease of the active instance on a store database. Each instance of one store names the same periods."""

    model_config = ConfigDict(extra="forbid")

    holder: str | None = None
    """The instance's name in the lease row: the pod name. ``None`` reads ``HOSTNAME``."""
    ttl: float = Field(default=15.0, gt=0)
    """Seconds a renew holds the lease. The holder stops writing this long after its last renew that succeeded."""
    renew: float = Field(default=5.0, gt=0)
    """Seconds between renews: shorter than ``ttl``, so a renew that fails is tried again before the expiry."""
    grace: float = Field(default=10.0, ge=0)
    """How long past the holder's expiry a standby waits before it takes the lease: longer than ``bucket_seconds``."""
    bucket_seconds: float = Field(default=5.0, gt=0)
    """The timeout of a bucket delete or narinfo put; none starts with less than this left to the local deadline."""
    fence_database: bool = True
    """``False`` is a test's control: a write transaction sets the epoch and reads no lease."""
    local_deadline: bool = True
    """``False`` is a test's control: the instance writes and renews past its local deadline."""
    kubernetes: KubernetesRouteSpec | None = None
    """The holder points these Services at its own pod. ``None``: something else routes clients to the holder."""

    @model_validator(mode="after")
    def _check_the_periods(self) -> LeaseSpec:
        if self.renew >= self.ttl:
            raise ValueError("lease.renew must be shorter than lease.ttl: each renew must land before the expiry")
        if self.grace <= self.bucket_seconds:
            raise ValueError("lease.grace must be longer than lease.bucket_seconds: a late bucket request lands first")
        return self


class SqliteSpec(BaseModel):
    """The connections to the store database ``db/db.sqlite``, and their memory. ``docs/design/writer-cache.md``.

    Together they keep at most ``readers`` times ``reader_cache_mib``, and ``writer_cache_mib``. pynixd keeps that memory
    when it does nothing, and during an update two processes have it.
    """

    model_config = ConfigDict(extra="forbid")

    readers: int = Field(default=8, ge=1, le=64)
    """The most connections that read at the same time. Each is a thread, and pynixd opens it when it needs one. A read that
    finds none free waits: the event ``db_slots_waited_for`` says so (``docs/guides/monitoring.md``). SQLite admits one
    writer, so there is no number of writers."""
    reader_cache_mib: int | None = Field(default=None, ge=1, le=4096)
    """How much of the database each reader keeps in memory, in MiB. ``None`` is SQLite's own size, 2,000 KiB. Each write
    to the database empties it, so it helps inside one long read alone."""
    writer_cache_mib: int | None = Field(default=None, ge=1, le=4096)
    """The same for the one connection that writes. Its own writes do not empty it."""


class PostgresSpec(BaseModel):
    """The store database on a PostgreSQL server, in place of ``db/db.sqlite``. nixidae/nixidae#1209."""

    conninfo: SecretStr
    """A libpq connection string or URI. pynixd logs and reports it as ``**********``.

    A password can stay out of it: libpq reads ``passfile``, ``PGPASSFILE`` and ``PGPASSWORD``.
    """
    max_conns: int = Field(default=8, ge=1)
    """The connections pynixd holds open to the server."""
    open_seconds: float = Field(default=30.0, gt=0)
    """How long the start waits for the server. The store does not start without it."""
    lease: LeaseSpec | None = None
    """Several instances on this database, one active (HA). docs/design/upgrade-handover.md, "The lease"."""


class PythonPluginSpec(BaseModel):
    """A derivation plugin from a module on pynixd's path (:func:`pynixd.plugins.load_derivation_plugin`)."""

    model_config = ConfigDict(extra="forbid")

    kind: Literal["python"]
    factory: str
    """``module:callable``, a :data:`pynixd_store.builder.plugin.PluginFactory`."""
    options: dict[str, Any] = Field(default_factory=dict)
    """Given to the factory as they are: each plugin owns their shape."""


class RulePluginSpec(BaseModel):
    """The plugin that knows the language of the rules (:mod:`pynixd.routes`). It runs in pynixd's process."""

    model_config = ConfigDict(extra="forbid")

    factory: str
    """``module:class``, a :class:`pynixd.routes.RulePlugin`. ``pynixd_nel:Nel`` is the one for Nix, in the package
    ``pynixd-nel``."""
    options: dict[str, Any] = Field(default_factory=dict)
    """The plugin's own settings. Its class says which ones it has (``options_model``), and an unknown one is refused as
    any unknown setting is."""


class ServerPluginSpec(BaseModel):
    """A plugin of the whole server (:mod:`pynixd.server_plugins`). It runs in pynixd's process, with all its rights."""

    model_config = ConfigDict(extra="forbid")

    use: str = Field(pattern=r"^[^:\s]+:[^:\s]+$")
    """``module:Class``, a :class:`~pynixd.server_plugins.ServerPlugin` on pynixd's path."""
    options: dict[str, Any] = Field(default_factory=dict)
    """Given to the class as they are: the plugin owns their shape. Name the file of a secret here, and not the secret:
    the settings are easy to read."""
    gc_roots: str | None = Field(default=None, pattern=r"^[a-z0-9][a-z0-9-]{0,62}$")
    """The plugin names GC roots, and they have this name (``docs/design/gc-root-sources.md``). No collection deletes
    before the plugin has given them, also when it does not load. It needs a store that pynixd collects."""


class RulesSettings(BaseModel):
    """Rules: functions that decide about single builds (``docs/guides/build-routes.md``)."""

    model_config = ConfigDict(extra="forbid")

    plugin: RulePluginSpec | None = None
    """Lets a trusted client send a rule, with the option ``pynixd-rule``. ``None`` refuses each build of a session that
    sends one."""
    files: list[Path] = Field(default_factory=list)
    """Rules of the host, one in each file, for the builds of every trusted client. The last one that names a pool
    decides, and a client's own rule or option goes before them. pynixd reads the files once, at its start. It refuses a
    file that another user than root, or the one that pynixd runs as, can change or put in place."""
    enabled: bool = True
    """Whether the rules in :attr:`files` count for a client that does not say so. A trusted client says it with the option
    ``pynixd-host-rules``: ``true`` asks them, ``false`` leaves them out. A rule that a client sends itself always counts."""
    sign_plugin_outputs: bool = True
    """Whether pynixd signs the outputs of a build that got a plugin from a rule (``sandbox.plugins``), and gives them to the
    post-build hook and the caches, as those of any build. The plugin can change an output, and its path does not say so.
    ``false`` keeps such an output on this machine, without a signature, and a machine that wants the path builds it itself.
    Then the path of each output must be known before the build, and the store may not be in a bucket."""

    @model_validator(mode="after")
    def _files_need_a_plugin(self) -> RulesSettings:
        if self.files and self.plugin is None:
            raise ValueError("files needs plugin, which reads their language: 'pynixd_nel:Nel' for Nix")
        return self


class ContainerfilePluginSpec(BaseModel):
    """The ``containerfile`` plugin: a container engine in the sandbox builds a Containerfile.

    :mod:`pynixd_store.builder.containerfile`, nixidae/nixidae#1944. It gives the network and drops the syscall filter
    for a derivation that requires ``containerfile`` and ``uid-range``; nix.conf must grant ``uid-range``
    (``auto-allocate-uids``, ``cgroups``).
    """

    model_config = ConfigDict(extra="forbid")

    kind: Literal["containerfile"]
    feature: ClassVar[str] = CONTAINERFILE_FEATURE
    cache_dir: Path | None = None
    """Where each slot of ``auto-allocate-uids`` keeps its engines' layers. ``None``: ``plugins/containerfile`` in the
    store's state directory. The collector deletes a slot's cache whole, by the local store's :attr:`gc_max_age` and
    :attr:`gc_target_usage`; the target counts it only on the store's file system (nixidae/nixidae#1946)."""
    cache_max_bytes: PositiveInt | None = None
    """The most an engine's cache in one slot keeps after a build: the builder prunes it, least recently used
    first, before the engine exits. ``None``: BuildKit's own default, for both engines: 80 % of the cache's disk, at
    most 100 GB (nixidae/nixidae#1946)."""


class PoolCatalogSpec(BaseModel):
    """The database that manages the store of a pool in its bucket (``docs/design/shared-pool-store.md``). The machines log in with the token
    of their role, and need no password."""

    model_config = ConfigDict(extra="forbid")

    host: str = Field(min_length=1)
    """The end point of the database, in the region of the bucket. The name has to be the one in its certificate."""
    port: int = Field(default=5432, ge=1, le=65535)
    """The port of :attr:`host`."""
    database: str = Field(min_length=1)
    """A database of its own, which :attr:`user` owns: the machines make their tables in it."""
    user: str = Field(min_length=1)
    """The user of the machines. It has the role ``rds_iam``, and the role of the machines may ``rds-db:connect`` as this user."""
    capacity: ByteSize = Field(gt=0)
    """What the store may take in the bucket: a number of bytes, or a string such as ``200GB``. Above it, a machine deletes what nobody
    used for the longest time, until the store is a tenth below."""
    keep_days: int = Field(default=3, ge=2)
    """No machine deletes what was used in the last days, also when the store is larger than :attr:`capacity`. A use is written down once a
    day, so a path is safe for one day less than this number."""

    @field_validator("host")
    @classmethod
    def _takes_writes(cls, value: str) -> str:
        if ".cluster-ro-" in value and value.endswith(".rds.amazonaws.com"):
            raise ValueError(f"'{value}' only reads: name the end point of the cluster")
        return value


class ImpureCacheBucketSpec(BaseModel):
    """A bucket that keeps the trees of ``impure-cache`` while no machine runs (``docs/design/cache-in-a-bucket.md``)."""

    model_config = ConfigDict(extra="forbid")

    url: str
    """``s3://NAME/PREFIX?region=REGION``. The machine may read, write, list and delete below the prefix, by a role or a ``profile``. A
    rule of the bucket has to delete each object below ``trees/`` 14 days after its write: pynixd takes no tree that is older than 12, and
    deletes only the trees that a new one replaces."""

    @field_validator("url")
    @classmethod
    def _is_an_address(cls, value: str) -> str:
        if not value.startswith("s3://"):
            raise ValueError(f"'{value}' is no s3:// address")
        try:
            address = parse_s3_url(value)
            object_url(address)
        except S3URLError as e:
            raise ValueError(str(e)) from e
        if not address.key.strip("/"):
            raise ValueError(f"'{value}' names no prefix in the bucket")
        return value

    publish_from: PositiveInt | None = None
    """NAR bytes from which a machine also puts a result that it built below ``results/`` in the bucket, before it answers. A later machine
    of the pool downloads it in place of the build. With it go the other outputs of the build, and each path of their closure that no
    other cache of the machine has. The machines take these paths without a signature. pynixd deletes none: a rule of the bucket has to.
    ``None``: never."""
    inputs_from: PositiveInt | None = None
    """NAR bytes from which a machine also puts an input of a build there, with what the input refers to, when no cache of the machine has it.
    It does so before it answers, for a minute at most. Only paths with a signature or a content address go. Each later machine of the pool
    can take them, for any client. ``None``: never. It needs :attr:`publish_from`."""
    catalog: PoolCatalogSpec | None = None
    """The machines write results and inputs below ``store/`` in place of ``results/``, each with all that it refers to, after the answer of
    the build. The database knows the last use of each path, and the machines delete what nobody uses: no rule of the bucket may
    delete there. They go on reading ``results/``. It needs :attr:`publish_from`."""

    @model_validator(mode="after")
    def _inputs_go_beside_results(self) -> ImpureCacheBucketSpec:
        for name, value in (("inputs_from", self.inputs_from), ("catalog", self.catalog)):
            if value is not None and self.publish_from is None:
                raise ValueError(f"{name} needs publish_from, which makes the machines read the bucket")
        return self

    @model_validator(mode="after")
    def _the_catalog_is_near(self) -> ImpureCacheBucketSpec:
        # `NAME.REGION.rds.amazonaws.com`. The region goes into the signature of the login, and the server only says that it is wrong.
        if self.catalog is not None and self.catalog.host.endswith(".rds.amazonaws.com"):
            region = self.catalog.host.removesuffix(".rds.amazonaws.com").rpartition(".")[2]
            if region != self.region:
                raise ValueError(
                    f"catalog.host is in {region} and the bucket in {self.region}: they have to be in one region"
                )
        return self

    @property
    def region(self) -> str:
        return parse_s3_url(self.url).region or DEFAULT_REGION

    def results(self) -> PoolResultsSpec:
        """The binary cache of the large results."""
        return self._cache("results")

    def store(self) -> PoolResultsSpec:
        """The binary cache that :attr:`catalog` manages. It has whole closures, so it comes after the public caches: a machine takes
        their paths with their signatures."""
        return self._cache("store").model_copy(update={"priority": 50.0})

    def _cache(self, below: str) -> PoolResultsSpec:
        address = parse_s3_url(self.url)
        return PoolResultsSpec(
            bucket=address.bucket,
            key=f"{address.key.strip('/')}/{below}",
            region=address.region,
            scheme=address.scheme,
            endpoint=address.endpoint,
            addressing_style=address.style,
            profile=address.profile,
        )


class ImpureCachePluginSpec(BaseModel):
    """The ``impure-cache`` plugin: a named, writable tree that outlives the build, one build of a name at a time.

    ``pynixd_store.builder.impure_cache``. A derivation that requires ``impure-cache`` names its tree with
    ``impureCacheKey``; the tree needs a file system with idmapped mounts (ext4, xfs, btrfs, tmpfs).
    """

    model_config = ConfigDict(extra="forbid")

    kind: Literal["impure-cache"]
    feature: ClassVar[str] = IMPURE_CACHE_FEATURE
    cache_root: Path | None = None
    """Where the trees and their locks live. ``None``: ``plugins/impure-cache`` in the store's state directory."""
    bucket: ImpureCacheBucketSpec | None = None
    """Restore each tree from here before a build, and save it after one that passed. ``None``: a tree ends with the disk of its machine."""


class ExtraPathSpec(BaseModel):
    """A directory of the host in the sandbox of a build."""

    model_config = ConfigDict(extra="forbid")

    source: Path
    """The directory on the machine that builds. Only root, or the user that pynixd runs as, may be able to change it and each
    directory above it: pynixd refuses another one, and the build fails."""
    target: str
    """Where the build finds it: ``/build/NAME``, or a path outside each directory that the sandbox makes itself. The compiler
    wrappers of nixpkgs refuse a path outside ``/build``."""
    write: bool = False
    """The build can write there. The files of root show as the files of the build's user, and what a build writes belongs to root
    on the machine. Nobody else may be able to open the directory (mode 0700), and pynixd makes one that is missing. Two builds can write at the same time, and what one leaves
    the next one reads. ``False``: read-only, also what is mounted below it, with the owners as they are."""

    @field_validator("source")
    @classmethod
    def _source_is_absolute(cls, value: Path) -> Path:
        if not value.is_absolute():
            raise ValueError(f"'{value}' is not an absolute path")
        return value

    @field_validator("target")
    @classmethod
    def _target_is_free(cls, value: str) -> str:
        if refusal := target_refusal(value):
            raise ValueError(refusal)
        return value


class ExtraPluginSpec(BaseModel):
    """An ``extra`` plugin: directories of the host, and variables, that a build gets in its sandbox.

    A rule gives it to a build with ``sandbox.plugins = [ "extra-NAME" ]``, and a derivation can require the feature
    ``extra-NAME``. A build can have several of them, together with one plugin of another kind. A variable that the build has
    already fails it, and so does a path where the sandbox has something already. The values are no secret: a build can print them.
    """

    model_config = ConfigDict(extra="forbid")

    kind: Literal["extra"]
    name: str = Field(pattern=r"^[a-z0-9][a-z0-9-]{0,63}$")
    """The feature of the plugin is ``extra-`` and this name."""
    env: dict[str, str] = Field(default_factory=dict)
    """Variables of the builder's environment."""
    paths: list[ExtraPathSpec] = Field(default_factory=list)
    """Directories of the machine that builds."""

    @property
    def feature(self) -> str:
        return EXTRA_PREFIX + self.name

    @model_validator(mode="after")
    def _adds_something_once(self) -> ExtraPluginSpec:
        if not self.env and not self.paths:
            raise ValueError(f"the plugin '{self.feature}' has no env and no paths, so it does nothing")
        for name, value in self.env.items():
            if re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name) is None or "\0" in value:
                raise ValueError(f"'{name}' is no name of a variable, or its value has a NUL")
            if name in SET_BY_PYNIXD:
                raise ValueError(f"pynixd sets the variable '{name}' itself")
        for at, path in enumerate(self.paths):
            if other := next((p.target for p in self.paths[:at] if overlap(p.target, path.target)), None):
                raise ValueError(f"the paths '{other}' and '{path.target}' of '{self.feature}' overlap")
        return self


BuiltinPluginSpec = Annotated[
    ContainerfilePluginSpec | ImpureCachePluginSpec | ExtraPluginSpec, Field(discriminator="kind")
]
"""A plugin pynixd ships, whose feature its settings alone tell: what a provisioning pool may give its builders."""

DerivationPluginSpec = Annotated[
    ContainerfilePluginSpec | ImpureCachePluginSpec | ExtraPluginSpec | PythonPluginSpec, Field(discriminator="kind")
]
"""One entry of :attr:`derivation_plugins`, by its :attr:`kind`."""


def _plugins_error(specs: Iterable[DerivationPluginSpec]) -> str | None:
    """Why the plugins of one machine do not go together, or ``None``. A build can have each two of the kind ``extra``."""
    known = [spec for spec in specs if not isinstance(spec, PythonPluginSpec)]
    features = [spec.feature for spec in known]
    if twice := sorted({feature for feature in features if features.count(feature) > 1}):
        return f"derivation_plugins names {twice} more than once"
    extras = [spec for spec in known if isinstance(spec, ExtraPluginSpec)]
    for one, other in itertools.combinations(extras, 2):
        if names := sorted(one.env.keys() & other.env.keys()):
            return f"the plugins '{one.feature}' and '{other.feature}' both set '{names[0]}'"
        for path, another in itertools.product(one.paths, other.paths):
            if overlap(path.target, another.target):
                return (
                    f"the paths '{path.target}' of '{one.feature}' and '{another.target}' of '{other.feature}' overlap"
                )
    return None


class UndecidedStoreError(ValueError):
    """A store at ``/`` whose settings say neither who serves it nor who builds for it."""

    def __init__(self, store_id: str) -> None:
        key = f"stores.{store_id}.managed"
        super().__init__(
            f"{key} is not set, and the store at / needs it. true: pynixd serves the store itself and runs its builds,"
            " with no Nix daemon behind it. false: pynixd relays each operation to the Nix daemon of the machine,"
            f" which runs the builds. On NixOS and nix-darwin the option is services.pynixd.settings.{key}"
        )


class LocalSocketStoreSpec(StoreSpecBase):
    """A store on this machine: one pynixd manages and serves with no daemon, or a relay to a Nix daemon.

    :attr:`managed` names the cell (:attr:`owned`). pynixd reads and writes the database of a store it manages itself, and a
    relay sends every operation to its daemon's Unix socket.
    """

    removed_settings: ClassVar[frozenset[str]] = frozenset(REMOVED_STORE_KEYS)

    type: Literal["local-socket"] = "local-socket"

    overlay: OverlaySpec | None = None
    """A ``local-overlay://`` store over a lower store, for a chroot root (:class:`pynixd_store.store_layout.Overlay`)."""

    lower_store: Annotated[
        Path | None,
        Experiment(
            replaces="a store holds the files of each path it calls valid",
            issue=1560,
            tests=("tests/unit/test_lower_store.py",),
        ),
    ] = None
    """The root of an immutable store under this one, such as a build pod's nixkube farm.

    Its paths are valid here, and their files stay at ``<lower_store>/nix/store``:
    no OverlayFS merges the two (:mod:`pynixd_store.lower`). pynixd
    opens its database read-only and immutable, and writes only this store. It
    needs a store pynixd manages, as a Nix daemon would not know the lower store.
    """

    bucket: Annotated[
        S3BinaryCacheSpec | LocalBinaryCacheSpec | None,
        Experiment(
            replaces="a store holds the files of each path it calls valid, on this machine",
            issue=1845,
            tests=("tests/unit/test_bucket_content.py", "tests/unit/test_bucket_store.py"),
        ),
    ] = None
    """A binary cache that holds the NAR and the narinfo of each path, and no file on this machine.

    The store database stays the authority: it names each path's NAR object (:mod:`pynixd_store.bucket_content`).
    The cache must write, so it names a :attr:`secret_key`, and pynixd signs each narinfo with it. pynixd manages the
    store, and it builds nothing itself: a build runs on a remote builder. During a hand-over two pynixd write it,
    and each path lock is one the store database gives both (docs/design/bucket-path-locks.md).
    """

    bucket_capacity: ByteSize | None = Field(default=None, gt=0)
    """The bytes :attr:`bucket` may hold: a number, or a string such as ``150G`` (10^9) or ``150GiB`` (2^30).

    S3 reports no size for a bucket, so the operator gives it: the quota, or what the store may cost. It is what
    :attr:`PynixdSettings.gc_high_watermark` and :attr:`gc_target_usage` are fractions of. ``None`` bounds the store
    by :attr:`gc_max_age` alone. Usage is the catalog's sum of object sizes, each rounded up to 4 KiB.
    """

    seed: Annotated[
        str | None,
        Experiment(
            replaces="a store answers only for the paths it holds",
            issue=1922,
            tests=("tests/unit/test_store_seed.py", "tests/functional/test_bucket_seed.py"),
        ),
    ] = None
    """A Nix store URL, such as ``local?root=/data``: a store whose paths this one takes in when a read names one.

    The store takes in the path's closure, NARs and infos, then answers from its own catalog alone
    (``docs/design/store-seed.md``). It trusts the seed as configuration, so it checks no signature. A store moving to
    a bucket names its old store here, and drops it once the old store is no longer needed.
    """

    deferred_optimise: Annotated[
        bool,
        Experiment(
            replaces="auto-optimise-store links a built output before its build answers",
            issue=2203,
            tests=("tests/unit/test_deferred_optimise.py", "tests/functional/test_local_build_parity.py"),
        ),
    ] = False
    """With ``auto-optimise-store``, link each built output after its build answers (:mod:`pynixd_store.deferred_optimise`).

    The build queues its outputs in the registration's transaction, and one pass links them later. Until then
    the files take their full size on disk. Paths that other operations add are linked at once, as before.
    """

    sync: Annotated[
        Literal["path", "background"],
        Experiment(
            replaces="with fsync-metadata, each new path syncs its files before its row",
            issue=1080,
            tests=("tests/unit/test_background_sync.py",),
        ),
    ] = "path"
    """How a store with ``fsync-metadata`` makes a new path's files durable (docs/design/unsynced-paths.md).

    ``path`` syncs each path before its row. ``background`` registers it at once and runs ``syncfs`` on the store's
    file system every 60 s (:mod:`pynixd_store.background_sync`). That is opt-in, and no weaker than
    ``nix-daemon`` with its default ``fsync-store-paths = false``, which never syncs a path's files. It helps most on
    a disk where a sync is slow; on dynhetz the database, not the sync, is most of the cost of an add
    (nixidae/nixidae#2364).

    A power cut or a kernel crash can leave a path of the last minute with empty or short files. The table
    ``PynixdUnsynced`` names each path that no ``syncfs`` covered yet, so the start after it hashes those again, and
    drops a damaged one that nothing refers to. The log names a damaged path that stays, and
    ``nix-store --repair-path PATH`` fetches it again from a substituter.

    Refused with ``fsync-metadata = false``; a store of a bucket ignores it. A node builder needs its cluster's
    nixkube pin at d62dff9a or later, where NixOSRollout syncs before it switches.
    """

    store_dir: Path | None = None
    """The directory in a store path, for a relocated store.

    Set this and :attr:`state_dir` together to serve a store that ``NIX_STORE_DIR``
    moved, rather than one that ``--store <root>`` moved. The two shapes differ:
    a chroot store keeps ``builtins.storeDir`` at ``/nix/store`` and puts the
    files under the root, and a relocated store moves the store path itself.
    ``pynixd_store/store_layout.py`` states both. Issue nixidae/nixidae#215.
    """

    state_dir: Path | None = None
    """The directory that holds ``db/`` and ``temproots/``, for a relocated store.

    Required with :attr:`store_dir`, and refused without it. Nix keeps the two
    independent, so neither one gives the other.
    """

    log_dir: Path | None = None
    """Nix's ``logDir``, where ``addBuildLog`` writes ``drvs/``, for a relocated store.

    Required with :attr:`store_dir`, and refused without it. Nix reads it from
    ``NIX_LOG_DIR`` independent of the state (``store-api.cc:1271``), so neither
    directory gives it. A chroot store takes it from the root instead.
    """

    socket_path: Path = Path("pynixd-nix")
    """Where a relay's daemon listens.

    An absolute path names the daemon's socket. A relative one names the
    machine's daemon, ``/nix/var/nix/daemon-socket/socket``, which the spec
    allows only for the store at ``/``.
    """

    managed: bool | None = None
    """Whether pynixd serves the store itself, with no daemon, rather than relaying to a daemon.

    ``True``: pynixd reads and writes the store and its database, and runs the
    builds in its own sandbox. ``False``: pynixd relays to a daemon, which does
    both: the machine's, or the one :attr:`socket_path` names.

    ``None`` is ``True`` for a relocated store, or a store root that is not ``/``.
    A store at ``/`` needs a value, and pynixd does not start without it: nothing
    about ``/`` says whether a Nix daemon writes to the store too. The NixOS module
    sets ``True`` with ``mode = "replace"``.
    """

    nix_config: NixConfig | None = None
    """Settings for the Nix of this store, over the machine's ``nix.conf``."""
    extra_env: dict[str, str] | None = None
    """Environment variables for the ``nix`` commands that pynixd runs over this store."""
    extra_args: list[str] | None = None
    """Arguments for the ``nix`` commands that pynixd runs over this store, when pynixd manages it."""
    monitor: bool = True
    """Read the CPU, the pressure and the disk of the store's machine. The ranking uses them."""
    read_only: Annotated[
        bool,
        Experiment(
            replaces="pynixd and its daemon may change the store",
            issue=1309,
            tests=("tests/unit/test_read_only_db.py", "tests/functional/test_nixft_read_only_store.py"),
            details=("immutable",),
        ),
    ] = False
    """Serve the store as ``local?read-only=true`` serves it: pynixd changes nothing in it.

    pynixd takes no big lock and no temporary root, and opens the database
    ``mode=ro``, so it sees what another writer commits. Only a store pynixd
    manages takes it. A write of a path already valid succeeds, and any other
    write fails as Nix's does. nixidae/nixidae#1309.

    NIX-DEVIATION (#27): ``LocalStore::openDB`` opens every read-only store's
    database ``SQLiteOpenMode::Immutable`` (``local-store.cc:514``), and its manual
    allows the mode only on a read-only file system. pynixd opens ``mode=ro``
    unless :attr:`immutable` says the storage cannot change, so a read-only pynixd
    may serve a store another process writes. To reverse: a deployment that never serves a live store.
    """
    immutable: bool = False
    """The storage of a :attr:`read_only` store cannot change: a read-only medium, or a snapshot.

    SQLite then reads it with ``immutable=1``, as a temporary file: no lock, no
    ``-wal`` and no ``-shm`` (``pager.c:5034`` of SQLite 3.53). ``mode=ro`` cannot open
    a WAL database in a directory pynixd may not write once its ``-shm`` is gone:
    it must create one (``os_unix.c:5031``). Wrong when anything writes the store:
    an immutable reader sees no frame the ``-wal`` holds.
    """
    build_vm: Annotated[
        BuildVmSpec | None,
        Experiment(
            replaces="a sandboxed build runs in the namespace helper alone",
            issue=1186,
            tests=("tests/functional/test_build_vm.py",),
        ),
    ] = None
    """Run pynixd's sandboxed builds in a microVM; ``None`` runs them in the namespace helper alone."""
    darwin_build_vm: Annotated[
        DarwinBuildVmSpec | None,
        Experiment(
            replaces="a sandboxed darwin build runs under the darwin profile on the host",
            issue=1168,
            tests=("tests/functional/test_build_darwin_vm.py",),
        ),
    ] = None
    """Run pynixd's sandboxed darwin builds in a macOS guest; ``None`` runs them on the host."""
    sibling_sandbox: Annotated[
        Path | None,
        Experiment(
            replaces="a sandboxed build runs in the namespace helper, in pynixd's own process tree",
            issue=1560,
            tests=("tests/provisioning/kubernetes_sibling.py",),
        ),
    ] = None
    """Run pynixd's sandboxed builds in a pod's sandbox container, which serves ``sibling run`` in this directory;
    ``None`` runs them here. Takes the place of :attr:`build_vm`."""
    runner_sandbox: Annotated[
        RunnerSandboxSpec | None,
        Experiment(
            replaces="a build's builder is a process of pynixd's helper",
            issue=1560,
            tests=("tests/unit/test_runner_site.py",),
        ),
    ] = None
    """Run each build in the pod's runner container, which nixkube's NRI plugin makes Nix's sandbox, and whose
    spec central wrote. ``None`` runs it here. Takes the place of :attr:`build_vm` and :attr:`sibling_sandbox`."""
    derivation_plugins: Annotated[
        tuple[DerivationPluginSpec, ...],
        Experiment(
            replaces="a derivation builds in Nix's sandbox, whatever system features it requires",
            issue=1918,
            tests=("tests/unit/test_derivation_plugins.py", "tests/functional/test_derivation_plugins.py"),
        ),
    ] = ()
    """Plugins that change how pynixd's sandbox builds a derivation that requires their feature
    (:mod:`pynixd_store.builder.plugin`). The store offers each plugin's feature where its sandbox runs on the host,
    not in a pod's runner or sandbox container. A plugin that fails to load stops the start.

    A tuple with a plain default, not ``default_factory=list``: :func:`experiments.active` reads every store's default on
    the event loop, and pydantic finds a builtin factory's signature by parsing it (:func:`ast.parse`), which the loop
    audit refuses."""
    gc_elsewhere: bool = False
    """Another process collects this store: pynixd deletes no path here, whoever asks.

    For a pynixd in a container that shares the store of the host. It does not see where the host's roots point, such as
    ``/run/current-system`` or ``/home/u/result``, so the running system would count as garbage. A client's
    ``nix store gc`` is an error, ``min-free`` starts no collection, and pynixd removes no root that looks stale.
    ``min-free`` still says how much must be free for a new build. pynixd's own temporary roots tell the collector what
    builds use. Only a store pynixd manages takes it, and not with :attr:`gc_allow_execute`. nixidae/nixidae#2310.
    """
    require_own_proc: bool = False
    """Refuse a build when the sandbox cannot have a process namespace and a ``/proc`` of its own.

    A container can mask parts of its ``/proc``, and the kernel then refuses a new one. pynixd's sandbox takes the
    container's in its place, and a build sees the container's processes. With this setting no such build runs, and the
    store does not start there. nixidae/nixidae#2310.
    """
    migrate: bool = True
    """Bring pynixd's tables in the store database to this version's schema.

    ``False`` leaves each step that an older pynixd cannot ignore to another pynixd on the same store, and the start
    waits until that one made it. For two pynixd that are updated one after the other: one that moved the schema first
    would keep the other, still older, from its next start. With no other pynixd there, the start waits with no end.
    Only a store pynixd manages takes ``False``, with its database in SQLite. nixidae/nixidae#2310.
    """
    enforce_sandbox: bool = False
    """Build in the sandbox or not at all, for every client, a trusted one included.

    As in Nix, a trusted client may change the sandbox of its own builds. With this setting it may change only what does
    not touch the sandbox: ``cores``, ``max-jobs``, the time and log limits, ``keep-going``, ``keep-failed``,
    ``fallback`` and ``substitute``. pynixd ignores every other setting of a client for a build here, and warns the client about
    one such as ``sandbox``, ``sandbox-paths`` or ``post-build-hook``. It refuses a derivation with ``__noChroot``, on
    every builder, and each machine that a client names in ``builders``: an SSH address may lead back to this machine. The provisioning pools stay open:
    each of their machines takes the setting too, and one that does not confirm it gets no build.

    This is a promise about builds. A trusted client still names its own substituters, and a ``secret-key-files``
    that pynixd reads to sign a path.

    The store does not start when its own Nix settings have ``sandbox = false``, ``sandbox = relaxed`` or
    ``external-builders``. What you set yourself stays: ``sandbox-paths``, the hooks, and each of
    :attr:`derivation_plugins`, which may open the network to a build. Only a store pynixd manages takes it: a Nix
    daemon reads its clients' settings itself.
    """
    only_no_chroot: bool = False
    """Build only a derivation with ``__noChroot``, outside the sandbox, and refuse every other one.

    For the machine of a pool with :attr:`ProvisioningPoolSettings.allow_no_chroot`: the installer sets it from the join
    ticket. Nix's ``sandbox`` does not count here, a client's included, so no fixed-output or impure derivation leaves
    the sandbox by ``sandbox = relaxed``. A derivation whose output paths are not known before the build is refused.
    Only a store pynixd manages takes it, and not with :attr:`enforce_sandbox`, :attr:`derivation_plugins` or a
    container or VM that builds for the store.
    """
    sqlite: SqliteSpec | None = None
    """How many connections read ``db/db.sqlite``, and how much of it they keep in memory. ``None`` is the defaults.

    Only a store pynixd manages takes it, and not with :attr:`postgres`: that server has its own cache, and many writers.
    """
    postgres: Annotated[
        PostgresSpec | None,
        Experiment(
            replaces="the store database is SQLite, `db/db.sqlite` in the state directory",
            issue=1209,
            tests=("tests/unit/test_postgres_spec.py", "tests/unit/test_postgres_db.py"),
        ),
    ] = None
    """Keep the store database on a PostgreSQL server. With :attr:`PostgresSpec.lease`, several pynixd can share the
    store: one serves it, and the others wait to take over.

    Only a store pynixd manages takes it: a Nix daemon reads SQLite alone. The store's files,
    its big lock and its temporary roots stay in the state directory.
    """
    usage_sample_seconds: float = Field(default=5.0, ge=0)
    """Seconds between two samples of a running build's cgroup (``builder/cgroup.py``); 0 takes none."""
    roots_host_root: Annotated[
        Path | None,
        Experiment(
            replaces="a gcroot's target outside the store is read in pynixd's own mount namespace",
            issue=1684,
            tests=("tests/unit/test_liveness_roots.py",),
        ),
    ] = None
    """The host's ``/`` as pynixd sees it, for a host store served from a pod: nixkube's node binds it at ``/host``.

    The root walk reads ``/run/current-system``, ``/home/u/result`` and every other target outside the store
    under it, and every walk refuses to run unless ``<roots_host_root>/run/current-system`` names a store path.
    ``None`` reads them in pynixd's own namespace, as Nix does (:func:`pynixd_store.liveness._walk_link`).
    """

    @property
    def environment(self) -> dict[str, str]:
        """:attr:`extra_env`, with :attr:`nix_config` after any ``NIX_CONFIG`` it sets: what the store's Nix runs with.

        It renders as :meth:`NixConfig.to_nix_config_env` does: a setting it names replaces nix.conf's, except
        the few that method adds to with an ``extra-`` prefix.
        """
        env = dict(self.extra_env or {})
        if self.nix_config is not None and (rendered := self.nix_config.to_nix_config_env()):
            env["NIX_CONFIG"] = "\n".join(filter(None, (env.get("NIX_CONFIG"), rendered)))
        return env

    @model_validator(mode="before")
    @classmethod
    def _refuse_removed_keys(cls, data: object) -> object:  # type: ignore[operator]  # zuban-bug: zuban calls the PydanticDescriptorProxy from @model_validator over @classmethod; pydantic documents this order, and mypy accepts it
        if isinstance(data, dict) and (removed := sorted(REMOVED_STORE_KEYS.keys() & data.keys())):
            raise ValueError(
                f"{removed[0]} is gone: {REMOVED_STORE_KEYS[removed[0]]}. Set managed = true for a store pynixd "
                "serves itself, or managed = false to relay to a Nix daemon you run"
            )
        return data

    @model_validator(mode="after")
    def _check_the_cell(self) -> LocalSocketStoreSpec:
        """A store pynixd manages runs no daemon; any other store relays to its daemon. Nothing between."""
        if self.owned:
            return self
        manage = "managed = true makes it one, with no Nix daemon"
        if (self.store_dir is not None or self.store_path != Path("/")) and not self.socket_path.is_absolute():
            raise ValueError(
                "a relay (managed = false) to a store other than the machine's needs its daemon's socket_path"
            )
        served = {
            "read_only": self.read_only,
            "overlay": self.overlay is not None,
            "lower_store": self.lower_store is not None,
            "bucket": self.bucket is not None,
            "seed": self.seed is not None,
            "sqlite": self.sqlite is not None,
            "postgres": self.postgres is not None,
            "roots_host_root": self.roots_host_root is not None,
            "gc_target_usage": self.gc_target_usage is not None,
            "build_vm": self.build_vm is not None,
            "darwin_build_vm": self.darwin_build_vm is not None,
            "sibling_sandbox": self.sibling_sandbox is not None,
            "runner_sandbox": self.runner_sandbox is not None,
            "migrate": not self.migrate,
            "enforce_sandbox": self.enforce_sandbox,
            "only_no_chroot": self.only_no_chroot,
            "require_own_proc": self.require_own_proc,
            "gc_elsewhere": self.gc_elsewhere,
        }
        if named := [name for name, set_ in served.items() if set_]:
            raise ValueError(
                f"{named[0]} needs a store pynixd serves ({manage}), and a relay leaves the store to its daemon"
            )
        return self

    @model_validator(mode="after")
    def _check_the_combinations(self) -> LocalSocketStoreSpec:
        read_only = self.storage.read_only
        if error := _plugins_error(self.derivation_plugins):
            raise ValueError(error)
        if self.gc_elsewhere and self.gc_allow_execute:
            raise ValueError("gc_elsewhere takes no gc_allow_execute: another process collects this store")
        if self.gc_elsewhere and self.bucket is not None:
            raise ValueError("gc_elsewhere takes no bucket: no other program collects one")
        if self.enforce_sandbox and self.nix_config is not None:
            named = {
                "sandbox": self.nix_config.sandbox or True,
                "external-builders": self.nix_config.external_builders,
            }
            if error := enforcement_error({name: {"value": value} for name, value in named.items()}):
                raise ValueError(error)
        if self.only_no_chroot:
            sandboxes = {
                "enforce_sandbox": self.enforce_sandbox,
                "derivation_plugins": self.derivation_plugins,
                "build_vm": self.build_vm,
                "darwin_build_vm": self.darwin_build_vm,
                "sibling_sandbox": self.sibling_sandbox,
                "runner_sandbox": self.runner_sandbox,
            }
            if named_too := [name for name, set_ in sandboxes.items() if set_]:
                raise ValueError(f"only_no_chroot takes no {named_too[0]}: the store builds nothing in a sandbox")
        if not self.migrate and (self.postgres is not None or read_only):
            raise ValueError("migrate = false needs a writable store with SQLite")
        if read_only and self.overlay is not None:
            raise ValueError("read_only takes no overlay: an overlay store writes its upper layer")
        if self.postgres is not None:
            if self.sqlite is not None:
                raise ValueError("postgres takes no sqlite: the store database is on the server (postgres.max_conns)")
            if self.overlay is not None:
                raise ValueError("postgres takes no overlay: the lower store's database is SQLite")
            if read_only:
                raise ValueError("postgres takes no read_only: pynixd opens no read-only store on a server")
        if self.bucket is not None:
            if self.overlay is not None or self.lower_store is not None or read_only:
                raise ValueError("bucket takes no overlay, lower_store or read_only: pynixd writes each path there")
            if not self.bucket.writable:
                raise ValueError("bucket needs a secret_key: pynixd signs each narinfo it writes")
            if self.gc_target_usage is not None and self.bucket_capacity is None:
                raise ValueError(
                    "gc_target_usage needs bucket_capacity on a bucket store: a bucket has no size of its own"
                )
        elif self.bucket_capacity is not None:
            raise ValueError("bucket_capacity needs a bucket: a store on disk has the size of its file system")
        if self.lower_store is not None and (
            self.overlay is not None or read_only or self.postgres is not None or self.store_dir is not None
        ):
            raise ValueError("lower_store needs a writable chroot store with SQLite, and no overlay")
        if self.seed is not None and (read_only or self.overlay is not None or self.lower_store is not None):
            raise ValueError("seed takes no read_only, overlay or lower_store: pynixd writes each path it takes in")
        return self

    @model_validator(mode="after")
    def _check_the_two_shapes(self) -> LocalSocketStoreSpec:
        """A relocated store names both of its directories, or neither.

        A default of ``/nix/var/nix`` for the state would put the temporary
        roots and the database of a relocated store in the store of the
        machine, and nothing would report it.
        """
        if self.store_dir is None and self.state_dir is not None:
            raise ValueError("state_dir needs store_dir: it describes a relocated store")
        if self.store_dir is not None and self.state_dir is None:
            raise ValueError("store_dir needs state_dir: Nix keeps the two independent")
        if self.store_dir is None and self.log_dir is not None:
            raise ValueError("log_dir needs store_dir: it describes a relocated store")
        if self.store_dir is not None and self.log_dir is None:
            raise ValueError("store_dir needs log_dir: Nix reads NIX_LOG_DIR independent of the state")
        if self.overlay is not None and self.store_dir is not None:
            raise ValueError("overlay needs a chroot root: a relocated store has none")
        if self.roots_host_root is not None and not self.roots_host_root.is_absolute():
            raise ValueError("roots_host_root is the host's / as pynixd sees it, an absolute path")
        if self.roots_host_root is not None and (self.store_dir is not None or self.store_path != Path("/")):
            # A relative root target is made absolute against the link's path in pynixd's namespace,
            # which names the host's file only when the state directory sits where it does on the host.
            raise ValueError("roots_host_root needs the store at /, bound where the host has it")
        return self

    @property
    def owned(self) -> bool:
        """Whether pynixd manages the store: :attr:`managed`, else a relocated store or a root other than ``/``.

        ``False`` for a store that is :attr:`undecided`, and :meth:`to_store` refuses that one.
        """
        if self.managed is not None:
            return self.managed
        return self.store_dir is not None or self.store_path != Path("/")

    @property
    def undecided(self) -> bool:
        """Whether the store is at ``/`` and :attr:`managed` has no value.

        The validator does not refuse it: nixkube's entry points lay ``stores.local`` over the store of the pod
        after they read the settings, and that store is managed.
        """
        return self.managed is None and not self.owned

    @property
    def storage(self) -> Storage:
        """Whether the store may change (``pynixd/store_mode.py``); :exc:`ValueError` for :attr:`immutable` alone."""
        return Storage.of(read_only=self.read_only, immutable=self.immutable)

    def layout(self) -> StoreLayout:
        """The three directories of the store that this spec names, and where its roots point."""
        layout = self._directories()
        return layout if self.roots_host_root is None else replace(layout, host_root=self.roots_host_root)

    def _directories(self) -> StoreLayout:
        if self.store_dir is not None and self.state_dir is not None:
            layout = StoreLayout.relocated_store(self.store_dir, self.state_dir, self.log_dir)
            return layout.as_read_only(immutable=self.immutable) if self.read_only else layout
        layout = StoreLayout.chroot(self.store_path)
        if self.lower_store is not None:
            return layout.with_lower(StoreLayout.chroot(self.lower_store).as_read_only(immutable=True))
        if self.overlay is None:
            return layout.as_read_only(immutable=self.immutable) if self.read_only else layout
        return layout.with_overlay(
            Overlay(
                lower=StoreLayout.chroot(self.overlay.lower_store),
                upper_layer=self.overlay.upper_layer,
                check_mount=self.overlay.check_mount,
                remount_hook=self.overlay.remount_hook,
            )
        )

    def to_store(self, store_id: str) -> LocalStore | ServedLocalStore:
        """Build a relay (``LocalStore``), a ``LocalEngineStore`` or a ``BucketStore`` from this spec."""
        from .store.local_daemon import LocalStore
        from .store.served import local_store_for

        if self.undecided:
            raise UndecidedStoreError(store_id)
        spec = self.model_copy(update={"store_id": StoreId(store_id)})
        if spec.owned:
            return local_store_for(spec)
        return LocalStore(spec)


class ExternalUnixStoreSpec(StoreSpecBase):
    """A remote Nix daemon connected via an external Unix socket.

    Used as a substitution source only — builds and GC are disabled.
    """

    store_class = "ExternalUnixStore"

    type: Literal["external-unix"] = "external-unix"
    socket_path: Path = Path("/nix/var/nix/daemon-socket/socket")
    """The daemon's socket."""
    monitor: bool = False
    """Read the CPU, the pressure and the disk of the store's machine."""
    no_schedule: bool = True
    gc_enabled: bool = False
    probe: bool | None = False
    """A substituter builds nothing, so it is never sent the probe builds."""

    def reference_key(self) -> object | None:
        """``unix://<socket_path>?root=<store_path>``, the trust and ``want-mass-query``."""
        return ("unix", self.socket_path, self.store_path, self.trusted, self.want_mass_query)

    def to_store(self, store_id: str) -> ExternalUnixStore:
        """Build an ``ExternalUnixStore`` from this spec."""
        from .store import ExternalUnixStore

        return ExternalUnixStore(
            self.model_copy(update={"store_id": StoreId(store_id)}),
        )


class LocalStoreSubstituterSpec(StoreSpecBase):
    """A local store at the chroot root :attr:`store_path` that pynixd only reads: a substituter URL's ``local`` store.

    Only a substituter URL makes one (:mod:`pynixd.store_url`), so no configuration file names this type.
    """

    store_class = "LocalStoreSubstituter"

    type: Literal["local-store-substituter"] = "local-store-substituter"
    no_schedule: bool = True
    gc_enabled: bool = False
    probe: bool | None = False

    def reference_key(self) -> object | None:
        """The root, the trust and ``want-mass-query``."""
        return ("local", self.store_path, self.trusted, self.want_mass_query)

    def to_store(self, store_id: str) -> LocalStoreSubstituter:
        """Build a ``LocalStoreSubstituter`` from this spec."""
        from .store import LocalStoreSubstituter

        return LocalStoreSubstituter(self.model_copy(update={"store_id": StoreId(store_id)}))


class NixkubeStoreRequestSpec(StoreSpecBase):
    """nixkube's store-request socket (nixidae/nixidae#1970) as a substituter: `nixkube-store-request://<socket>`.

    Only a substituter URL makes one (`store_url`), so no configuration file names this type. nixidae/nixidae#1975.
    """

    store_class = "NixkubeStoreRequest"

    type: Literal["nixkube-store-request"] = "nixkube-store-request"
    socket_path: Path
    """nixkube's store-request socket."""
    no_schedule: bool = True
    gc_enabled: bool = False
    probe: bool | None = False

    def reference_key(self) -> object | None:
        """The socket, the trust and `want-mass-query`."""
        return ("nixkube-store-request", self.socket_path, self.trusted, self.want_mass_query)

    def to_store(self, store_id: str) -> NixkubeStoreRequest:
        """Build a ``NixkubeStoreRequest`` from this spec."""
        from .store import NixkubeStoreRequest

        return NixkubeStoreRequest(self.model_copy(update={"store_id": StoreId(store_id)}))


type Toleration = dict[str, Any]  # Kubernetes' own object, which only `tolerates` reads


class BuilderNode(BaseModel):
    """The Kubernetes node a builder runs on, as the builder names it when it registers."""

    name: str
    """The name of the ``Node`` object."""
    tolerations: list[Toleration] = Field(default_factory=list)
    """:attr:`ReverseInitiatorSettings.node_tolerations`."""

    @property
    def feature(self) -> str:
        """The feature that only the builders of this node offer: a build that requires it runs on this node."""
        return f"node-{self.name}"


class ReverseStoreSpec(StoreSpecBase):
    """Configuration for a reverse store (builder connects to controller).

    Reverse stores are created dynamically when a builder registers with
    the controller via the reverse server. This spec exists to provide a
    type in the StoreSpec union and document the expected fields.
    """

    type: Literal["reverse"] = "reverse"
    build_cores: int | None = Field(default=None, ge=1)
    """The most cores one build gets: the builder's own Nix ``cores``. ``None``: every core its host has."""
    node: BuilderNode | None = None
    """The builder's Kubernetes node. While that node takes no pods, the builder gets no new build."""
    downloads_results: bool = False
    """The builder's pool keeps large results in a bucket: ask the builder to download a result before its inputs move."""
    works_after_builds: bool = False
    """The builder has work for its pool after its builds (:mod:`pynixd.housekeeping`), and says so in its samples."""

    def to_store(self, store_id: str) -> DaemonStore:
        raise NotImplementedError("Reverse stores are created dynamically, not from config")


class SuccessorStoreSpec(StoreSpecBase):
    """The pynixd that took over at a hand-over, as a builder of the draining process (docs/design/handover-queue.md).

    :meth:`Server.drain <pynixd.instance.Server.drain>` makes one; no configuration names it.
    """

    type: Literal["successor"] = "successor"
    socket_path: Path
    """The daemon socket, which the successor serves once the draining process closed its listener."""
    probe: bool | None = False
    """The successor names its feature matrix in the handshake."""
    gc_enabled: bool = False
    reconnect: bool = False
    """The socket reaches only the successor; nothing else may answer it later."""
    unreachable_wait: float = 0.0
    """A build that cannot reach the successor goes back to placement at once, which then passes the successor by."""

    def to_store(self, store_id: str) -> DaemonStore:
        raise NotImplementedError("The successor store is made at a drain, not from config")


class ReapiSettings(BaseModel):
    """The Remote Execution API server (nixidae/nixidae#1599)."""

    path: Path | None = None
    """A Unix socket for any client, beside the socket of each ``reapi`` build. Whoever connects runs builds and reads
    every blob and every store path, so the directory's mode is the access."""
    runner: Path
    """``nix/reapi/runner.nix``'s program, in the store. It must be valid in the local store."""
    platform: str = "x86_64-linux"
    """The one system whose actions the server runs."""


class BuildPodFarmSpec(BaseModel):
    """Each build pod's ``/nix`` is a farm of one store path central makes for the build (spike, nixidae/nixidae#1560).

    The path is a text file whose references are the build's inputs and every store path the template names,
    so its closure is what the pod runs and builds from. A nixkube node realises it from central, its
    substituter, and binds each closure path read-only (``presentation: farm``). With nixkube's ``storeVolume``
    the farm's store is writable, on the pod's own emptyDir, and nixkube's database holds every closure path
    valid: the pod's pynixd uses ``/nix`` as its store and copies no input in. A read-only farm instead takes
    :attr:`LocalSocketStoreSpec.lower_store`.
    """

    volume: str
    """The template's CSI volume that central points at the build's path. A template whose pod names a store volume
    for nixkube's NRI plugin (``STORE_VOLUME_ANNOTATION``) takes the path by annotation instead."""


class BuildPodStoreSpec(StoreSpecBase):
    """Each build a pod of its own from ``provisioning.kubernetes.templates``, which dials central (spike).

    The pod registers at central's reverse acceptor at :attr:`central_host`, so :attr:`reverse_acceptor` must be on, and
    central builds there as on any reverse builder (pynixd/docs/design/build-pod-isolation.md). A
    ``recursive-nix`` build also reaches central's SSH listener, so :attr:`ssh_port` must be set. A fixed-output
    build, such as a download, needs a template with a runner container: a pod without one has no network, and
    central refuses the build there. nixidae/nixidae#1560.
    """

    type: Literal["kubernetes-build-pods"] = "kubernetes-build-pods"
    templates: list[str] = Field(min_length=1)
    """The templates of the store's pods, in order of preference. Each pod takes the first that a Ready node
    takes by its ``nodeSelector`` and taints, so central lists nodes (cluster-wide ``list`` on nodes). One store
    with a template per kind of node, not a store per kind: each store keeps its own queue and slots."""
    schedule_seconds: float = Field(default=1800.0, gt=0)
    """How long a pod may wait for a node before central deletes it and the build goes back to the queue. A low
    priority pod waits for room on a full cluster, so this is a bound for a pod that no node will take."""
    container: str = "pynixd"
    """The template's container that runs ``pynixd build-pod``: the pod ends with it."""
    central_host: str
    """The address at which a pod reaches this pynixd."""
    central_port: int = 2234
    """Central's SSH listener, which a pod dials only for a ``recursive-nix`` build's nested builds."""
    reverse_port: int = 2235
    """Central's reverse acceptor (:attr:`reverse_acceptor`), where each pod registers with its join ticket."""
    register_seconds: float = Field(default=300.0, gt=0)
    """How long a pod that a node took may take to register before central ends it and the build goes back to
    the queue: the image pull, the store and pynixd's start."""
    gc_enabled: bool = False
    farm: BuildPodFarmSpec | None = None
    """Give each pod a nixkube farm of its build's inputs as its ``/nix``; ``None`` copies the inputs in."""
    priority_classes: list[str] = Field(default_factory=list)
    """The PriorityClass of a pod by its build's depth in recursive Nix: the first for a client's build, the next
    for a build nested in it, the last for every deeper one. Empty keeps the template's. Each deeper class
    takes a higher value, all below 0, and ``PreemptLowerPriority``: a nested pod on a full cluster then evicts a
    shallower build pod and no ordinary pod (nixidae/nixidae#1576)."""
    runner_impure_env: dict[str, str] = Field(default_factory=dict)
    """Nix's ``impure-env`` for a template with a runner container: what a fixed-output build's ``impureEnvVars``
    take there. Central writes it into the pod spec, which anyone who reads the pod sees."""
    pod_cores: int = Field(default=8, ge=1)
    """The most cores a pod's build gets (``NIX_BUILD_CORES``), and the cores of a build with no memory history."""
    cpu_share: float = Field(default=1.0, gt=0, le=1)
    """The part of a build's measured CPU use its pod requests. The request is also the container's CPU weight:
    below 1, more build pods fit a node and a busy node runs its services first. The build's cores stay."""
    pod_memory_bytes: int | None = Field(default=None, gt=0)
    """The most memory a pod requests. A build whose history needs more at :attr:`pod_cores` gets fewer cores, as many
    as fit. Keep it below a node's free memory, or the pod waits :attr:`schedule_seconds` for a node. ``None``: no bound."""

    limit_memory: bool = False
    """A pod's memory request is its limit too, so build pods never hold more of a node than the scheduler gave them.

    A build that the limit kills gets a pod of twice the size, up to :attr:`pod_memory_bytes`, and fails there. Without
    a limit, a build that eats memory takes the node's, and the kernel or the kubelet ends other pods for it. ``True``
    needs a template that requests memory for the container that builds. nixidae/nixidae#1544."""

    def priority_class(self, depth: int) -> str | None:
        """The PriorityClass of a build pod at *depth*, or ``None`` for the template's."""
        if not self.priority_classes:
            return None
        return self.priority_classes[min(depth, len(self.priority_classes) - 1)]

    def to_store(self, store_id: str) -> BuildPodStore:
        from .store.build_pods import BuildPodStore

        return BuildPodStore(self.model_copy(update={"store_id": StoreId(store_id)}))


class ReverseAcceptorSettings(BaseModel):
    """Settings for the reverse acceptor (controller side).

    The reverse acceptor listens for builder-initiated SSH connections.
    Builders (reverse initiators) register themselves as build stores,
    enabling NAT traversal.
    """

    enabled: bool = False
    """Listen for builders that dial in."""
    # Every interface, v4 and v6. See `PynixdSettings.http_host`.
    host: str = ""
    """The address to listen on. Empty is every interface, IPv4 and IPv6."""
    port: int = 2235
    """The TCP port to listen on."""
    host_key_path: Path | None = Path("/var/lib/pynixd/reverse_acceptor_key")
    """The key the acceptor logs in to each builder with, made at the first start; ``None`` makes one per start.

    A builder with no :attr:`controller_keys` records this key on first use and refuses any other
    (nixidae/nixidae#1811), so a key made per start locks out every such builder at the next restart.
    """
    authorized_builder_keys: list[Path] | None
    """Builder host public keys the acceptor pins, or ``None`` for none. An empty list pins no key: only a
    builder with a provisioner's join token registers.

    This field has no default, so a configuration has to answer it.
    ``None`` accepts any builder key, but only from this machine: loopback,
    a Unix socket, or a tunnel that ends here and authenticates elsewhere.
    A builder that dials in from another address then needs a join token.
    Whatever reaches the loopback port registers under a store_id of its
    choice and receives real builds. Each path holds OpenSSH
    public keys, several per file; a missing file fails the acceptor
    at startup, never silently. Issue #75.
    """
    registration_probe_timeout: float = 120.0
    """How long a registering builder's proof-of-life build may take.

    An echo build takes seconds. The bound only fires on a wedged serve
    path: SSH answers, the daemon never does. Past it the registration is
    refused instead of queueing client builds behind a builder that never
    answers. Issue #80.
    """
    max_startups: int = 100
    """Builders that may dial in and wait for admission at once (OpenSSH's ``MaxStartups``). One more is closed, or takes
    the place of one from an address that holds more."""
    login_timeout: float = 120.0
    """Seconds a builder has for the SSH login, and again for its registration answer."""
    node_drain_seconds: float = Field(default=600.0, ge=0)
    """Seconds that builds may still run on a builder that leaves, while its Kubernetes node takes no pods.

    An eviction from a node that somebody drains, or that an autoscaler removes, waits for the builder. After this
    time its builds go back to the queue, with no failure counted, and the builder may end. ``0`` waits for none. A
    builder that leaves a node that takes pods, as in an update of its DaemonSet, has its own grace period.
    docs/design/node-drain.md."""
    remember_platforms: float = 7 * 86400.0
    """Seconds a registered builder's systems and features stay in pynixd's records after it was last seen: the store
    database, or :attr:`~PynixdSettings.instance_db` for a relay.

    A start, or a new holder of the lease, seeds its scheduler from them, so a build for such a platform queues
    until the builder dials again; past this a build for a platform no builder serves fails at once. ``0`` keeps
    nothing. docs/design/builder-platforms.md.
    """


class ReverseInitiatorSettings(BaseModel):
    """Settings for the reverse initiator (builder side).

    The reverse initiator connects to a controller's reverse acceptor and
    registers the local pynixd instance as a build store.  After registration,
    the controller opens pooled ``nix-daemon --stdio`` sessions to execute
    builds and queries.
    """

    enabled: bool = False
    """Dial a controller and offer this machine to it as a builder."""
    acceptor_host: str = "127.0.0.1"
    """The controller's address."""
    acceptor_port: int = 2235
    """The port of the controller's reverse acceptor."""
    store_id: str | None = None
    """The name the controller gives this builder. ``None`` makes a new name for each start."""
    systems: list[str] | None = None
    """The systems offered. ``None`` offers what the local store builds."""
    system_features: list[str] = Field(default_factory=list)
    """The features offered. The store's derivation plugins add theirs."""
    nix_bin: str = "nix"
    """The ``nix`` program, a name or a path."""
    max_jobs: int | None = Field(default=None, ge=1)
    """How many builds this builder takes at once; the controller sizes its
    build pool to it. ``None`` takes ``max-jobs`` of the builder's Nix, and its ``cores`` as the most cores of
    one build. With ``max-jobs = 0``, or with a :attr:`schedule_mode` other than ``proxy``, it takes the CPUs
    this process may use."""
    server_host_key_paths: list[Path] = Field(default_factory=list)
    """The SSH host keys this builder answers with. Without one it makes a key for each start."""
    controller_keys: list[Path] | None = None
    """OpenSSH public key files of the controllers this builder serves, several keys per file.

    On the reverse path the controller is the SSH client, and it logs in with the key at its acceptor's
    :attr:`host_key_path`. ``None`` serves the key first recorded for the acceptor in :attr:`ssh_known_hosts_file`,
    and records the first key that logs in (nixidae/nixidae#1811). A join ticket's controller key
    replaces this list. A missing file fails the dial, never opens it. nixidae/security#59."""
    join_ticket: Path | None = None
    """A :class:`JoinTicket` (JSON) a provisioner gave this machine, read at each dial.

    Its token goes in the registration, and its host, port and controller key
    replace the settings here. nixidae/nixidae#1198."""
    node_tolerations: list[Toleration] | None = None
    """For a builder that is a pod of a DaemonSet: the ``tolerations`` its own configuration gives the pod.

    The builder then names its node (``KUBE_NODE_NAME``) to the controller, which gives it no new build while the node is
    cordoned, is not Ready, or has a taint that this list does not tolerate. Not the tolerations in the pod: the
    DaemonSet controller adds one for each cordoned node there. ``None`` names no node.
    docs/design/node-drain.md.

    The builder also offers the feature ``node-<name of the node>``, so a build can ask for this node:
    docs/design/reserved-nodes.md."""
    idle_lease: Path | None = None
    """Where the :class:`Lease` a controller sends at registration goes, for the idle guard. ``None``: nowhere."""
    end_notice_url: str | None = None
    """An EC2 metadata service that says when this machine ends (:mod:`pynixd.end_notice`). ``None``: EC2's own, once the
    controller says in the lease that this is a machine of EC2."""
    keepalive_interval: float = Field(default=SSH_KEEPALIVE_INTERVAL, gt=0)
    """Seconds between two SSH keepalives on the link to the controller."""
    keepalive_count_max: int = Field(default=SSH_KEEPALIVE_COUNT_MAX, ge=1)
    """Keepalives that go unanswered before this builder closes the link and dials again.

    A controller that stops answering without closing the link, such as a frozen process or a lost node, keeps the
    builder until then: :attr:`silence`. Behind an HA pair, set it near the lease ``ttl``, so that the builder dials
    the new holder soon after a takeover (nixidae/nixidae#2216)."""
    reconnect_min_delay: float = 1.0
    """Seconds before the first new try after a failed dial. The delay doubles each time."""
    reconnect_max_delay: float = 60.0
    """The longest delay between two dials, in seconds."""
    shutdown_on_connect_failure_seconds: float | None = None
    """Stop dialling once the delay has grown to this many seconds. ``None`` never stops."""
    schedule_mode: ScheduleMode = ScheduleMode.proxy
    """How a session the controller opens over this link is served.

    ``proxy`` sends every build to this machine's local store. ``scheduler``
    runs it through this instance's own scheduler, so a builder can offer a
    system only one of its stores builds: a macOS host offering
    ``aarch64-linux`` through a Linux VM store. :attr:`systems` must then name what
    those stores cover. A build that comes back to the instance that
    delegated it fails there at once (:exc:`DelegationLoopError`), and that
    instance tries another store.
    """

    @property
    def node(self) -> BuilderNode | None:
        """The node this builder names, or ``None``: no :attr:`node_tolerations`, or no ``KUBE_NODE_NAME``."""
        name = os.environ.get("KUBE_NODE_NAME")
        if self.node_tolerations is None or not name:
            return None
        return BuilderNode(name=name, tolerations=self.node_tolerations)

    @property
    def offered_features(self) -> list[str]:
        """:attr:`system_features`, and the feature of the node."""
        node = self.node
        return self.system_features if node is None else [*self.system_features, node.feature]

    @property
    def silence(self) -> float:
        """Seconds a controller that does not answer keeps this builder: a dial's TCP connect, its SSH handshake, and
        a link whose keepalives go unanswered."""
        return self.keepalive_interval * self.keepalive_count_max


ProviderName = Literal["vivarium", "ec2", "gha", "nomac", "kubernetes"]
"""A provisioning provider: each has its own settings block in :class:`ProvisioningSettings`."""


class ProvisioningPoolSettings(BaseModel):
    """One kind of builder machine the provisioner starts. nixidae/nixidae#1198."""

    model_config = ConfigDict(extra="forbid")

    name: str
    """The pool's name, in ``pynixd state`` and in a client's ``builders``."""
    provider: ProviderName | None = None
    """Who starts this pool's machines; ``None`` takes :attr:`ProvisioningSettings.provider`."""
    template: str
    """The provider's name for the kind of machine: a vivarium template, an EC2 launch template."""
    systems: list[str] = Field(min_length=1)
    """The systems a machine of the pool builds."""
    features: list[str] = Field(default_factory=list)
    """The features a machine of the pool has. Name every feature that a build may require, also the ones Nix
    has by default, such as ``big-parallel``: pynixd gives the pool no build that requires another one. The
    installer does not turn on Nix's experimental features ``ca-derivations`` and ``recursive-nix``, so a machine
    that it sets up builds nothing that needs them (nixidae/nixidae#2160)."""
    derivation_plugins: list[BuiltinPluginSpec] = Field(default_factory=list)
    """Plugins each machine's store loads: the join ticket carries them, and the installer configures them
    (``--derivation-plugins``). Their features join :attr:`features`. Built-in kinds only: the controller places
    builds by a plugin's feature before any machine exists, so it must know the feature without loading the plugin.
    A template's installer must know ``--derivation-plugins``."""
    mandatory_features: list[str] = Field(default_factory=list)
    """Features a build must need to launch a machine of this pool or to run on one (``Machine::mandatoryMet``).
    Empty: any build its systems and features cover."""
    fetch_fixed_inputs_from: int | None = Field(default=None, ge=0)
    """NAR bytes from which a machine of the pool downloads a fixed-output input itself, not from pynixd; ``None``:
    never. It becomes :attr:`StoreSpecBase.fetch_fixed_inputs_from` of each machine's store."""
    deferred_optimise: bool = False
    """Each machine's store links its built outputs after the build answers
    (:attr:`LocalSocketStoreSpec.deferred_optimise`). The join ticket carries it, and the installer reads it there. A
    template's installer must know the field when it is on."""
    pressure_wait: float = Field(default=60.0, ge=0)
    """Seconds a build that a busy store holds must wait before it counts as demand. A build that no
    store can take counts at once."""
    max_instances: int = Field(default=1, ge=0)
    """The most machines at once."""
    min_instances: int = Field(default=0, ge=0)
    """Machines kept up with no build to do."""
    launch_ahead_seconds: float = Field(default=0.0, ge=0)
    """How long before its inputs are ready a build that only a pool may take can have a machine of this pool. The pool
    starts it as soon as pynixd decides to build, so that it is up when the last input is. For inputs that take longer
    than this, the machine ends, and another one starts when they are ready: this bounds what a machine costs that
    waits. 0: a machine starts when the inputs are ready. ``docs/design/rent-early.md``."""
    slots: int = Field(default=1, ge=1)
    """Builds one machine takes at once; its builder declares the same :attr:`max_jobs`."""
    idle_seconds: float = Field(default=300.0, ge=0)
    """The shortest idle spell that ends a machine. A machine may idle for as long as it took to boot,
    between this and :attr:`idle_max_seconds`: a second launch would cost that boot again. A machine that holds
    an output for a request that still runs is not idle (``docs/design/deferred-outputs.md``)."""
    idle_max_seconds: float | None = Field(default=None, ge=0)
    """The longest idle spell; ``None``: no cap but :attr:`launch_timeout`, which bounds the boot."""
    housekeeping_seconds: float = Field(default=600.0, ge=0)
    """How long after its last build a machine may work for the pool: it puts large results and inputs into the bucket
    of :attr:`derivation_plugins` then, and no build waits for it. It ends when that is done and its idle time is over.
    0: a build uploads before its answer. ``docs/design/shared-pool-store.md``, "Housekeeping"."""
    launch_timeout: float = Field(default=180.0, gt=0)
    """Seconds a machine may take from launch to registration before it is ended. An EC2 builder took
    21-29 s on 2026-11-17."""
    claim_weight: float | None = Field(default=None, gt=0)
    """A build its history expects to run at least this many boots of the pool's machine waits for one, and no
    store outside the pool takes it: a boot is worth paying for a long build only. It waits while the pool can
    take it: not in a launch's back-off, and not with every slot of :attr:`max_instances` taken. ``None``: the pool
    launches only for builds no store takes now. nixidae/nixidae#1736."""
    boot_seconds: float = Field(default=60.0, gt=0)
    """The boot :attr:`claim_weight` prices until a machine of the pool registers; then its measured boot. An EC2
    Graviton builder of sg1 took 33 s on 2026-12-01."""
    unknown_build_seconds: float = Field(default=30.0, gt=0)
    """What a pool's backlog counts for a build with no history. With a :attr:`claim_weight`, the pool also launches
    the machines its backlog pays for: queued builds and builds waiting on their inputs, summed, kept busy for
    :attr:`claim_weight` boots each beside the slots of the stores outside the pool. nixidae/nixidae#1740."""
    single_use: bool = False
    """Each machine takes one build and is ended when that build ends, so no build sees what another left.
    :attr:`slots` must be 1. nixidae/nixidae#1560."""

    allow_no_chroot: bool = False
    """The pool's machines build derivations with ``__noChroot``, outside Nix's sandbox, and nothing else.

    Such a build runs as a build user of the machine, and sees its files, its network and its devices. So the pool must
    be :attr:`single_use`, takes no :attr:`derivation_plugins`, and pynixd does not start with it when its own store has
    :attr:`LocalSocketStoreSpec.enforce_sandbox`, or a :attr:`~LocalSocketStoreSpec.bucket`, which signs every path.
    The pool adds the feature ``unsandboxed`` to its :attr:`features` and :attr:`mandatory_features`, and naming the
    pool in ``builders`` does not waive it.

    pynixd sends a derivation there only for a trusted client, and only when it has ``__noChroot``, requires
    ``unsandboxed`` and names its output paths. It signs neither the outputs nor their realisations, also not in a cold
    tier (:attr:`S3BinaryCacheSpec.gc_cold`), runs no post-build hook on them, and refuses a build whose outputs refer to a path that only the machine has. A template's installer
    must know the field. nixidae/nixidae#2360."""

    @model_validator(mode="after")
    def _no_chroot_is_alone(self) -> ProvisioningPoolSettings:
        named = UNSANDBOXED_FEATURE in {*self.features, *self.mandatory_features}
        if not self.allow_no_chroot:
            if named:
                raise ValueError(f"pool {self.name}: the feature 'unsandboxed' needs allow_no_chroot")
            return self
        if not self.single_use:
            raise ValueError(f"pool {self.name}: allow_no_chroot needs single_use: a build may change its machine")
        if self.derivation_plugins:
            raise ValueError(f"pool {self.name}: allow_no_chroot takes no derivation_plugins")
        if self.fetch_fixed_inputs_from is not None:
            raise ValueError(
                f"pool {self.name}: allow_no_chroot takes no fetch_fixed_inputs_from: the machine refuses each fetch"
            )
        if "uid-range" in self.features:
            raise ValueError(f"pool {self.name}: allow_no_chroot takes no feature 'uid-range', which needs the sandbox")
        return self

    @model_validator(mode="after")
    def _single_use_has_one_slot(self) -> ProvisioningPoolSettings:
        if self.single_use and self.slots != 1:
            raise ValueError(f"pool {self.name}: a single_use pool has one slot, not {self.slots}")
        return self

    @model_validator(mode="after")
    def _mandatory_are_features(self) -> ProvisioningPoolSettings:
        if extra := set(self.mandatory_features) - self.all_features:
            raise ValueError(f"pool {self.name}: mandatory features not in its features: {sorted(extra)}")
        return self

    @model_validator(mode="after")
    def _idle_bounds(self) -> ProvisioningPoolSettings:
        if self.idle_max_seconds is not None and self.idle_max_seconds < self.idle_seconds:
            raise ValueError(f"pool {self.name}: idle_max_seconds is less than idle_seconds")
        return self

    @model_validator(mode="after")
    def _plugins_go_together(self) -> ProvisioningPoolSettings:
        if error := _plugins_error(self.derivation_plugins):
            raise ValueError(f"pool {self.name}: {error}")
        return self

    @model_validator(mode="after")
    def _a_catalog_needs_time(self) -> ProvisioningPoolSettings:
        if not self.housekeeping_seconds and any(
            isinstance(spec, ImpureCachePluginSpec) and spec.bucket is not None and spec.bucket.catalog is not None
            for spec in self.derivation_plugins
        ):
            raise ValueError(
                f"pool {self.name}: bucket.catalog needs housekeeping_seconds, as the machines write to the store after their builds"
            )
        return self

    @property
    def all_features(self) -> set[str]:
        """`features` and the features of `derivation_plugins` and `allow_no_chroot`, and those of the terms that a machine of
        this pool can hold: a memory limit on Linux, the plugins of a rule, and a tree that a rule names."""
        limits = {MEMORY_LIMIT_FEATURE} if any(system.endswith("-linux") for system in self.systems) else set[str]()
        plugins = {spec.feature for spec in self.derivation_plugins}
        by_rule = {RULE_PLUGINS_FEATURE} if plugins else set[str]()
        if any(isinstance(spec, ImpureCachePluginSpec) and spec.bucket is not None for spec in self.derivation_plugins):
            by_rule.add(TREE_NAMES_FEATURE)
        return set(self.features) | plugins | by_rule | self._unsandboxed | limits

    @property
    def keeps_results(self) -> bool:
        """Whether the machines put their large results into a bucket (:attr:`ImpureCacheBucketSpec.publish_from`)."""
        return any(
            isinstance(spec, ImpureCachePluginSpec) and spec.bucket is not None and spec.bucket.publish_from is not None
            for spec in self.derivation_plugins
        )

    @property
    def all_mandatory_features(self) -> set[str]:
        """`mandatory_features`, and the one of `allow_no_chroot`."""
        return set(self.mandatory_features) | self._unsandboxed

    @property
    def _unsandboxed(self) -> set[str]:
        return {UNSANDBOXED_FEATURE} if self.allow_no_chroot else set()


class Ec2StoreVolumeSettings(BaseModel):
    """A gp3 volume that holds a template's whole ``/nix``. It outlives its instances, unless :attr:`keep` is off.

    pynixd makes the volume at the template's first launch, and finds it again by its tag ``pynixd-store-volume``,
    which holds :attr:`ProvisioningSettings.owner` and the template's name. pynixd never changes or deletes it: it
    costs money until someone deletes it, and the next launch then makes a new one. It is in one availability zone,
    and each builder starts there. With no capacity in that zone, pynixd logs ``store_volume_skipped`` and starts a
    builder with an empty store in any zone, or in the zone of :attr:`Ec2TemplateSettings.subnet_id`. A builder on the volume powers off at the spot interruption notice, so
    that ``/nix`` unmounts cleanly. The defaults of :attr:`iops` and :attr:`throughput` are gp3's baseline.
    ``docs/design/remembered-store.md``.
    """

    model_config = ConfigDict(extra="forbid")

    size_gib: int = Field(ge=16)
    """The volume's size in GiB, set when pynixd creates it."""
    iops: int = Field(default=3000, ge=3000, le=80000)
    """The volume's provisioned IOPS, set when pynixd creates it."""
    throughput: int = Field(default=125, ge=125, le=2000)
    """The volume's provisioned throughput, in MiB/s, set when pynixd creates it."""
    keep: bool = True
    """``False``: each builder gets a new, empty volume, which EC2 deletes with it. So the pool may have several
    builders, each in any zone, and no volume costs money between them. The store then has ``fsync-metadata = false``,
    collects no garbage, and takes none of the ``gc_`` settings here. ``docs/design/cache-in-a-bucket.md``."""
    gc_max_age: int = Field(default=14 * 24 * 3600, gt=0)
    """The builder's :attr:`StoreSpecBase.gc_max_age`: a store that outlives its instances needs the age rule."""
    gc_target_usage: float = Field(default=0.8, gt=0, lt=1)
    """The builder's :attr:`StoreSpecBase.gc_target_usage` on the volume."""
    gc_high_watermark: float = Field(default=0.9, gt=0, lt=1)
    """The builder's :attr:`PynixdSettings.gc_high_watermark`: one Chromium build writes tens of GB within the hour."""

    @model_validator(mode="after")
    def _watermark_over_target(self) -> Ec2StoreVolumeSettings:
        if self.gc_high_watermark <= self.gc_target_usage:
            raise ValueError("gc_high_watermark must be over gc_target_usage: the gap between them is the hysteresis")
        return self

    @model_validator(mode="after")
    def _as_fast_as_gp3_allows(self) -> Ec2StoreVolumeSettings:
        if self.iops > max(3000, 500 * self.size_gib):
            raise ValueError(
                f"iops: gp3 allows 500 for each GiB, so {500 * self.size_gib} for size_gib {self.size_gib}"
            )
        if self.throughput > self.iops / 4:
            raise ValueError(
                f"throughput: gp3 allows a quarter of iops, so {self.iops // 4} MiB/s for iops {self.iops}"
            )
        return self

    @model_validator(mode="after")
    def _a_new_volume_collects_nothing(self) -> Ec2StoreVolumeSettings:
        unused = sorted(name for name in self.model_fields_set if name.startswith("gc_"))
        if unused and not self.keep:
            raise ValueError(
                f"store_volume with keep = false takes no {', '.join(unused)}: the volume ends with its machine"
            )
        return self


class InstallerCheckSettings(BaseModel):
    """Which installer a template's machines download, for each provider whose machines do."""

    installer_url: str | None = None
    """``None``: the tarball of the ``pynixd-installer`` release for the machine's system."""
    installer_sha256: str | None = Field(default=None, pattern=r"^[0-9a-f]{64}$")
    """The SHA-256 of the file at :attr:`installer_url`, in hex as ``sha256sum`` prints it. The machine compares it
    before it unpacks the file, and on a difference it installs nothing and ends. ``None``: the machine installs what
    the address serves. It needs an ``installer_url`` whose content never changes."""

    @model_validator(mode="after")
    def _digest_of_a_named_file(self) -> Self:
        if self.installer_sha256 is not None and self.installer_url is None:
            raise ValueError("installer_sha256 needs an installer_url: the content of the default one changes")
        return self


class Ec2TemplateSettings(InstallerCheckSettings):
    """One kind of EC2 spot builder: a stock image that installs pynixd at boot. nixidae/nixidae#1198."""

    model_config = ConfigDict(extra="forbid")

    instance_types: list[str] = Field(min_length=1)
    """Tried in order: a type with no spot capacity now gives way to the next. All of one :attr:`arch`."""
    arch: Literal["x86_64", "aarch64"] = "x86_64"
    """The CPU of :attr:`instance_types`: it picks the default image and installer."""
    image: str | None = None
    """An AMI id, or ``resolve:ssm:<parameter>``, which EC2 resolves at each launch. ``None``: Ubuntu 26.04 for :attr:`arch`."""
    root_device: str = "/dev/sda1"
    """The image's root device name: Ubuntu's."""
    root_gib: int = Field(default=64, ge=8)
    """The size of the root disk, in GiB."""
    subnet_id: str | None = None
    """``None`` takes the default VPC, and of its zones the cheapest one with capacity: each of :attr:`instance_types` in
    its cheapest zone, then each in its next one. The controller's credentials then need
    ``ec2:DescribeSpotPriceHistory``; without it EC2 picks the zone. ``docs/design/launch-by-price.md``."""
    security_group_ids: list[str] = Field(default_factory=list)
    """A builder only dials out; the default VPC's default group allows that."""
    idle_poweroff: float = Field(default=600.0, gt=0)
    """The builder's own guard: it powers off, and so terminates, after this many quiet seconds, until the
    controller sends its idle limit at registration (:class:`Lease`). Then the guard uses that limit and one minute
    more. A builder is quiet when it runs no build, its pynixd serves no operation, no client holds a path there,
    and its store database does not change."""
    bootstrap_deadline: float = Field(default=180.0, gt=0)
    """The builder powers off if setting itself up takes longer, the wait for a :attr:`store_volume` included."""
    max_lifetime: float = Field(default=86400.0, gt=0)
    """The builder powers off this long after boot, whatever runs: the backstop when no controller ends it and its
    idle guard cannot. A build still running then fails on it, and goes to another store."""
    store_volume: Ec2StoreVolumeSettings | None = None
    """A volume that holds the builder's ``/nix`` from one launch to the next. ``None``: each builder starts with
    an empty store on its root disk. One builder at a time, unless :attr:`Ec2StoreVolumeSettings.keep` is off: the
    pool that uses the template has ``max_instances`` 1, and no other pool uses it. The installer of a template with a
    kept volume must know ``--spot-notice`` and the ``--gc-*`` flags."""
    instance_profile: str | None = Field(default=None, pattern=r"^[\w+=,.@-]{1,128}$")
    """The name of an IAM instance profile. ``None``: the builder has no AWS credentials. With one, pynixd on the
    builder has the credentials of its role. No build can ask for them: the builder closes the metadata service for
    every user but root, and powers off when it cannot. But pynixd itself fetches an ``s3://`` address of
    ``builtin:fetchurl`` with them, so a client can read whatever the role can read. The controller's own credentials
    need ``iam:PassRole`` for the role."""
    instance_store: bool = False
    """The builder's ``/nix`` is on the instance's own NVMe disk, build directories included. Each of
    :attr:`instance_types` must have one (``c8id``, not ``c8i``): a builder without one powers off at
    :attr:`bootstrap_deadline`. With a :attr:`store_volume` whose :attr:`~Ec2StoreVolumeSettings.keep` is off, a type
    may lack one: a type whose own disk has at least :attr:`~Ec2StoreVolumeSettings.size_gib` uses it, and any other
    gets the new volume. The controller's credentials then need ``ec2:DescribeInstanceTypes``; without it each builder
    gets the volume."""
    nested_virtualization: bool = False
    """The builder has ``/dev/kvm``, for a build that requires ``kvm``. Name that feature in the pool. Each of
    :attr:`instance_types` must allow it, or EC2 refuses the launch: AWS's user guide lists the Intel types that do."""

    @model_validator(mode="after")
    def _one_disk_for_the_store(self) -> Ec2TemplateSettings:
        if self.instance_store and self.store_volume is not None and self.store_volume.keep:
            raise ValueError("instance_store and a kept store_volume both hold /nix: set one of them, or keep = false")
        return self

    @property
    def image_id(self) -> str:
        cpu = {"x86_64": "amd64", "aarch64": "arm64"}[self.arch]
        return (
            self.image
            or f"resolve:ssm:/aws/service/canonical/ubuntu/server/26.04/stable/current/{cpu}/hvm/ebs-gp3/ami-id"
        )

    @property
    def installer(self) -> str:
        return self.installer_url or (
            f"https://github.com/nixidae/nixidae/releases/download/pynixd-installer/pynixd-{self.arch}-linux.tar.zst"
        )


class Ec2Settings(BaseModel):
    """Where and as whom the EC2 provider launches. nixidae/nixidae#1198."""

    model_config = ConfigDict(extra="forbid")

    region: str
    """The AWS region."""
    profile: str | None = None
    """An AWS profile; ``None`` takes botocore's default chain (environment, instance role)."""
    templates: dict[str, Ec2TemplateSettings]
    """The kinds of machine, by the name a pool's :attr:`template` gives."""
    resource_tags: dict[str, str] = Field(default_factory=lambda: {"pynixd-cloud-builder": "true"})
    """Added to every resource a launch makes, so one tag finds all of them."""
    endpoint: str | None = None
    """``None`` takes the region's public endpoint."""


class GhaTemplateSettings(InstallerCheckSettings):
    """One kind of GitHub Actions job builder: a runner that installs pynixd from the tarball. nixidae/nixidae#1473.

    Linux runners only: the job holds itself open with the idle guard, which needs systemd.
    """

    model_config = ConfigDict(extra="forbid")

    runs_on: list[str] = Field(default_factory=lambda: ["ubuntu-latest"], min_length=1)
    """The job's ``runs-on`` labels: GitHub's runners, or another service's that runs GitHub Actions jobs."""
    arch: Literal["x86_64", "aarch64"] = "x86_64"
    """The runners' CPU: it picks the default installer."""
    idle_seconds: float = Field(default=600.0, gt=0)
    """The job's own guard ends it after this many quiet seconds, until the controller sends its idle
    limit at registration (:class:`Lease`). Then the guard uses that limit and one minute more. Quiet is as for
    :attr:`Ec2TemplateSettings.idle_poweroff`."""
    bootstrap_minutes: int = Field(default=10, ge=1)
    """The install step's ``timeout-minutes``. A runner's queue time comes before it; the pool's
    :attr:`launch_timeout` must cover both."""

    @property
    def installer(self) -> str:
        return self.installer_url or (
            f"https://github.com/nixidae/nixidae/releases/download/pynixd-installer/pynixd-{self.arch}-linux.tar.zst"
        )


class GhaSettings(BaseModel):
    """Which workflow the GitHub Actions provider dispatches, and as whom. nixidae/nixidae#1473."""

    model_config = ConfigDict(extra="forbid")

    repository: str = Field(pattern=r"^[\w.-]+/[\w.-]+$")
    """``owner/name``: the repository that holds the workflow and the ``PYNIXD_TICKET_KEY`` secret."""
    workflow: str = "pynixd-builder.yml"
    """The workflow's file name, under ``.github/workflows``."""
    ref: str = "main"
    """The branch or tag whose workflow runs."""
    token_file: Path
    """A GitHub token that may dispatch and cancel the repository's workflow runs (``actions: write``)."""
    ticket_key_file: Path
    """The key that seals each join ticket: the repository secret ``PYNIXD_TICKET_KEY``, base64 of 32 bytes."""
    api_url: str = "https://api.github.com"
    """The API's address, for GitHub Enterprise."""
    templates: dict[str, GhaTemplateSettings]
    """The kinds of runner, by the name a pool's :attr:`template` gives."""
    history_seconds: float = Field(default=86400.0, gt=0)
    """How far back the provider lists runs. A run older than this counts as gone; GitHub ends a hosted
    runner's job after 6 h."""


class NomacTemplateSettings(InstallerCheckSettings):
    """One kind of NoMac Mac: its limits and how it becomes a builder. Every limit is set on each start, so
    NoMac's own defaults never apply."""

    model_config = ConfigDict(extra="forbid")

    volume: Literal["case-insensitive", "case-sensitive"] = "case-insensitive"
    """The /nix volume's format, as ghanix's ``macosVolume``."""
    max_duration_seconds: int = Field(default=8 * 3600, ge=60)
    """NoMac stops the Mac after this long, whatever it does."""
    idle_timeout_seconds: int = Field(default=1800, ge=60, le=3600)
    """NoMac stops the Mac after this long with no command, SSH or CPU use: the end of a Mac whose
    controller died. The controller ends an idle builder sooner, by the pool's :attr:`idle_seconds`."""
    spend_cap_usd: float = Field(default=2.0, gt=0)
    """NoMac stops the Mac once it has cost this much. A Mac costs $0.90 an hour (2026-11-19)."""
    parallel: bool = False
    """Start beside a Mac the account already runs. Without it, a start while one runs is ``NoCapacity``."""
    bootstrap_seconds: int = Field(default=600, ge=60, le=3600)
    """The bootstrap job's own limit. The pool's :attr:`launch_timeout` ends a Mac that has not joined sooner."""

    @property
    def installer(self) -> str:
        return self.installer_url or (
            "https://github.com/nixidae/nixidae/releases/download/pynixd-installer/pynixd-aarch64-darwin.tar.xz"
        )

    @property
    def volume_format(self) -> str:
        """The format as ``diskutil`` names it."""
        return "APFS" if self.volume == "case-insensitive" else "Case-sensitive APFS"


class NomacSettings(BaseModel):
    """Which NoMac account the NoMac provider starts Macs in. nixidae/nixidae#1198."""

    model_config = ConfigDict(extra="forbid")

    api_key_file: Path
    """A NoMac API key (``nmk_...``)."""
    api_url: str = "https://nomac.app/api/v1"
    """The API's address."""
    state_file: Path = Path("/var/lib/pynixd/nomac.json")
    """The tags of each start, which a NoMac session cannot carry, and its join ticket until it is used."""
    templates: dict[str, NomacTemplateSettings]
    """The kinds of Mac, by the name a pool's :attr:`template` gives."""
    history_seconds: float = Field(default=86400.0, gt=0)
    """How long the provider remembers a start whose session is gone."""


class KubernetesTemplateSettings(BaseModel):
    """One kind of builder pod. nixidae/nixidae#1560."""

    model_config = ConfigDict(extra="forbid")

    pod: dict[str, Any]  # A Pod manifest: its schema is the API server's, which validates it at each launch.
    """The pod, as ``kubectl`` takes it. The provider sets its name, adds a label, the tags annotation and the
    ticket volume, and ``restartPolicy: Never`` unless the pod sets one. Its pynixd runs the reverse initiator
    with :attr:`join_ticket` at :attr:`ticket_dir`/ticket. The container needs a passwd entry for its uid: without one, uid 0
    is no ``root``, and the controller's session to the builder is an untrusted user's."""
    container: str | None = None
    """The container the ticket is mounted in; ``None``: the first."""
    build_container: str | None = None
    """The container the build runs in, which takes a build pod's requests; ``None``: *container*. A runner
    template's runner container takes them whatever this says."""
    ticket_dir: Path = Path("/run/pynixd-join")
    """Where the pod finds its join ticket."""


class KubernetesSettings(BaseModel):
    """Which cluster and namespace the Kubernetes provider starts builder pods in. nixidae/nixidae#1560."""

    model_config = ConfigDict(extra="forbid")

    kubeconfig: Path | None = None
    """``None``: kr8s' own search, the pod's service account first, then ``KUBECONFIG`` and ``~/.kube/config``."""
    context: str | None = None
    """The kubeconfig context. ``None`` takes the current one, or the pod's service account."""
    namespace: str = "default"
    """The namespace of the builder pods."""
    templates: dict[str, KubernetesTemplateSettings]
    """The kinds of pod, by the name a pool's :attr:`template` gives."""
    node_builds_annotation: str | None = None
    """The annotation that says how many builds run on a node that is cordoned or takes no builds for another reason.

    pynixd writes it on the Node, and removes it when the node takes builds again. It needs the right to ``patch``
    nodes. ``None`` writes nothing. docs/design/node-drain.md."""
    reserved_label: str | None = None
    """The label that reserves a node: with the value ``true``, the builders that name this node get only builds that
    require the feature ``node-<name of the node>``, and pynixd counts on the node for no build pod. The templates
    must keep their pods off it, with a node affinity.

    ``None`` reserves no node. docs/design/reserved-nodes.md."""
    max_builds_label: str | None = None
    """The label that says how many builds the builders of a node run at once, all together, build pods not counted.
    It only lowers what a builder declares. A value that is no whole number from 1 up counts as 1.

    ``None`` reads no such label. docs/design/reserved-nodes.md."""


class ProvisioningSettings(SettingsNotes):
    """Builders started on demand, which register through the reverse acceptor. nixidae/nixidae#1198."""

    model_config = ConfigDict(extra="forbid")
    removed_settings: ClassVar[frozenset[str]] = frozenset({"route_plugin"})

    provider: ProviderName = "vivarium"
    """The provider of each pool that names none."""
    vivarium_socket: Path = Path("/run/vivarium/cloud.sock")
    """The socket of vivarium's cloud, for ``provider = "vivarium"``."""
    ec2: Ec2Settings | None = None
    """Required with ``provider = "ec2"``."""
    gha: GhaSettings | None = None
    """Required with ``provider = "gha"``."""
    nomac: NomacSettings | None = None
    """Required with ``provider = "nomac"``."""
    kubernetes: KubernetesSettings | None = None
    """Required with ``provider = "kubernetes"``."""
    owner: str | None = None
    """The tag that marks this pynixd's machines, so a restart finds them. ``None`` takes the host name."""
    acceptor_host: str | None = None
    """The address a launched builder dials, in its join ticket. ``None`` leaves it to the builder's own settings."""
    acceptor_port: int | None = None
    """The port a launched builder dials. ``None`` leaves it to the builder's own settings."""
    pools: Annotated[
        list[ProvisioningPoolSettings],
        Experiment(
            replaces="every builder is configured or registers by itself",
            issue=1198,
            tests=("tests/unit/test_provisioner.py",),
        ),
    ] = Field(default_factory=list)
    """The machines to start, in order: a waiting build counts against the first pool that builds it."""
    heartbeat: float = Field(default=30.0, gt=0)
    """The longest the loop sleeps without a scheduling pass, a join or a leave to wake it."""

    @property
    def providers(self) -> frozenset[ProviderName]:
        """The providers the pools use."""
        return frozenset(pool.provider or self.provider for pool in self.pools)

    @model_validator(mode="before")
    @classmethod
    def _refuse_the_moved_plugin(cls, data: object) -> object:  # type: ignore[operator]  # zuban-bug: zuban calls the PydanticDescriptorProxy from @model_validator over @classmethod; pydantic documents this order, and mypy accepts it
        if isinstance(data, dict) and "route_plugin" in data:
            raise ValueError(
                "route_plugin is gone: name the plugin in the setting rules.plugin. Its factory is a class,"
                " 'pynixd_nel:Nel' for rules in Nix"
            )
        return data

    @model_validator(mode="after")
    def _provider_settings(self) -> ProvisioningSettings:
        # Without pools, `provider` alone names one: it must have its settings too.
        for name in self.providers | {self.provider}:
            if name == "ec2" and self.ec2 is None:
                raise ValueError('provider "ec2" needs the ec2 settings')
            if name == "gha" and self.gha is None:
                raise ValueError('provider "gha" needs the gha settings')
            if name == "nomac" and self.nomac is None:
                raise ValueError('provider "nomac" needs the nomac settings')
            if name == "kubernetes" and self.kubernetes is None:
                raise ValueError('provider "kubernetes" needs the kubernetes settings')
        return self

    @model_validator(mode="after")
    def _one_builder_per_store_volume(self) -> ProvisioningSettings:
        # An EBS attach is exclusive: a second machine of the template would never get the volume.
        if self.ec2 is None:
            return self
        users: dict[str, list[ProvisioningPoolSettings]] = {}
        for pool in self.pools:
            if (pool.provider or self.provider) == "ec2":
                users.setdefault(pool.template, []).append(pool)
        for name, template in self.ec2.templates.items():
            pools = users.get(name, [])
            if template.instance_profile is not None and (outside := [p.name for p in pools if p.allow_no_chroot]):
                raise ValueError(
                    f"pools {outside} have allow_no_chroot and a template with an instance_profile: a build outside the"
                    " sandbox may not run on a machine with AWS credentials"
                )
            if template.store_volume is None or not template.store_volume.keep:
                continue
            if len(pools) > 1:
                raise ValueError(
                    f"ec2 template {name!r} has a store volume, and pools {[p.name for p in pools]} use it"
                )
            if pools and pools[0].max_instances > 1:
                raise ValueError(f"pool {pools[0].name!r} uses a template with a store volume: max_instances above 1")
            if pools and pools[0].allow_no_chroot:
                raise ValueError(
                    f"pool {pools[0].name!r} has allow_no_chroot and a template with a store volume: the next machine"
                    " would get the store that a build outside the sandbox could reach"
                )
        return self


class SSHStoreSpecBase(StoreSpecBase):
    """How pynixd reaches a remote machine over SSH, whatever it then talks to there."""

    host: str
    """The machine to reach, as ``ssh`` takes it."""
    port: int | None = 22
    """``null`` takes the ``Port`` of :attr:`ssh_config`, else 22."""
    username: str | None = None
    """The user to log in as. ``None`` leaves it to ``ssh``."""
    known_hosts: str | list[str] = Field(default_factory=list)
    """Where the host key of this builder is named: a file, or a list of files read when they exist.

    A host these files do not name is trusted on first use, as OpenSSH's
    ``StrictHostKeyChecking=accept-new``: pynixd records the key it first
    presents in :attr:`ssh_known_hosts_file` and refuses any other key later. A
    host they name with other keys is refused. With ``ssh_config``, the files
    it names are read after these. nixidae/nixidae#1811.

    ``"accept-any"`` accepts any host key, for a loopback connection to a local
    virtual machine whose key changes at each boot. ``null`` is the older
    spelling of it.
    """

    @field_validator("known_hosts", mode="before")
    @classmethod
    def _null_accepts_any(cls, value: object) -> object:
        return ACCEPT_ANY_HOST_KEY if value is None else value

    monitor: bool = True
    """Read the CPU, the pressure and the disk of the machine. The ranking uses them."""
    client_keys: list[Any] = Field(default_factory=list)
    """Private key files to log in with. Empty takes what ``ssh`` finds. With :attr:`ssh_config`, each
    ``IdentityFile`` there is tried after these, as with ``ssh -i``."""
    persistent_connection: bool = True
    """Whether to hold one SSH connection open for the life of the store.

    True, the default, is what a normal remote builder wants. The connection
    is opened at startup and kept, so its state *is* the health of the store:
    the reconnect loop, the backoff and the circuit breaker all read it, and
    the resource monitor polls over it. A builder that is up looks up because
    the socket is there.

    False suits a builder that starts on demand -- a local VM behind a
    socket-activated unit, with a watchdog that stops it once the last
    connection closes. pynixd then connects on first use and drops the
    transport once its pool holds nothing, so the builder is free to go away.
    First use is the start of pynixd for a store whose settings do not name its
    systems, or that sets :attr:`probe`: pynixd has to ask the builder then.
    The cost is the measurement above: with no connection there is nothing to
    read the store's health from, and pynixd learns a backend is down by
    failing to reach it.

    Set ``monitor = false`` alongside it. The monitor polls over the same
    connection, so it would hold the builder awake by itself. Issue nixidae/nixidae#203.
    """

    host_public_key: str | None = None
    """The one host key accepted, an OpenSSH public key line; it overrides :attr:`known_hosts`.

    Nix's ``base64-ssh-public-host-key``, decoded (``ssh.cc:11``).
    """
    compress: bool = False
    """SSH compression, as Nix's ``compress`` (``ssh.cc:107``)."""
    connect_timeout: float | None = None
    """Seconds to reach the host and log in; ``None`` takes ``ConnectTimeout`` of :attr:`ssh_config`, else
    :attr:`default_connect_timeout`."""
    internal_fields: ClassVar[frozenset[str]] = StoreSpecBase.internal_fields | {
        "default_connect_timeout",
        "ssh_options",
    }
    default_connect_timeout: float | None = SSH_NG_BUILDER_CONNECT_TIMEOUT
    """The limit when neither :attr:`connect_timeout` nor :attr:`ssh_config` has one; a substituter's URL sets a shorter one."""
    ssh_options: list[str] = Field(default_factory=list)
    """Config lines that win over :attr:`ssh_config`: ``NIX_SSHOPTS``, for a store from an ``ssh-ng://`` URL."""
    ssh_config: list[str] = Field(default_factory=list)
    """OpenSSH client config files, read at each connect as Nix's ``ssh`` reads them; a missing one is skipped.

    For this host they set ``HostName``, ``User``, ``Port``, ``IdentityFile``,
    ``UserKnownHostsFile`` and ``GlobalKnownHostsFile``, where this spec sets
    none, with OpenSSH's defaults for the host key files. Empty keeps the
    host key files of :attr:`known_hosts` alone, and :mod:`asyncssh` reads
    ``~/.ssh/config`` for the other settings. ``StrictHostKeyChecking yes``
    refuses a host that no host key file names; any other value trusts it on
    first use.
    """


class SSHSubprocessStoreSpec(SSHStoreSpecBase):
    """A remote Nix daemon accessed via ``ssh <host> nix-daemon --stdio``.

    Spawns a new ``nix-daemon`` process per connection over SSH.
    """

    store_class = "SSHSubprocessStore"

    type: Literal["ssh-subprocess"] = "ssh-subprocess"
    remote_command: list[str] | None = None
    """The command that serves the daemon protocol on the host; ``None`` derives it from :attr:`nix_bin` and :attr:`store_path`.

    An ``ssh-ng://`` URL sets Nix's: ``remote-program``, ``--stdio``, then
    ``--store`` and ``remote-store`` when given (``ssh-store.cc:227``).
    """
    expand_program: bool = False
    """Whether the remote shell expands the words of :attr:`remote_command` before ``--stdio``, such as ``~/bin/nix-daemon``.

    An ``ssh-ng://`` URL sets it: Nix's ``ssh`` quotes nothing.
    """

    def reference_key(self) -> object | None:
        """Every setting an ``ssh-ng://`` URL names, and :attr:`no_schedule`, so a configured builder is never a substituter's store."""
        return (
            "ssh-ng",
            self.username,
            self.host,
            self.port,
            tuple(self.known_hosts) if isinstance(self.known_hosts, list) else self.known_hosts,
            tuple(self.ssh_config),
            self.host_public_key,
            tuple(str(key) for key in self.client_keys),
            tuple(self.remote_command or ()),
            self.compress,
            self.trusted,
            self.want_mass_query,
            self.no_schedule,
        )

    def to_store(self, store_id: str) -> SSHSubprocessStore:
        """Build an ``SSHSubprocessStore`` from this spec."""
        from .store import SSHSubprocessStore

        return SSHSubprocessStore(
            self.model_copy(update={"store_id": StoreId(store_id)}),
        )


class SSHSocketStoreSpec(SSHStoreSpecBase):
    """A remote Nix daemon accessed via SSH with Unix socket forwarding.

    Reuses an existing daemon socket on the remote host through an SSH
    tunnel, avoiding per-connection daemon startup overhead.
    """

    store_class = "SSHSocketStore"

    type: Literal["ssh-socket"] = "ssh-socket"
    socket_path: Path = Path("/nix/var/nix/daemon-socket/socket")
    """The daemon's socket on that machine."""

    def to_store(self, store_id: str) -> SSHSocketStore:
        """Build an ``SSHSocketStore`` from this spec."""
        from .store import SSHSocketStore

        return SSHSocketStore(
            self.model_copy(update={"store_id": StoreId(store_id)}),
        )


NarCompression = Literal["zstd", "xz", "none"]
"""How a binary cache compresses the NARs it writes; Nix's ``compression`` names."""


class BinaryCacheSpecBase(StoreSpecBase):
    """A read-only substitution source in Nix's binary cache layout, with health tracking."""

    trusted: bool = False
    """``False`` lets the local daemon check each path against its own
    ``trusted-public-keys``, as Nix does for a substituter (``substitution-goal.cc:236``)."""
    store_dir: str | None = None
    """``?store=``: the store directory the cache serves (``StoreDirConfig::storeDir``); ``None`` is pynixd's own."""
    max_fail_ratio: float = 0.5
    """The share of failed requests past which the cache counts as down."""
    health_window: int = 10
    """How many of the last requests :attr:`max_fail_ratio` looks at."""
    no_schedule: bool = True
    gc_enabled: bool = False
    drop_unopened: bool = False
    """An HTTP or S3 cache whose ``nix-cache-info`` cannot be read refuses to start, as Nix's does. A
    substituter that a client names sets it; a configured cache starts with Nix's defaults instead."""

    def to_substituter(self, store: Store) -> CacheSubstituter:
        return self._cache_substituter(store)

    def _cache_substituter(
        self, store: Store, *, asked_last: bool = False, joins_every_client: bool = False, vouches: bool = False
    ) -> CacheSubstituter:
        from .store.binary_cache import BinaryCacheStore
        from .substituters import CacheSubstituter

        if not isinstance(store, BinaryCacheStore):
            raise TypeError(f"{type(self).__name__} makes a binary cache, not {type(store).__name__}")
        return CacheSubstituter(
            store,
            priority=self.priority,
            priority_given="priority" in self.model_fields_set,
            trusted=self.trusted,
            asked_last=asked_last,
            joins_every_client=joins_every_client,
            vouches=vouches,
        )


class HTTPBinaryCacheSpec(BinaryCacheSpecBase):
    """A remote binary cache accessed via HTTP, with a concurrency limit."""

    store_class = "HTTPBinaryCacheStore"

    type: Literal["http-binary-cache"] = "http-binary-cache"
    url: str
    """The cache's address, ``http://`` or ``https://``."""
    max_concurrent: int | None = None
    """Requests at once. ``None`` is 100."""

    def stable_by_default(self) -> bool:
        return self.url.rstrip("/") == STABLE_CACHE

    def reference_key(self) -> object | None:
        """The URL with no trailing slash, the store directory, the trust and ``want-mass-query``."""
        return ("http", self.url.rstrip("/"), self.store_dir, self.trusted, self.want_mass_query)

    def to_store(self, store_id: str) -> HTTPBinaryCacheStore:
        """Build an ``HTTPBinaryCacheStore`` from this spec."""
        from .store import HTTPBinaryCacheStore

        return HTTPBinaryCacheStore(
            self.model_copy(update={"store_id": StoreId(store_id)}),
        )


class LocalBinaryCacheSpec(BinaryCacheSpecBase):
    """A binary cache in a directory, Nix's ``file://`` store."""

    store_class = "LocalBinaryCacheStore"

    type: Literal["local-binary-cache"] = "local-binary-cache"
    path: Path
    """The directory that holds the cache."""
    secret_key: Path | None = None
    """Nix's ``secret-key``: the key file that signs each path pynixd writes. Set, the store writes.

    Configuration only: a client's ``file://`` substituter never makes pynixd write."""
    compression: NarCompression = "xz"
    """Nix's ``compression``, with Nix's default (``binary-cache-store.hh:28``)."""

    @property
    def writable(self) -> bool:
        return self.secret_key is not None

    def reference_key(self) -> object | None:
        """The directory, the store directory, the trust, ``want-mass-query``, and what a write needs."""
        return (
            "file",
            self.path,
            self.store_dir,
            self.trusted,
            self.want_mass_query,
            self.secret_key,
            self.compression,
        )

    def to_store(self, store_id: str) -> LocalBinaryCacheStore:
        """Build a ``LocalBinaryCacheStore`` from this spec."""
        from .store import LocalBinaryCacheStore

        return LocalBinaryCacheStore(
            self.model_copy(update={"store_id": StoreId(store_id)}),
        )


class S3BinaryCacheSpec(BinaryCacheSpecBase):
    """A binary cache in an S3 bucket, Nix's ``s3://`` store: HTTP with SigV4 signatures (``filetransfer.cc:728``)."""

    store_class = "S3BinaryCacheStore"

    type: Literal["s3-binary-cache"] = "s3-binary-cache"
    bucket: str
    """The bucket's name."""
    key: str = ""
    """The prefix inside the bucket that holds the cache."""
    region: str | None = None
    """The bucket's region. ``None`` is ``us-east-1``."""
    scheme: str | None = None
    """``http`` or ``https``. ``None`` is ``https``."""
    endpoint: str | None = None
    """The server, for a store that is not AWS."""
    endpoint_file: Path | None = None
    """A file that holds :attr:`endpoint`, read when the store is built: for an endpoint that names an account, which a
    settings file in the world-readable store must not carry. Not with :attr:`endpoint`."""
    addressing_style: Literal["auto", "path", "virtual"] = "auto"
    """Whether the bucket is in the path or in the host name. ``auto`` picks."""
    profile: str | None = None
    """The AWS configuration profile the credentials come from; ``None`` is botocore's default chain."""
    max_concurrent: int | None = None
    """Requests at once. ``None`` is 100."""
    secret_key: Path | None = None
    """Nix's ``secret-key``: the key file that signs each path pynixd uploads. Set, the store writes.

    Configuration only: a client's ``s3://`` substituter never makes pynixd write."""
    compression: NarCompression = "zstd"
    """How an uploaded NAR is compressed."""
    multipart_chunk_size: int = 5 * 1024 * 1024
    """Nix's ``multipart-chunk-size``: the smallest part; a large NAR takes larger parts."""
    compression_threads: int = Field(default=0, ge=0)
    """The threads that ``zstd`` gets for a NAR of 32 MiB or more, at most one for each core. ``0``: one core, with nothing beside
    it. 8 take about 200 MiB for each upload that runs, and are 3 to 4.5 times as fast."""
    parts_in_flight: int = Field(default=8, ge=1)
    """Upload parts in flight at once, over every NAR the store sends. Each holds one part in memory."""
    ranges_in_flight: int = Field(default=32, ge=1)
    """Ranges of 8 MiB at once, shared by the NARs over 8 MiB that the store reads: S3 gives one request about 85 MB/s. Each holds its
    bytes in memory, and each NAR has at least two. ``1``: a NAR is one request."""
    key_write_interval: float | None = Field(default=None, ge=0)
    """Seconds from the start of one write to an object to the start of the next. ``None``: 1 for a host of Cloudflare R2
    (``*.r2.cloudflarestorage.com``), 0 for any other.

    R2 allows one write a second to a key, and answers more with 429 "Reduce your concurrent request rate for the same
    object" (its limits page). The page does not name ``UploadPart``, but it counted: on sg1 one NAR with parallel parts was
    refused 106 times on 2026-12-02, and the cold tier's backoff stalled every upload behind it. So above ``0`` the parts of
    one NAR go one after another too: parts of 5 MiB at 1 s are 5 MiB/s for each NAR. With ``0`` they go at once, up to
    :attr:`parts_in_flight`. Other writes to one object never overlap, and writes to different objects do.
    ``docs/design/object-write-gate.md``."""
    gc_cold: bool = False
    """The collector's cold tier: a path leaves the local store once its closure is here or in a :attr:`gc_stable` store.

    Needs :attr:`secret_key`. One store at most carries it. nixidae/nixidae#1417.
    """
    gc_cold_verify: bool = False
    """Ask the bucket for each recorded path before a pass deletes it locally: one HEAD a path.

    Off, the record alone admits a delete. That holds while nothing removes objects from the bucket: no
    lifecycle rule, no hand. Give the bucket no lifecycle rule that expires objects. A rule that aborts
    incomplete multipart uploads removes no object and is safe. nixidae/nixidae#1600.

    Either way, a read of the bucket that finds a recorded path missing drops the record, and the path goes up again
    if the local store still has it. Off, a lost path that nobody read is not found before its delete.
    """

    def to_substituter(self, store: Store) -> CacheSubstituter:
        """The cold tier holds what the collector took from the local store, so every client reaches it.

        NIX-DEVIATION (#27): ``substitution-goal.cc:116`` takes a substitute only under the client's
        ``trusted-public-keys``. A cold tier's path is one pynixd signed and the collector deleted from the local
        store, so its own key admits it: a client that sends its own keys still gets back what the collector took.
        Without it that client rebuilds the path. Reverse it if the cold tier serves paths pynixd did not upload.
        """
        return self._cache_substituter(store, joins_every_client=self.gc_cold, vouches=self.gc_cold)

    @model_validator(mode="after")
    def _cold_writes(self) -> Self:
        if self.gc_cold and self.secret_key is None:
            raise ValueError("gc_cold needs secret_key: the cold tier uploads what it keeps")
        if self.endpoint is not None and self.endpoint_file is not None:
            raise ValueError("endpoint and endpoint_file name the same thing: set one")
        return self

    @property
    def has_endpoint(self) -> bool:
        return self.endpoint is not None or self.endpoint_file is not None

    def resolved_endpoint(self) -> str | None:
        """:attr:`endpoint`, or what :attr:`endpoint_file` holds. Reads the file."""
        if self.endpoint_file is None:
            return self.endpoint
        return self.endpoint_file.read_text().strip()

    @property
    def writable(self) -> bool:
        return self.secret_key is not None

    def url(self) -> str:
        """The HTTP base URL of the cache; :exc:`ValueError` with Nix's text for an address Nix refuses."""
        return https_url(
            self.bucket,
            self.key,
            region=self.region,
            scheme=self.scheme,
            endpoint=self.resolved_endpoint(),
            style=self.addressing_style,
        )

    def reference_key(self) -> object | None:
        """Every setting the URL names, and the trust."""
        return (
            "s3",
            self.bucket,
            self.key.strip("/"),
            self.region,
            self.scheme,
            self.endpoint,
            self.endpoint_file,
            self.addressing_style,
            self.profile,
            self.store_dir,
            self.trusted,
            self.want_mass_query,
            self.secret_key,
            self.compression,
        )

    def to_store(self, store_id: str) -> S3BinaryCacheStore:
        """Build an ``S3BinaryCacheStore`` from this spec."""
        from .store import S3BinaryCacheStore

        return S3BinaryCacheStore(self.model_copy(update={"store_id": StoreId(store_id)}))


class PoolResultsSpec(S3BinaryCacheSpec):
    """The large results of a pool's machines (:attr:`ImpureCacheBucketSpec.publish_from`), which only these machines write and read.

    pynixd makes one; no configuration names it. It has no signing key: one on each machine would prove nothing about a bad machine.
    """

    trusted: bool = True
    key_write_interval: float | None = 0
    multipart_chunk_size: int = 16 * 1024 * 1024
    parts_in_flight: int = Field(default=32, ge=1)
    compression_threads: int = Field(default=8, ge=0)

    @property
    def writable(self) -> bool:
        return True

    def to_store(self, store_id: str) -> PoolResultsStore:
        from .store.s3_binary_cache import PoolResultsStore

        return PoolResultsStore(self.model_copy(update={"store_id": StoreId(store_id)}))


class GhaCacheSpec(BinaryCacheSpecBase):
    """The GitHub Actions cache of the job pynixd runs in: substitutes from it, uploads built outputs to it.

    nixidae/nixidae#1377. The runner gives the credentials only to an action, so a step writes
    them to *credentials_file* before pynixd starts; without the file the cache stays closed.
    """

    store_class = "GhaCacheStore"

    type: Literal["gha-cache"] = "gha-cache"
    credentials_file: Path = Path("/etc/pynixd/gha-cache.json")
    """A JSON object of ``ACTIONS_RESULTS_URL``, ``ACTIONS_RUNTIME_TOKEN``, ``ACTIONS_CACHE_SERVICE_V2`` and
    ``ACTIONS_CACHE_MODE``, as the runner names them. It holds a token: mode 0600, root's."""
    trusted: bool = True
    """Its narinfos carry no signature, as magic-nix-cache's do (``main.rs:438``, ``?trusted=1``).
    A job writes only to its own ref's scope, and any code that can write there can also change the job."""
    uploads: bool = True
    """Upload each output pynixd builds, when the job's cache mode allows writes."""
    version_salt: str = ""
    """Mixed into every entry's version: two salts are two caches in one repository."""
    max_concurrent_uploads: int = 4
    """Uploads at once."""

    def reference_key(self) -> object | None:
        """The credentials file and the salt: one cache per pair."""
        return ("gha-cache", self.credentials_file, self.version_salt, self.store_dir)

    def to_substituter(self, store: Store) -> CacheSubstituter:
        """Asked last, as the store's MNC-DEVIATION says, and in every client's list.

        MNC-DEVIATION (#1398): ``main.rs:438`` writes the cache into nix.conf's ``extra-substituters``,
        and a client that sends its own ``substituters`` loses it. A Nix client sends nix.conf's list
        too, so here the cache joins every client's list; ``use-substitutes = false`` still leaves it
        out. Reverse it if a job needs to keep this cache out while it substitutes from others.
        """
        return self._cache_substituter(store, asked_last=True, joins_every_client=True)

    def to_store(self, store_id: str) -> GhaCacheStore:
        """Build a ``GhaCacheStore`` from this spec."""
        from .store import GhaCacheStore

        return GhaCacheStore(self.model_copy(update={"store_id": StoreId(store_id)}))


StoreSpec = Annotated[
    LocalSocketStoreSpec
    | ExternalUnixStoreSpec
    | SSHSubprocessStoreSpec
    | SSHSocketStoreSpec
    | ReverseStoreSpec
    | BuildPodStoreSpec
    | HTTPBinaryCacheSpec
    | LocalBinaryCacheSpec
    | S3BinaryCacheSpec
    | GhaCacheSpec,
    Field(discriminator="type"),
]


class _ConfigFileSource(PydanticBaseSettingsSource):
    """Read settings fields from a JSON config file (PYNIXD_CONFIG)."""

    def __init__(self, settings_cls: type[BaseSettings]) -> None:
        super().__init__(settings_cls)

    def get_field_value(self, field: Any, field_name: str) -> tuple[Any, str, bool]:
        """Return no value — all fields are loaded in ``__call__``."""
        return None, field_name, False

    def __call__(self) -> dict[str, Any]:
        """Load settings from the JSON file at ``PYNIXD_CONFIG``.

        A name that is no setting stays in, for the model to refuse. Returns
        empty dict if the path is unset or does not exist.
        """
        config_path = self.settings_cls.model_fields.get("config")
        if config_path is None:
            return {}
        env_val = self.current_state.get("config")
        if env_val is None:
            return {}
        path = Path(env_val)
        if not path.exists():
            return {}
        with path.open() as f:
            data: dict[str, Any] = json.load(f)
        return data


def _is_on(value: object) -> bool:
    """*value* as pydantic reads a bool, an environment variable's text included; false for what it refuses."""
    try:
        return TypeAdapter(bool).validate_python(value)
    except ValidationError:
        return False


def _unknown_setting(at: tuple[str | int, ...]) -> InitErrorDetails:
    """The error for the unknown setting *at*. It carries the name and not the value, which can be a secret."""
    reason = PydanticCustomError(
        "unknown_setting",
        "unknown setting '{name}'. Correct or remove it, or set allow_unknown_settings = true to skip it",
        {"name": str(at[-1])},
    )
    return InitErrorDetails(type=reason, loc=at, input=str(at[-1]))


class PynixdSettings(BaseSettings):
    """Unified configuration from env vars (priority) and config file.

    Env var mapping: PYNIXD_<FIELD_NAME> (e.g. PYNIXD_SSH_PORT → ssh_port).
    Config file fields (lower priority) are loaded from the JSON file at
    PYNIXD_CONFIG (if it points to an existing path).
    """

    model_config = SettingsConfigDict(env_prefix="PYNIXD_")

    config: Path | None = None
    """The JSON file that holds the other settings."""
    stores: dict[str, StoreSpec] = Field(default_factory=dict)
    """The stores pynixd knows, by name: builders, caches and the store of this machine, ``local``."""
    allow_unknown_settings: bool = False
    """Start with a setting that this pynixd does not know, and log a warning that names it.

    Off, such a setting stops the start: a misspelt ``http_htpasswd`` would leave the binary cache open, and a misspelt
    ``host_public_key`` a host key unchecked. On, it is for one configuration that several versions of pynixd read, and
    for the development of a new setting."""
    # No `default_factory`: pydantic parses the signature of one at each load, on the event loop.
    _unknown_settings: tuple[str, ...] = PrivateAttr(default=())
    instance_db: Path | None = Path("/var/lib/pynixd/instance.sqlite")
    """pynixd's own records when the local store has no database of pynixd's: a relay's database is its daemon's.

    The records are the provisioner's machines, the placement trace and the build observations. pynixd makes
    the file and its directory at the first start. A store pynixd manages keeps them in its store database.
    ``None``, or a file pynixd cannot open, keeps no records there, and provisioning pools then refuse to start.
    """

    ssh_host: str = "127.0.0.1"
    """The address of the SSH listener. Empty is every interface, IPv4 and IPv6."""
    ssh_port: int | None = 2234
    """The port of the SSH listener, which serves ``ssh-ng://`` clients. ``None`` serves none."""
    ssh_host_key: Path | None = None
    """The private key file the SSH listener presents, made when it is not there. ``None`` makes a key for each
    start."""
    ssh_max_startups: int = Field(default=100, ge=1)
    """Connections that may wait unauthenticated at once, on each listening socket. OpenSSH's ``MaxStartups`` drops
    every new one at 100 by default. pynixd closes one more too, but an address that holds fewer places than another
    takes one from it. All clients behind one address, such as a load balancer's, count as one."""
    ssh_login_timeout: float = Field(default=120.0, gt=0)
    """Seconds a connection has to authenticate: OpenSSH's ``LoginGraceTime``, 120 by default."""
    ssh_user_keys: list[Path] = Field(default_factory=list)
    """``authorized_keys`` files whose keys the SSH listener admits as untrusted users.

    Read at each authentication, so an edit applies to the next connection.
    No key in either list admits nobody. Issue #94.
    """
    ssh_admin_keys: list[Path] = Field(default_factory=list)
    """``authorized_keys`` files whose keys the SSH listener admits as trusted.

    What Nix's ``trusted-users`` grants, tied to the key and never to the
    username a client sends.
    """
    ssh_known_hosts_file: Path = SSH_KNOWN_HOSTS_FILE
    """Where pynixd records the key each SSH peer presents on first use, in OpenSSH's ``known_hosts`` format.

    Every SSH connection pynixd dials reads it, unless a pin names the peer's key. A peer recorded here
    that presents another key is refused, and pynixd never rewrites an entry: delete the line to accept
    a new key. A file pynixd cannot write fails the connection. nixidae/nixidae#1811.
    """

    remote_settings: list[str] = Field(default_factory=lambda: ["timeout", "max-silent-time", "keep-going"])
    """The Nix settings pynixd takes from a client on another machine, by name.

    Such a client names ``set-options-by-name`` (huggorm's Nix) and sends every
    setting it overrides, its user nix.conf and ``NIX_CONFIG`` included. A
    delegating client's
    ``max-jobs = 0`` would stop this daemon building, so a setting not listed
    here is dropped. The trust rules apply first. nixidae/nixidae#1198.
    """

    unix_path: Path | None = Path("/run/pynixd/pynixd.sock")
    """The socket for clients on this machine. ``None`` serves none."""
    handover_path: Path | None = None
    """The control socket of a hand-over: ``pynixd handover`` takes this process's listeners through it.

    Root only (mode 0600). ``None`` serves none, and a reload then restarts. docs/design/upgrade-handover.md.
    """
    drain_limit: float = 86400.0
    """Seconds a process that handed over serves its remaining sessions and builds; then it closes as on a stop."""
    drain_moves_sessions: bool = True
    """A draining process gives each idle Unix client to its successor, with the client's temporary roots.

    Off, an idle client such as ``nix repl`` keeps the old process for up to :attr:`drain_limit`.
    """

    # `""`, and not `"0.0.0.0"`. asyncio reads an empty host as "every
    # interface" and binds one socket per family, so the server answers over
    # IPv6 too. `"0.0.0.0"` is IPv4 only: on a single-stack IPv6 cluster the
    # kubelet dials the Pod's v6 address, gets ECONNREFUSED, and the
    # `httpGet /healthz` probe never passes. Same value as `ssh_host` takes
    # in nixkube, for the same reason.
    http_host: str = ""
    """The address of the HTTP listener. Empty is every interface, IPv4 and IPv6."""
    http_port: int | None = None
    """The port of the HTTP listener: the binary cache, ``/metrics`` and ``/healthz``. ``None`` serves none."""
    warm_start: bool = True
    """Load every module the settings run, and compile every wire codec of each protocol pair, in worker
    threads ahead of use (:func:`instance.preload`, :func:`wire.warm_codecs`).

    A long-lived server gains: none of that work lands on its event loop later. A process that serves one
    request loses: a build pod paid 0.27 s for :func:`instance.preload` and 140-240 ms for each pair its connections named,
    for the few codecs it uses. Off, each module and codec loads at its first use (``pynixd build-pod``).
    """
    http_enable_cache: bool = True
    """Serve the local store as a binary cache."""
    http_enable_metrics: bool = True
    """Serve ``/metrics``."""
    http_metrics_no_auth: bool = True
    """Serve ``/metrics`` to any peer, for a Prometheus scraper without credentials.

    The metrics name each store, each upstream host (credentials removed) and the counts of builds and
    transfers. Set ``False`` where the HTTP port faces peers that should not learn those."""
    http_user: str | None = None
    """The user name of HTTP basic authentication. ``None``, with no :attr:`http_htpasswd`, asks for none."""
    http_pass: str | None = None
    """The password for :attr:`http_user`."""
    http_htpasswd: Path | None = None
    """A file of users and password hashes, as ``htpasswd`` writes it."""
    http_priority: int = 30
    """The ``Priority`` of the cache's ``nix-cache-info``. Nix asks a lower number first; cache.nixos.org is 40."""
    http_idle_timeout: float = 75.0
    """Seconds an HTTP connection may take to send the complete headers of a request, its first or its next.

    pynixd then closes the connection. The time that a request's body takes does not count."""
    http_upstream_race: bool = True
    """Answer HTTP cache misses from a race of the HTTP substituters.

    Nix asks each substituter in turn for every path. pynixd asks all of
    its HTTP substituters at once instead: the ``.narinfo`` goes out from
    the first store that answers, and a NAR the local store does not hold
    streams, decompressed, from the highest-priority store that answered.
    Issue #85, nixidae/nixidae#1137.
    """
    http_upstream_negative_ttl: float = 60.0
    """How long a total upstream miss stays a miss for one ``.narinfo`` hash.

    A repeated miss would otherwise re-race every substituter on each
    request. Brief on purpose: an upstream that just fetched the path
    should become visible within about this long. Issue #85.
    """

    # How long the event loop may go without running a callback before
    # `/healthz` reports unhealthy. Everything this process serves is answered
    # by the loop, so a stall past this means it is serving nothing.
    #
    # 5 seconds is chosen to sit well under a probe's own timeout, so the
    # endpoint fails with a named reason before the probe fails with none. The
    # right value is a property of the workload -- a host pushing a large
    # closure stalls longer than a laptop -- so it is configurable, and
    # `pynixd_event_loop_lag_seconds` on /metrics is what to set it from.
    health_loop_lag_max: float = 5.0
    """Seconds the event loop may stall before ``/healthz`` fails."""
    # The span the check looks back over. A stall must stop counting once the
    # process is serving again, or one bad transfer holds the pod unhealthy.
    health_loop_lag_window: float = 30.0
    """Seconds that ``/healthz`` looks back over for a stall."""
    # How long a no-op may wait for a worker thread before `/healthz` fails.
    # A full pool under load clears in seconds; a pool of threads blocked in
    # `flock` never does (nixidae/nixidae#1647).
    health_worker_wait_max: float = 30.0
    """Seconds a no-op may wait for a worker thread before ``/healthz`` fails."""
    # Dump every thread's Python stack when the loop stops beating for this
    # long. 0 disables it. `None` is half of `health_loop_lag_max`
    # (`stall_traceback_threshold`).
    #
    # **At or under the health limit, never above it.** A stall that fails
    # `/healthz` is the stall that gets the pod killed, so it is the one that
    # needs a stack. Above the limit, a run of shorter stalls holds the probe
    # failing until the kubelet kills the pod, and nothing is dumped: on sg1
    # on 2026-11-14, three stalls of 5-10 s and fifteen of 2.5-5 s killed
    # pynixd, with the threshold at 30 s and no dump written.
    #
    # Half, and not equal: the watchdog checks once a second, so a dump
    # threshold at the limit itself misses most stalls just past it.
    #
    # **This exists because the failure is not reproducible.** A push on
    # nixlab2 sat at 100% CPU for about ten minutes with no progress, having
    # moved 42.9 MiB in total, so the cost is not proportional to the bytes and
    # a local benchmark has never produced it. The restart that follows
    # destroys the evidence.
    #
    # A watchdog thread reads a timestamp `LoopLagMonitor` writes every sample.
    # It works for the case that matters: CPU-bound Python releases the GIL
    # every switch interval, so the watchdog runs even while the loop does not.
    # A stall inside a C call that holds the GIL would defeat it.
    stall_traceback_seconds: float | None = None
    """Seconds of stall before pynixd writes the stack of each thread. 0 writes none; ``None`` is half of
    :attr:`health_loop_lag_max`.

    0 also turns off the time of each run of Python's memory collector: the metric
    ``pynixd_python_gc_duration_seconds`` and the trace spans."""
    # A second place to write the stall dump, which a container restart cannot
    # take away. `None` writes to stderr only.
    #
    # **stderr is not a reliable sink for this one.** It reaches the container
    # log, which is the first place to look, but the stall this catches
    # typically ends in a liveness restart: that races the log shipper, and a
    # pod deleted and recreated takes the previous container's log with it. An
    # instrument whose only sink is destroyed by the event it records is not an
    # instrument.
    #
    # Point it at a persistent volume. On a pod that boots from a PVC, a path
    # under that volume survives both the restart and the recreation.
    stall_traceback_path: Path | None = None
    """A file for those stacks, beside stderr. Put it on a volume that outlives the process."""
    # Also dump the loop thread's stack from a SIGALRM handler, which names a C
    # call that holds the GIL while it runs (`StallWatchdog`). It takes
    # SIGALRM, so nothing else in the process may use it.
    stall_traceback_gil_dump: bool = False
    """Also write the stack of a C call that holds the GIL. It takes ``SIGALRM``."""
    # How large `stall_traceback_path` may grow. 0 removes the cap.
    #
    # A setting rather than a constant because a constant can only be changed
    # by a release, and the person who points the sink at a volume is the one
    # who knows what that volume can spare. Same argument as the path itself.
    #
    # 8 MiB is on the order of a thousand dumps, which is far past the point
    # where the file stops being a diagnostic and becomes a symptom. The cap
    # keeps the FIRST dumps and refuses later ones rather than rotating: the
    # first stall after a deployment usually explains the ones after it, and
    # rotation is what would throw it away.
    stall_traceback_max_bytes: int = STALL_TRACEBACK_MAX_BYTES
    """How large :attr:`stall_traceback_path` may grow. 0 is no limit."""
    http_upload_dir: Path | None = None
    """Where an upload to the binary cache lands before the store takes it. Set, the cache takes ``PUT``, and it needs
    credentials."""

    https_port: int | None = None
    """The port of the HTTPS listener, which serves what the HTTP one does. ``None`` serves none."""
    https_cert: Path | None = None
    """The certificate file of the HTTPS listener."""
    https_key: Path | None = None
    """The private key file of the HTTPS listener."""

    reapi: ReapiSettings | None = None
    """``None`` serves none."""

    reverse_acceptor: ReverseAcceptorSettings = Field(
        default_factory=lambda: ReverseAcceptorSettings(authorized_builder_keys=None)
    )
    """The listener for builders that dial in, from behind NAT."""
    reverse_initiator: ReverseInitiatorSettings = Field(default_factory=ReverseInitiatorSettings)
    """The controller this machine dials, to build for it."""
    more_reverse_initiators: dict[str, ReverseInitiatorSettings] = Field(default_factory=dict)
    """Further controllers this builder registers with, each by its own dial, beside :attr:`reverse_initiator`.

    A name is a label for the log. Each is off unless it sets :attr:`enabled`, as :attr:`reverse_initiator` is.
    """
    provisioning: ProvisioningSettings = Field(default_factory=ProvisioningSettings)
    """Off while :attr:`pools` is empty. A pool needs the reverse acceptor and the store database."""
    rules: RulesSettings = Field(default_factory=RulesSettings)
    """Who may decide about single builds with a rule, and in which language."""
    pod_name: str | None = None
    """The pod pynixd runs in, from the downward API. With :attr:`pod_uid` and :attr:`pod_namespace`, each build pod
    names it as its owner, and the garbage collector deletes the build pods when that pod is gone."""
    pod_uid: str | None = None
    """The uid of :attr:`pod_name`."""
    pod_namespace: str | None = None
    """Must be the build pods' namespace: Kubernetes counts an owner in another namespace as absent, and
    deletes the pods it owns."""
    pod_ip: str | None = None
    """The address of :attr:`pod_name`: the lease holder writes it into its Services' EndpointSlices
    (:class:`KubernetesRouteSpec`)."""

    admin_users: set[str] = Field(default_factory=set)
    """Deprecated: list the key in :attr:`ssh_admin_keys` instead.

    A session whose key is in :attr:`ssh_user_keys` and whose username is here is
    trusted. Every key that logs in under one name shares the grant, which
    is the problem :attr:`ssh_admin_keys` solves (nixidae/nixidae#532). Kept so a config
    that sets it keeps its trusted users: pynixd ignores an unknown key.
    """

    session_builder_linger: float = 60.0
    """Seconds a store of a client's ``builders`` stays open with no session or build that needs it.

    A reopen costs a ``nix daemon`` start for a local machine and an SSH
    handshake for an ``ssh-ng://`` host, so a client that builds again within
    the linger keeps its store. nixidae/nixidae#1243.
    """

    drv_hash_memo_bytes: int = Field(default=256 * 1024**2, ge=0)
    """Bytes the memo of derivation output hashes may hold; an entry costs about 500.

    It must hold a request's whole input closure, or each walk evicts what the next one reads: a sg1 deploy's
    closure is 36,632 derivations, about 18 MB. nixidae/nixidae#1761.

    A second memo beside it, of which derivations have an output that is unknown until it is built, has room for as many
    entries. When it is full, with the default, it takes 115 MiB, and up to 190 MiB if the two share no paths.
    """
    drv_hash_memo_idle_seconds: float = Field(default=24 * 3600.0, gt=0)
    """Seconds an output hash stays in the memo without a hit; each hit starts the time again."""

    gc_enabled: bool = True
    """Run the garbage collector."""
    gc_interval: float = Field(default=3600.0, gt=0)
    """Seconds between two full passes."""
    gc_poll_interval: float = Field(default=60.0, gt=0)
    """Seconds between disk-pressure checks.

    The watch reads the disk usage, which costs a ``statvfs`` and no locks,
    against the full pass, which traces the roots under the garbage
    collector lock. A minute answers an hour of writes; the full pass stays
    the backstop for slow drift on :attr:`gc_interval`.
    """
    gc_high_watermark: float | None = Field(default=None, gt=0)
    """Disk usage fraction that triggers a bounded pass between schedules.

    On a bucket store the fraction is of :attr:`LocalSocketStoreSpec.bucket_capacity`, and without one nothing triggers.

    ``None`` keeps schedule-only collection. A number runs a pass as soon as
    the watch reads over it, so a fill spike does not wait out :attr:`gc_interval`.
    The pass is bounded by :attr:`gc_target_usage` on the store, which should sit
    below this: the watermark starts relief, the target ends it, and that
    gap is the hysteresis. Without a target the triggered pass is
    unbounded, like the scheduled one.
    """
    gc_bucket_list_interval: float = Field(default=6 * 3600.0, gt=0)
    """Seconds between listings of a bucket store's bucket, for what its catalog does not name, such as build logs.

    One request per 1000 objects. Only with :attr:`LocalSocketStoreSpec.bucket_capacity`.
    """
    gc_drive_max_runs: int = Field(default=20, ge=1)
    """Collector runs per watermark drive before the watch reads the disk again.

    A run passes back to back until the store's target or until a pass
    frees nothing on disk. A run that ends over the target waits for the
    cold tier to cover what the next one would delete, then the drive
    starts the next run; without a cold tier the drive ends, and no new
    one starts until the store changes.
    """
    gc_cold_ahead: float | None = None
    """The disk fraction a stalled drive puts first in the cold tier's upload queue.

    ``None`` is the gap between :attr:`gc_high_watermark` and the store's :attr:`gc_target_usage`, one watermark
    drive, or 0.05 when either is unset. nixidae/nixidae#1417.
    """
    gc_cold_workers: int = Field(default=16, ge=0)
    """Paths the cold tier uploads at once. Most paths are small, so one path's fixed cost, a few round trips,
    weighs more than its bytes: on sg1, 370 of 486 uploads were under 1 MB and took half the time. nixidae/nixidae#1600.

    Zero starts no uploader: the collector then deletes only what something else recorded as covered.
    """
    gc_liveness_interval: float | None = Field(default=None, gt=0)
    """Seconds between Python liveness refreshes. ``None`` disables the background watch.

    Stable-root changes also trigger refreshes. Each collection refreshes liveness
    before planning, whether or not the background watch runs.
    """

    # Scheduling & Telemetry
    schedule_mode: ScheduleMode = ScheduleMode.auto
    """``auto`` schedules builds when a store other than the local one can build, or when the local store cannot
    build itself (a bucket store). ``proxy`` sends each build to the local store, and ``scheduler`` always queues."""
    ranking: StoreRankingSettings = Field(default_factory=StoreRankingSettings)
    """The weights by which pynixd picks a store for a build."""
    placement_trace: PlacementTraceSettings = Field(default_factory=PlacementTraceSettings)
    """The record of why each build went where it did."""
    tracing: TracingSettings = Field(default_factory=TracingSettings)
    """OpenTelemetry spans."""

    # Substitution scheduling
    substitution_cache_maxsize: int = 100_000
    """Paths whose answers from the substituters stay in memory."""
    substitution_positive_ttl: float = 300.0
    """Seconds that "this substituter has it" stays true."""
    substitution_negative_ttl: float = 15.0
    """Seconds that "this substituter does not have it" stays true."""
    substitution_health_window: int = 64
    """How many of the last queries decide whether a substituter is healthy."""
    substitution_health_min_fill_ratio: float = 0.10
    """The share of :attr:`substitution_health_window` that must have an answer before the check counts."""
    substitution_health_min_success_ratio: float = 0.50
    """A substituter whose share of answered queries is not over this counts as unhealthy."""
    substitution_query_timeout: float | None = None
    """Seconds one substituter query may take before it counts as "no substitute"; ``None`` is no deadline.

    Nix sets no deadline on a query (``substitution-goal.cc``), only the transfer's ``connect-timeout`` and
    ``stalled-download-timeout``. A 2 s deadline under load made pynixd build glibc's bootstrap chain
    from source instead of substituting it. nixidae/nixidae#1265.
    """
    untrusted_request_bytes: int = Field(default=256 * 1024 * 1024, ge=0)
    """The bytes that the strings of one request may take, from a client that is not trusted; 0 is no limit.

    Each string counts its length and 128 bytes. A NAR and a file do not count, because they are not held in
    memory. A client that goes past it reads an error, and its session ends."""
    force_substitute_on_destination: bool = False
    """Answer QueryValidPaths as if the client had set substitute=1.

    NIX-DEVIATION (#27): ``daemon.cc:370`` reads the substitute flag of op 31
    and runs ``substitutePaths`` before ``queryValidPaths``, and ``copyPaths`` at
    ``store-api.cc:1030`` passes the client's ``--substitute-on-destination``
    there. pynixd instead rewrites the flag to 1 on every client op 31 that
    did not set it, so each backend tries its own substituters for the
    missing paths before the client sends them. The difference is worth its
    cost where the destination sits next to a cache and the client does not:
    the flag is easy to leave out of a plain ``nix copy`` or a CI step, and
    then the whole closure crosses the slow link. It costs where the
    destination's substituter is slow or metered, because the bytes come
    from there instead of the client, so it stays off unless the operator
    takes that trade. To reverse it, measure the bytes on the client link
    against the bytes on the substituter link with the flag on and off; a
    parity run with it on reports the extra valid paths, which is the
    intended difference. Off keeps the gates byte-identical, so no
    ``EXEMPTIONS`` entry covers this. Issue #54.
    """

    pressure: PressureSettings = Field(default_factory=PressureSettings)
    """How the pressure of a machine moves its build limit. A store may have its own."""

    # Plugins
    plugins: list[Path] = Field(default_factory=list)
    """Python files that filter log events.

    pynixd takes the first file that defines ``filter(logger, level, event)`` and calls it for each event that
    :attr:`log_level` lets through. *event* is a dictionary, with the name of the event in ``event``. Return the
    dictionary to keep the event, or ``None`` to drop it. The file runs in pynixd's process, so pynixd leaves it out when
    another user than root, or the one that pynixd runs as, can change it or put it in place, and logs a warning.
    """

    server_plugins: tuple[ServerPluginSpec, ...] = ()
    """Classes that feed pynixd from outside. They can name SSH keys, which the SSH listener admits as untrusted
    users (``docs/design/ssh-key-sources.md``), and GC roots (:attr:`ServerPluginSpec.gc_roots`).

    A plugin that does not load, or that fails later, is an error in the log, and pynixd works without it.
    """

    # Logging (the log-level threshold; filtering is handled by plugins)
    log_level: str = "WARNING"
    """``DEBUG``, ``INFO``, ``WARNING`` or ``ERROR``."""

    developer: DeveloperSettings = Field(default_factory=DeveloperSettings)
    """Options for work on pynixd itself."""

    # Update Prometheus metrics (`/metrics`) on the hot paths: per-operation
    # counters and durations, per-transfer byte and path counters. On, because
    # a daemon nobody watches is a daemon nobody can explain. Off for a local
    # deployment that scrapes nothing: each `.labels()` takes a lock and a
    # lookup, each `.observe()` walks buckets, and a build pays both for
    # every one of its tens of thousands of operations. The internal
    # per-session timing (`client_op_timing`) is not this switch and stays:
    # it is a dict update, and the benchmark reads it.
    metrics_enabled: bool = True
    """Count operations, builds and transfers for ``/metrics``."""

    # Sign what an admin adds. pynixd's own store (an engine store) signs
    # AddToStoreNar and AddMultipleToStore with its `secret-key-files`;
    # another store signs `AddToStore` alone, by relay (`SignPathInfo`) or by
    # decomposing (local sign, then `AddSignatures`). An AddToStore dump is
    # content-addressed, so its path vouches for it. Off, as Nix signs build
    # outputs alone. A store that others build in turns it on: a client
    # that trusts only this store's key takes back what admins pushed.
    sign_added_paths: bool = False
    """Sign the paths that an admin adds, not only build outputs."""

    @classmethod
    def settings_customise_sources(
        cls,
        settings_cls: type[BaseSettings],
        init_settings: PydanticBaseSettingsSource,
        env_settings: PydanticBaseSettingsSource,
        dotenv_settings: PydanticBaseSettingsSource,  # noqa: ARG003
        file_secret_settings: PydanticBaseSettingsSource,  # noqa: ARG003
    ) -> tuple[PydanticBaseSettingsSource, ...]:
        """Configure settings source priority: init > env > JSON config file."""
        return (init_settings, env_settings, _ConfigFileSource(settings_cls))

    @property
    def stall_traceback_threshold(self) -> float:
        """Seconds of stall before the watchdog dumps stacks; 0 when it is off."""
        if self.stall_traceback_seconds is None:
            return self.health_loop_lag_max / 2
        return self.stall_traceback_seconds

    @property
    def reverse_initiators(self) -> list[ReverseInitiatorSettings]:
        """Each enabled initiator: :attr:`reverse_initiator`, then :attr:`more_reverse_initiators` by name."""
        every = [
            self.reverse_initiator,
            *(self.more_reverse_initiators[name] for name in sorted(self.more_reverse_initiators)),
        ]
        return [one for one in every if one.enabled]

    @property
    def unknown_settings(self) -> tuple[str, ...]:
        """The settings that :attr:`allow_unknown_settings` skipped, as ``stores.local.name``."""
        return self._unknown_settings

    def read_part[M: BaseModel](self, data: object, model: type[M], at: Location) -> tuple[M, tuple[str, ...]]:
        """*data*, which stands at *at* in these settings, as a *model* that they do not know, such as a plugin's.

        Its faults are those of every other setting: an unknown key raises, or :attr:`allow_unknown_settings` skips it.
        The second value names the skipped ones.
        """
        known, unknown = split_unknown(data, model, at)
        if unknown and not self.allow_unknown_settings:
            raise ValidationError.from_exception_data(type(self).__name__, [_unknown_setting(one) for one in unknown])
        try:
            return model.model_validate(known), tuple(map(dotted, unknown))
        except ValidationError as error:
            faults = [
                InitErrorDetails(
                    type=PydanticCustomError("plugin_option", "{said}", {"said": one["msg"]}),
                    loc=(*at, *one["loc"]),
                    # As in `_unknown_setting`: the value can be a secret.
                    input=str(one["loc"][-1]) if one["loc"] else at[-1],
                )
                for one in error.errors(include_url=False, include_input=False)
            ]
            raise ValidationError.from_exception_data(type(self).__name__, faults) from None

    @model_validator(mode="wrap")
    @classmethod
    def _know_every_setting(cls, data: object, handler: ModelWrapValidatorHandler[Self]) -> Self:  # type: ignore[operator]  # zuban-bug: zuban calls the PydanticDescriptorProxy from @model_validator over @classmethod; pydantic documents this order, and mypy accepts it
        known, unknown = split_unknown(data, cls)
        if not isinstance(data, dict) or not unknown:
            return handler(data)
        if not _is_on(data.get("allow_unknown_settings", False)):
            named = [_unknown_setting(at) for at in unknown]
            raise ValidationError.from_exception_data(cls.__name__, named)  # type: ignore[attr-defined]  # zuban-bug: so it reads `cls` as an instance
        settings = handler(known)
        settings._unknown_settings += tuple(map(dotted, unknown))  # noqa: SLF001 -- its own instance
        return settings

    @model_validator(mode="after")
    def _one_cold_tier(self) -> Self:
        cold = sorted(
            name for name, spec in self.stores.items() if isinstance(spec, S3BinaryCacheSpec) and spec.gc_cold
        )
        if len(cold) > 1:
            raise ValueError(f"one gc_cold store at most, and {', '.join(cold)} set it")
        buckets = [name for name, s in self.stores.items() if isinstance(s, LocalSocketStoreSpec) and s.bucket]
        if buckets and (open_ := [pool.name for pool in self.provisioning.pools if pool.allow_no_chroot]):
            raise ValueError(
                f"pool {open_[0]} has allow_no_chroot, and store {buckets[0]} is in a bucket, where pynixd signs every"
                " path that it writes: it would sign what a build outside the sandbox made"
            )
        return self

    @model_validator(mode="after")
    def _one_owner_pod(self) -> Self:
        given = [self.pod_name, self.pod_uid, self.pod_namespace]
        if not any(given):
            return self
        if not all(given):
            raise ValueError("pod_name, pod_uid and pod_namespace: set all three, or none")
        kubernetes = self.provisioning.kubernetes
        # Only build pods name this pod: reverse-builder pools may live in any namespace.
        builds_in_pods = any(isinstance(spec, BuildPodStoreSpec) for spec in self.stores.values())
        if builds_in_pods and kubernetes is not None and kubernetes.namespace != self.pod_namespace:
            raise ValueError(
                f"pod_namespace {self.pod_namespace} is not provisioning.kubernetes.namespace {kubernetes.namespace}:"
                " a build pod's owner in another namespace counts as absent, and Kubernetes deletes the pod"
            )
        return self

    @model_validator(mode="after")
    def _holder_route_pod(self) -> Self:
        spec = self.stores.get(str(LOCAL_STORE_ID))
        postgres = spec.postgres if isinstance(spec, LocalSocketStoreSpec) else None
        if postgres is None or postgres.lease is None or postgres.lease.kubernetes is None:
            return self
        if missing := [name for name in ("pod_name", "pod_ip", "pod_namespace") if not getattr(self, name)]:
            raise ValueError(
                f"lease.kubernetes needs {', '.join(missing)} from the downward API: the holder writes its own address"
            )
        return self

    def undecided_store(self) -> UndecidedStoreError | None:
        """Why :meth:`to_stores` refuses these settings, or ``None``.

        No validator: each command of the CLI loads settings, and only the daemon opens the local store.
        """
        specs = {str(LOCAL_STORE_ID): LocalSocketStoreSpec(), **self.stores}
        for name, spec in specs.items():
            if isinstance(spec, LocalSocketStoreSpec) and spec.undecided:
                return UndecidedStoreError(name)
        return None

    def to_stores(self) -> dict[StoreId, Store]:
        """Convert all store specs to live Store instances; :exc:`UndecidedStoreError` for :meth:`undecided_store`."""
        if undecided := self.undecided_store():
            raise undecided
        stores: dict[StoreId, Store] = {}
        for key, spec in self.stores.items():
            spec.settings = self
            store = spec.to_store(store_id=key)
            stores[store.store_id] = store
        return stores


class _FileSettings(PynixdSettings):
    """The settings of one file, with no environment variable over them."""

    @classmethod
    def settings_customise_sources(
        cls,
        settings_cls: type[BaseSettings],  # noqa: ARG003
        init_settings: PydanticBaseSettingsSource,
        env_settings: PydanticBaseSettingsSource,  # noqa: ARG003
        dotenv_settings: PydanticBaseSettingsSource,  # noqa: ARG003
        file_secret_settings: PydanticBaseSettingsSource,  # noqa: ARG003
    ) -> tuple[PydanticBaseSettingsSource, ...]:
        return (init_settings,)


def settings_of_file(path: Path) -> PynixdSettings:
    """What ``PYNIXD_CONFIG=path`` alone gives; :exc:`~pydantic.ValidationError` for what pynixd refuses."""
    return _FileSettings.model_validate(json.loads(path.read_text()))


def _rebuild(model: type[BaseModel]) -> None:
    """Resolve the forward references of *model* and of its subclasses at import.

    A model left incomplete rebuilds at its first validation: pydantic parses
    and evaluates each annotation then, on the event loop.
    """
    model.model_rebuild()
    for sub in model.__subclasses__():
        _rebuild(sub)


_rebuild(StoreSpecBase)
PynixdSettings.model_rebuild()
