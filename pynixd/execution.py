"""Running a placed build on its store, typed over the stores it reads.

:meth:`Scheduler.schedule` places a build through :class:`Placer`, and the placer's spawn
callback runs it here. Each dependency is a Protocol or a real object, so a
test's fake that lacks a member fails ``checks.types``, not the guest's unit
phase. nixidae/nixidae#1246.
"""

from __future__ import annotations

import dataclasses
import json
import re
import time
from typing import TYPE_CHECKING, Any, Final, Literal, Protocol, cast

import anyio
import structlog

from nix_daemon_protocol.build_resources import OutputTimes
from nix_daemon_protocol.logs import LogResult
from nix_daemon_protocol.protocol import ResultType, Verbosity
from nix_daemon_protocol.wire_time import TimeSpan
from pynixd_store.build_stats import BuildObservation, identity_of
from pynixd_store.builder.settings import NotBuiltHere
from pynixd_store.builder.usage import UsageSource
from pynixd_store.drv_hash import basic_output_hashes
from pynixd_store.memory_model import MemoryModel
from pynixd_store.store_path import StorePath
from pynixd_store.temp_roots import ROOTS_CLOSE_SECONDS

from . import metrics
from ._lazy import ssh_errors
from .allocator import outside_its_reach, takes_no_build_now
from .build_job import CENTRAL_SECONDS, seconds_line
from .build_result import failure, result_succeeded
from .coming_builders import COMING_BUILDER_WAITS
from .exceptions import (
    BackendError,
    BuilderGone,
    BuildLost,
    InfrastructureError,
    StoreRefuses,
    StoreUnreachable,
    error_text,
    leaves,
)
from .placement import client_forbids_local, ms_since, takes_after_kill
from .pod_size import most_growth
from .serde import (
    AddTempRootRequest,
    AddTempRootsRequest,
    BuildDerivationResponse,
    BuildResultStatus,
    DrvOutput,
    LogNext,
    Realisation,
    SetOptionsRequest,
)
from .staging import InputsUnavailable, Staged, Stager
from .store.base import get_current_system
from .store.build_pod_parts import NoNodeNow, PodDisrupted, PodOutOfMemory, PodUnplaced, checked_result
from .system_features import answers_for, effective_required_features, terms_of
from .tracing import Phase
from .trust import warning_text
from .unvouched import named_outputs
from .wire import FEATURE_ADD_TEMP_ROOTS

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Collection, Iterable, Mapping, MutableMapping
    from contextlib import AbstractAsyncContextManager

    from nix_daemon_protocol.aliases import StorePathSet
    from nix_daemon_protocol.build_resources import BuildResources
    from nix_daemon_protocol.context import LogSink
    from nix_daemon_protocol.ids import StoreId
    from nix_daemon_protocol.logs import LogMessage
    from nix_daemon_protocol.path_info import UnkeyedValidPathInfo
    from nix_daemon_protocol.valid_path_info import ValidPathInfo
    from nix_daemon_protocol.wire_ops import WireRequest
    from pynixd_store.build_stats import DerivationIdentity
    from pynixd_store.builder.settings import BuildSettings
    from pynixd_store.drv_parser import Derivation
    from pynixd_store.path_use import MarkKind

    from .allocator import Monitor
    from .build_queue import BuildQueue, QueuedBuild
    from .builders import RemoteBuild
    from .config import StoreRankingSettings
    from .serde import BuildDerivationRequest, BuildResult
    from .service import StoreService
    from .store.build_pods import PodAttempt
    from .store.transfer import CopyTimes
    from .unvouched import UnvouchedPaths

log = structlog.get_logger(__name__)

_MACHINE_FAULTS = (
    "No space left on device",
    "Disk quota exceeded",
    "Cannot allocate memory",
    "Too many open files",
    "Read-only file system",
    "Input/output error",
    "getting status of",
    "is not valid",
    "Killed",
)
"""Words in a failed build's message that blame the builder's machine, not the derivation."""


def machine_fault(result: BuildResult) -> str | None:
    """Why a failed result is the machine's fault, or ``None`` for the derivation's own failure.

    Nix marks a build that failed with a full disk, or any unsandboxed build,
    ``TransientFailure`` (``derivation-builder.cc:242-250``), and an error outside
    the builder ``MiscFailure`` (``derivation-building-goal.cc:805``). A builder
    whose goal never finished answers ``Cancelled``. The text catches a disk
    that filled and emptied again before Nix looked.
    """
    if result_succeeded(result):
        return None
    status = BuildResultStatus(result.status)
    if status == BuildResultStatus.RAISED:
        status = BuildResultStatus.MISC_FAILURE
    if status in (BuildResultStatus.TRANSIENT_FAILURE, BuildResultStatus.MISC_FAILURE, BuildResultStatus.CANCELLED):
        return status.name.lower()
    message = str(result.error_msg)
    return next((words for words in _MACHINE_FAULTS if words in message), None)


def found_no_place(places_builds: bool, result: BuildResult) -> str | None:
    """Why a failed result says the store found no place for the build, or ``None``.

    A store that places builds on stores of its own answers ``InputRejected`` when none of them takes the build
    (``Cannot build``, :class:`~pynixd.placement.Placer`): a successor of a hand-over whose builders have not
    come up yet. The stores here may still take it (docs/design/handover-queue.md).
    """
    if places_builds and result.status == BuildResultStatus.INPUT_REJECTED:
        return "no_place_there"
    return None


class Named(Protocol):
    @property
    def store_id(self) -> StoreId: ...


class Reads(Named, Protocol):
    """A store, as execution reads it: through the plain methods of :class:`Store`."""

    async def query_valid_paths(self, paths: Iterable[StorePath], *, substitute: bool = False) -> set[StorePath]: ...
    async def query_closure_with_info(self, paths: Iterable[StorePath]) -> list[ValidPathInfo]: ...
    async def find_realisation(self, key: DrvOutput, drv_path: StorePath, *, by_path: bool) -> Realisation | None: ...


class Answers(Reads, Protocol):
    """The local store, as execution reads and writes it: it also takes the realisations of what was built."""

    async def register_drv_output(
        self, realisation: Realisation, drv_path: StorePath, *, check_sigs: bool = True
    ) -> None: ...
    async def read_derivation(self, drv_store_path: StorePath | str) -> Derivation | None: ...
    async def query_valid_derivers(self, path: StorePath) -> set[StorePath]: ...


class BuildConn(Protocol):
    """A connection to a builder's daemon. Its temporary roots live as long as it does."""

    @property
    def standard_features(self) -> frozenset[str]: ...

    features: set[str]
    """What the daemon named in the handshake, pynixd's own operations among it."""
    holds_roots: bool
    dirty: bool
    """An exchange on it was cut off: nobody may use it again."""
    caller_watches: bool
    """The holder ends a silent exchange itself."""
    beat_at: float | None
    """When the daemon last said that it still works on the build; ``None``: never for this request."""

    @property
    def last_read_at(self) -> float: ...

    async def call(
        self,
        request: WireRequest,
        *,
        sink: LogSink | None = None,
        traceparent: str = "",
        suppress_last: bool = False,
        raise_on_error: bool = False,
        options: SetOptionsRequest | None = None,
        keep_logs: bool = False,
    ) -> Any: ...

    async def close(self) -> None: ...


class HoldConn(BuildConn, Protocol):
    """A connection of its own, outside the store's pools, that any task may close."""


class Talks(Reads, Protocol):
    """The store a builder talks to: its build and transfer connections."""

    @property
    def cores(self) -> int | None: ...

    fetch_fixed_inputs_from: int | None
    """`StoreSpecBase.fetch_fixed_inputs_from`: from which NAR size this builder fetches a fixed-output input itself."""
    downloads_results: bool
    """Whether this machine may find a large result in the bucket of its pool."""
    systems: set[str] | None
    """The systems this store builds; `None`: any."""
    pool: str | None
    """The pool whose machine this is; `None` for a store that pynixd did not start."""

    @property
    def link_lost(self) -> bool: ...

    def build_conn(self, options: SetOptionsRequest | None = None, /) -> AbstractAsyncContextManager[BuildConn]: ...
    def transfer_conn(self) -> AbstractAsyncContextManager[BuildConn]: ...
    async def open_hold(self) -> HoldConn: ...


class Placed(Named, Protocol):
    """A builder, as far as what happens to its outputs goes."""

    builds_here: bool
    """Whether it builds into the served store (:class:`pynixd.builders.Builder`)."""

    @property
    def queues_builds(self) -> bool: ...


class Builder(Placed, Protocol):
    """What execution reads of a builder (``pynixd/builders.py``)."""

    @property
    def session_only(self) -> bool: ...
    @property
    def no_schedule(self) -> bool: ...
    @property
    def node_wait(self) -> str | None: ...
    @property
    def pool(self) -> str | None: ...
    @property
    def mandatory_features(self) -> frozenset[str]: ...
    @property
    def runs_daemon(self) -> bool: ...
    @property
    def records_its_builds(self) -> bool: ...
    @property
    def places_builds(self) -> bool: ...
    @property
    def cores(self) -> int | None: ...

    @property
    def unreachable_wait(self) -> float: ...
    @property
    def monitor(self) -> Monitor | None: ...
    @property
    def own_pods(self) -> bool: ...

    disk_full_until: float

    def supports_derivation(self, system: str, features: set[str], /) -> bool: ...


class Marks(Protocol):
    """The local store's database, as a build decision marks the paths it uses."""

    def mark_paths(self, paths: Iterable[StorePath | str], kind: MarkKind = "runtime") -> None: ...


class Records(Protocol):
    """Where a build's cost goes, for the next build of the same identity."""

    async def record_build_observation(
        self, identity: DerivationIdentity, observation: BuildObservation
    ) -> int | None: ...


class OutputSigner(Protocol):
    """The instance :class:`Signer`: what signs the outputs pulled from a builder."""

    async def sign_pulled(
        self, out_paths: Iterable[StorePath], /, *, expected: Mapping[str, UnkeyedValidPathInfo | None] | None = None
    ) -> None: ...
    async def sign_built(self, realisations: Iterable[Realisation], drv_path: StorePath, /) -> list[Realisation]: ...


class Roots(Protocol):
    """Temporary roots in a store pynixd builds into itself."""

    async def add(self, path: str | StorePath) -> bool: ...
    async def close(self) -> None: ...


class Engine(Protocol):
    def temp_roots(self) -> Roots: ...


class SandboxTarget(Answers, Protocol):
    """A local store that pynixd's own builder builds into (``docs/design/builder.md``)."""

    @property
    def engine(self) -> Engine: ...


class Sandbox[X: SandboxTarget](Protocol):
    """pynixd's own builder for one local store, *target* (:class:`SandboxBuilder`)."""

    @property
    def target(self) -> X: ...

    async def local_build_settings(
        self, request: BuildDerivationRequest, options: SetOptionsRequest | None, /
    ) -> BuildSettings | NotBuiltHere: ...
    async def build_here(
        self,
        request: BuildDerivationRequest,
        settings: BuildSettings,
        on_log: Callable[[LogMessage], Awaitable[None]],
        verbosity: int,
        service: StoreService | None,
        /,
    ) -> BuildDerivationResponse: ...


class PostBuild(Protocol):
    """Nix's post-build hook of the local store (:class:`PostBuildHook`)."""

    async def after(
        self,
        request: BuildDerivationRequest,
        options: SetOptionsRequest | None,
        out_paths: Iterable[StorePath],
        on_log: Callable[[LogMessage], Awaitable[None]],
        /,
    ) -> str | None: ...
    async def configured(self, options: SetOptionsRequest | None, /) -> bool: ...


class Pods(Named, Protocol):
    """A builder whose every build is a Kubernetes pod of its own (:class:`PodBuilder`)."""

    def pod_for(self, build: QueuedBuild, staged: Staged | None, /) -> AbstractAsyncContextManager[PodAttempt]: ...


class Streams[E](Protocol):
    """:func:`stream_paths_store_to_store`, between the local store and a store that builds, or two that build."""

    def __call__(
        self,
        src: E,
        dst: E,
        paths: Iterable[StorePath],
        cancel_event: anyio.Event | None = None,
        *,
        peer_store_id: str | None = None,
        direction: Literal["in", "out", "through"] | None = None,
        substitute: bool = False,
        admit: Callable[[ValidPathInfo], bool] | None = None,
        times: CopyTimes | None = None,
    ) -> Awaitable[int]: ...


def output_paths(build: QueuedBuild, resp: BuildDerivationResponse) -> StorePathSet:
    """The output paths of a successful build: the static ones and the realised ones."""
    realised = resp.result.realised_outputs() or {}
    ca_paths = {StorePath(str(r.out_path)).with_store_prefix() for r in realised.values() if r.out_path}
    static_paths = {p for p in build.request.derivation.output_paths().values() if p != StorePath("")}
    return static_paths | ca_paths


def _names(realisation: Realisation, path: StorePath) -> bool:
    return realisation.out_path is not None and StorePath(str(realisation.out_path)).with_store_prefix() == path


def unvouched(build: QueuedBuild) -> bool:
    """Whether pynixd does not answer for what *build* made (:func:`~pynixd.system_features.vouched_for`)."""
    return not answers_for(build.request)


def vouched_outputs(build: QueuedBuild, resp: BuildDerivationResponse) -> StorePathSet:
    """The outputs of *build* for which pynixd answers: those that it signs, and gives to a hook and to other stores."""
    return set[StorePath]() if unvouched(build) else output_paths(build, resp) - build.left_unvouched


def signable_entries(build: QueuedBuild, resp: BuildDerivationResponse) -> StorePathSet:
    """The outputs of *build* for which pynixd can sign that this derivation made them.

    The builder may not have built: a substituter of its own can name a floating output. The path of any other output
    follows from the derivation.
    """
    vouched = vouched_outputs(build, resp)
    if resp.result.status == BuildResultStatus.BUILT:
        return vouched
    return vouched & set(build.request.derivation.output_paths().values())


def output_time_attributes(times: OutputTimes) -> dict[str, int | str]:
    """*times* as span attributes; none when the builder sent no times."""
    if times == OutputTimes():
        return {}
    steps = times.model_dump()
    attributes: dict[str, int | str] = {}
    for step, value in steps.items():
        if isinstance(value, dict):
            # A StepUsage: one attribute per counter, because a span attribute holds no mapping.
            attributes |= {f"pynixd.outputs.{step}.{counter}": count for counter, count in value.items()}
        else:
            attributes[f"pynixd.outputs.{step}"] = value
    return attributes


def take_cost(observation: BuildObservation, result: BuildResult) -> None:
    """Put what the builder measured of the build on *observation*."""
    observation.cpu_user_us = result.cpu_user.value if result.cpu_user else None
    observation.cpu_system_us = result.cpu_system.value if result.cpu_system else None
    if (used := result.resources).measured:
        if used.cores > 0:
            observation.cores = used.cores
        if used.oom_kills:
            observation.oom_kills = used.oom_kills
        observation.resource_source = used.source
        observation.peak_memory_bytes = used.peak_memory_bytes
        observation.io_read_bytes = used.io_read_bytes
        observation.io_write_bytes = used.io_write_bytes
        observation.cpu_stall_us = used.cpu_stall.value
        observation.memory_stall_us = used.memory_stall.value
        observation.io_stall_us = used.io_stall.value
        observation.samples = tuple(used.samples)
        if used.host_source:
            observation.host_resource_source = used.host_source
            observation.host_cpu_user_us = used.host_cpu_user_us
            observation.host_cpu_system_us = used.host_cpu_system_us
            observation.host_peak_memory_bytes = used.host_peak_memory_bytes


def note_cost(build: QueuedBuild, resp: BuildDerivationResponse) -> None:
    """Put what the attempt cost on its span, however it ended. One that goes again writes no row for it."""
    if build.observation is not None:
        take_cost(build.observation, resp.result)
        build.trace.observed(build.observation, None)


def note_output_times(build: QueuedBuild, resp: BuildDerivationResponse) -> None:
    """Put each step of the builder's output handling on the attempt, and in the log (nixidae/nixidae#2147).

    The builder's own spans never reach the trace, and these steps can outlast the build itself.
    """
    times = resp.result.resources.output_times
    if attributes := output_time_attributes(times):
        build.trace.annotate(attributes)
        log.info(
            "output_times",
            name=identity_of(build.request.derivation).name,
            build_id=build.build_id,
            **times.model_dump(),
        )


def keeps_build_log(build: QueuedBuild) -> bool:
    """Whether a build on another store leaves its log in the local store: not under ``keep-build-log = false``."""
    overrides = build.options.overrides if build.options is not None else {}
    return overrides.get("keep-build-log") != "false"


def log_file_line(message: LogMessage) -> bytes | None:
    """What one message of a build on a builder adds to the log the local store keeps.

    ``buildWithHook`` (``derivation-building-goal.cc:619``) opens a local ``LogFile`` for a build on a
    builder too. From an ``ssh-ng://`` builder it writes each :attr:`BUILD_LOG_LINE` result with a
    newline, and each :attr:`SET_PHASE` result as the ``@nix`` line stdenv prints
    (``derivation-building-goal.cc:671``). ``build-remote.sh:74`` reads the log back with ``nix log``.
    """
    if not isinstance(message, LogResult):
        return None
    first = message.fields[0].valstr if message.fields else None
    if message.result_type == ResultType.BUILD_LOG_LINE:
        return f"{first or ''}\n".encode(errors="surrogateescape")
    if message.result_type == ResultType.SET_PHASE and first is not None:
        phase = json.dumps({"action": "setPhase", "phase": first}, separators=(",", ":"), ensure_ascii=False)
        return f"@nix {phase}\n".encode(errors="surrogateescape")
    return None


def kept_on_the_builder(build: QueuedBuild, *, kept: bool = True) -> str | None:
    """The hook's warning for a failed build under ``--keep-failed`` (``build-remote.cc:328``), or None.

    Without *kept*, a warning of pynixd's own: :attr:`~pynixd.config.StoreRankingSettings.keep_failed_on_builders`.

    ``build-remote.sh:87`` asserts it.
    """
    if build.options is None or not build.options.keep_failed:
        return None
    if not kept:
        return warning_text("The failed build directory is gone: this pynixd ignores `--keep-failed` on its builders.")
    hint = (
        " You can re-run the command with `--builders ''` to disable remote building for this invocation."
        if build.request.derivation.platform == get_current_system()
        else ""
    )
    return warning_text(f"The failed build directory was kept on the remote builder due to `--keep-failed`.{hint}")


async def _hold(roots: Roots, paths: Iterable[StorePath], store_id: StoreId) -> None:
    """Hold *paths* against the collector of a store pynixd builds into itself. No daemon worker holds them."""
    for path in paths:
        if path == StorePath(""):
            continue
        if not await roots.add(path):
            raise BackendError(f"pynixd: store {store_id} cannot hold '{path}' against its collector")


_BUILDER_RAN: Final = frozenset(
    {
        BuildResultStatus.PERMANENT_FAILURE,
        BuildResultStatus.OUTPUT_REJECTED,
        BuildResultStatus.TRANSIENT_FAILURE,
        BuildResultStatus.TIMED_OUT,
        BuildResultStatus.LOG_LIMIT_EXCEEDED,
        BuildResultStatus.NOT_DETERMINISTIC,
        BuildResultStatus.HASH_MISMATCH,
    }
)
"""The failures that a builder answers after it ran: each one has a start and a stop."""


def with_build_times(resp: BuildDerivationResponse, start: int, stop: int) -> BuildDerivationResponse:
    """*resp* with the times pynixd measured where a builder left Nix's zero.

    NIX-DEFECT (#23): ``Store::buildDerivation`` (``entry-points.cc:85``) runs a ``DerivationTrampolineGoal``,
    whose ``doneSuccess`` (``derivation-trampoline-goal.cc:227``) answers with a new ``BuildResult`` that holds the
    status and the outputs alone. A build that ran answers ``timesBuilt``, ``startTime`` and ``stopTime`` of 0, so
    a client cannot tell how long it took. pynixd fills each field that still holds 0: all three for ``Built``,
    the times for a failure of a builder that ran, as the local daemon's own failed build answers them
    (nixidae/nixidae#1355). A builder that fills one keeps its own value, so pynixd follows Nix again once Nix
    fixes it. Lillecarl/nix#283 merges the stats in the trampoline goal. nixidae/nixidae#1217.
    """
    result = resp.result
    built = result.status == BuildResultStatus.BUILT
    if not built and result.status not in _BUILDER_RAN:
        return resp
    update: dict[str, int] = {}
    if built and not result.times_built:
        update["times_built"] = 1
    if not result.start_time:
        update["start_time"] = start
    if not result.stop_time:
        update["stop_time"] = stop
    if not update:
        return resp
    return resp.model_copy(update={"result": result.model_copy(update=update)})


_ERROR_PREFIX = re.compile(r"\x1b\[31;1merror(?: \[[^\]]*\])?:\x1b\[0m ")
"""What ``showErrorInfo`` writes before an error's message (``error.cc:223``, ``:262``)."""


def without_error_prefix(resp: BuildDerivationResponse) -> BuildDerivationResponse:
    """*resp* with the ``error: `` prefix taken off the front of its ``errorMsg``.

    NIX-DEFECT (#23): ``Store::buildDerivation`` (``entry-points.cc:95``) answers an ``Error`` that escapes the goal
    with ``.msg = e.msg()``, the whole formatted text, prefix and all, where ``message()`` (``error.hh:164``) is the
    message alone. The client adds its own prefix, so it prints ``error: error: ...``; Nix's own remote builds
    embed the doubled text the same way. pynixd removes the leading prefix from a daemon's answer and from its
    own builder's, which copies ``e.msg()``, so the client prints one, as the daemon alone prints it. A client that
    sends ``BuildDerivation`` to pynixd gets the message without the prefix too. Lillecarl/nix#409.
    nixidae/nixidae#1204.
    """
    message = resp.result.error_msg
    prefix = _ERROR_PREFIX.match(message)
    if prefix is None:
        return resp
    return resp.model_copy(update={"result": resp.result.model_copy(update={"error_msg": message[prefix.end() :]})})


def marked_raised(resp: BuildDerivationResponse) -> BuildDerivationResponse:
    """*resp* as :attr:`RAISED` when the builder's Nix answers ``MiscFailure`` with a message.

    A builder answers so for an ``Error`` that escaped its worker (``entry-points.cc:85``): the provenance tag check
    (``provenance.cc:12``) is one. ``nix-daemon`` lets that ``Error`` end a ``BuildPathsWithResults``, and the client
    prints it. ``BuildPathsWithResultsGoal`` ends the request with the message. Only a builder's answer is marked:
    pynixd's own ``MiscFailure`` results stay results. nixidae/nixidae#1277.

    NIX-DEFECT (#23): Determinate's ``isCancelled`` (``build-result.hh:218``) counts every ``MiscFailure`` as
    cancelled, and ``throwBuildErrors`` (``installables.cc:491``) prints ``(cancelled)`` with no text. A result
    would reach a Determinate client as no reason at all; the error reaches every client. Lillecarl/nix#421.
    """
    result = resp.result
    if result.status != BuildResultStatus.MISC_FAILURE or not result.error_msg:
        return resp
    return resp.model_copy(update={"result": result.model_copy(update={"status": BuildResultStatus.RAISED})})


def builder_options(
    options: SetOptionsRequest | None, builds_here: bool, cores_cap: int | None = None, *, keep_failed: bool = True
) -> SetOptionsRequest | None:
    """The client's options, with ``max-jobs = 1`` for a builder, as the hook sends them (``build-remote.cc:97``).

    The client's ``--max-jobs 0`` means "not here"; forwarded, it makes the builder refuse the build. A builder
    that *builds_here* gets the client's own value: for it "here" is where the client asked. *cores_cap*
    bounds ``cores`` after an OOM kill; without client options it sends Nix's client defaults with that cap.
    Without *keep_failed* a builder hears nothing of ``--keep-failed``.
    """
    if cores_cap is not None:
        base = options or _client_defaults()
        cores = cores_cap if base.build_cores == 0 else min(base.build_cores, cores_cap)
        options = base.model_copy(update={"build_cores": cores})
    if options is None or builds_here:
        return options
    update: dict[str, object] = {"max_build_jobs": 1}
    if not keep_failed:
        # The overrides apply over the fixed field.
        overrides = {name: value for name, value in options.overrides.items() if name != "keep-failed"}
        update |= {"keep_failed": 0, "overrides": overrides}
    return options.model_copy(update=update)


def _client_defaults() -> SetOptionsRequest:
    """What a Nix client with no settings sends (``RemoteStore::setOptions``, ``remote-store.cc:115``)."""
    return SetOptionsRequest(
        keep_failed=0,
        keep_going=0,
        try_fallback=0,
        verbosity=Verbosity.ERROR,
        max_build_jobs=1,
        max_silent_time=TimeSpan(0),
        obsolete_use_build_hook=1,
        build_verbosity=Verbosity.ERROR,
        obsolete_log_type=0,
        obsolete_print_build_trace=0,
        build_cores=0,
        use_substitutes=1,
    )


KILLED_MARKERS: Final = (
    "failed due to signal 9 (Killed)",
    "Killed signal terminated program",
    "Error 137",
    "(signal: 9, SIGKILL: kill)",
    "pynixd-krun exited with 137",
)
"""What a build's error says when SIGKILL ended one of its processes, which the OOM killer sends. The builder
itself (``statusToString``, ``processes.cc:387``); more often a compiler under it, and the builder then exits 2 and Nix
says only that: gcc's driver, make's ``Error 137`` (128 + 9), cargo's rustc; a build VM's monitor. Nix puts the log's tail in the error."""

BUILDER_FAILED: Final = frozenset({int(BuildResultStatus.PERMANENT_FAILURE), int(BuildResultStatus.TRANSIENT_FAILURE)})
"""The statuses of a builder that exited badly (``derivation-builder.cc:242-250``), not a timeout or a refusal."""


def fewer_cores_on_a_daemon(resp: BuildDerivationResponse, ran_with: int | None) -> int | None:
    """Half the cores of a build that its builder lost to SIGKILL, or ``None`` when that cannot help.

    A pynixd builder with a build cgroup counts the OOM kills (``resources.source`` is ``cgroup``) and builds again
    with fewer cores itself (:meth:`SandboxBuilder.build_here`). A Nix daemon, or a pynixd builder without a cgroup, counts
    none, so pynixd reads SIGKILL in the error as the OOM killer here and queues the build again. Something else may
    have sent it; halving bounds the cost to one attempt per halving. ``NIX_BUILD_CORES`` is not part of the
    derivation's hash, so each attempt builds the same outputs. A builder that reported its cores wins over
    *ran_with*, which is unknown when neither the client nor the store said.
    """
    result = resp.result
    used = result.resources
    if result_succeeded(result) or result.status not in BUILDER_FAILED:
        return None
    if used.measured and used.source == UsageSource.CGROUP:
        return None
    cores = used.cores if used.measured and used.cores > 0 else ran_with
    if cores is None or cores <= 1:
        return None
    message = str(result.error_msg)
    return cores // 2 if any(marker in message for marker in KILLED_MARKERS) else None


def held_at_kill(used: BuildResources) -> int:
    """The most memory that a killed build held, by any of its counts."""
    return max(used.killed_peak_bytes, used.host_peak_memory_bytes, used.peak_memory_bytes)


def killed_for_memory(resp: BuildDerivationResponse) -> bool:
    """Whether the OOM killer ended the build at a limit that others share (``sandbox_builder.out_of_room``)."""
    return (
        resp.result.status == BuildResultStatus.TRANSIENT_FAILURE
        and resp.result.resources.oom_kills > 0
        and any(marker in str(resp.result.error_msg) for marker in KILLED_MARKERS)
    )


def outgrew(resp: BuildDerivationResponse, monitor: Monitor | None, most_memory: int | None = None) -> bool:
    """Whether the killed build needs a larger machine: twice what it held, and no more than *most_memory*, its own limit,
    is more than this one ever had for builds.

    So a build that eats memory without end leaves at once, and one that other work squeezed waits for its room.
    """
    return (
        monitor is not None and most_growth(held_at_kill(resp.result.resources), most_memory) > monitor.most_room_bytes
    )


def capped(settings: BuildSettings, cores_cap: int | None) -> BuildSettings:
    """*settings* with at most *cores_cap* cores."""
    if cores_cap is None or settings.build_cores <= cores_cap:
        return settings
    return dataclasses.replace(settings, build_cores=cores_cap)


def ran_with(build: QueuedBuild, store: Talks) -> int | None:
    """The cores the last attempt of *build* had on *store*: the smaller of the cap and the client's :attr:`cores`, as
    :func:`builder_options` sends them, or the store's own."""
    asked = build.options.build_cores if build.options is not None else 0
    return min((cores for cores in (build.cores_cap, asked) if cores), default=store.cores)


def build_decision_seeds(drv_path: str, input_srcs: Iterable[str]) -> set[str]:
    """The seed set a build decision records, as build-kind.

    The derivation plus the inputs its request names: no derivation file
    is read, because the wire request already carries every input path.
    Deeper layers resolve through the store's own references at flush --
    if they needed building, their own decisions record them in turn.
    Issue #65.
    """
    return {drv_path, *input_srcs}


async def say_where_it_builds(build: QueuedBuild, store: Placed) -> None:
    """Name the derivation and the backend, but only when the backend is not the local one.

    Nix writes ``building '<drv>'...`` for a local build, and ``building
    '<drv>' on '<machine>'...`` for a remote one. The location is news only
    in the second case, and the backend daemon writes the first line
    itself, which pynixd forwards to the client.

    pynixd wrote ``pynixd: starting build on local at <timestamp>`` for every
    build, and two faults came from that. The extra line broke
    ``main:cli-characterisation``, which compares the output of a command
    against a recorded ``.exp`` file. The timestamp also made the output
    different on each run, so no two recordings of one build could agree.

    The name alone, not Nix's whole path: the backend's own line has the path,
    and the two lines stay apart.
    """
    if store.builds_here:
        return
    await build.post_log_and_fanout(LogNext(text=f"pynixd: building {build.description} on {store.store_id}\n"))


async def add_temp_roots(conn: BuildConn, paths: StorePathSet) -> None:
    """Root *paths* on *conn*'s daemon for the connection's life. The pool closes *conn* when it comes back."""
    if not paths:
        return
    conn.holds_roots = True
    if FEATURE_ADD_TEMP_ROOTS in conn.standard_features:
        await conn.call(AddTempRootsRequest(paths=paths), raise_on_error=True)
        return
    for path in sorted(paths, key=str):
        await conn.call(AddTempRootRequest(path=path), raise_on_error=True)


@dataclasses.dataclass(slots=True)
class RemoteOutcome:
    """What a build on a builder answered, the log the local store keeps, and why its pull failed, if it did."""

    response: BuildDerivationResponse
    log_file: bytes | None
    pull_error: Exception | None = None
    deferred: bool = False
    """The outputs stayed on the builder: :attr:`QueuedBuild.held_outputs`."""


class Executor[S: Builder, T: Talks, L: Answers, H: SandboxTarget]:
    """Runs a build on the builder the placer chose, and moves it on when the machine fails.

    *S* is a builder, *T* the store a builder talks to (*talks*), *L* the
    local store, and *H* a local store that pynixd's own builder builds
    into. *sandbox* gives a builder's sandbox: the local store's, or that of
    another local store that runs no daemon. A builder with a sandbox builds
    there or fails the build, never on a daemon. *post_build_hook* is the local
    store's, which runs after a build elsewhere.
    """

    def __init__(
        self,
        *,
        queue: BuildQueue,
        local: L,
        local_builder: S | None,
        talks: Callable[[S], T],
        post_build_hook: PostBuild | None,
        sandbox: Callable[[S], Sandbox[H] | None],
        pods: Callable[[S], Pods | None],
        stores: Callable[[], Mapping[StoreId, S]],
        settings: StoreRankingSettings,
        trigger: Callable[[], None],
        stream: Streams[T | L | H],
        remote: RemoteBuild[T, L],
        marks: Callable[[], Marks | None],
        records: Callable[[], Records | None],
        signer: Callable[[], OutputSigner | None],
        add_build_log: Callable[[str, bytes], Awaitable[object]],
        output_locations: MutableMapping[str, StoreId],
        ca_derivations: Callable[[], bool] = lambda: False,
        builder_may_come: Callable[[QueuedBuild, set[str]], bool] = lambda _build, _features: False,
        stager: Stager | None = None,
        unvouched_paths: UnvouchedPaths | None = None,
    ) -> None:
        self.queue = queue
        self.local = local
        self.local_id = local.store_id
        self.local_builder = local_builder
        """The builder that builds into the local store, or ``None``; *local* answers its reads."""
        self._talks = talks
        self.post_build_hook = post_build_hook
        self._sandbox = sandbox
        self._pods = pods
        """The pods a builder builds in, or ``None`` for a builder that is one machine."""
        self._stores = stores
        self.settings = settings
        self.trigger = trigger
        self.stream = stream
        self.remote = remote
        """The sequence of a build on a builder that speaks the daemon protocol."""
        self._marks = marks
        self._records = records
        """The instance's records (:class:`InstanceState`), or ``None`` when the instance keeps none."""
        self._signer = signer
        """The instance :class:`Signer`, or ``None`` when the instance signs nothing."""
        self._add_build_log = add_build_log
        self.output_locations = output_locations
        self._unvouched_paths = unvouched_paths
        """Records the outputs that pynixd does not answer for, where the cold tier reads it."""
        self.ca_derivations = ca_derivations
        """Whether the local store keeps a build trace: ``ca-derivations`` is on."""
        self.builder_may_come = builder_may_come
        """Whether a builder that is not registered yet may still take a build: :meth:`Placer.builder_may_come`."""
        self.stager = stager if stager is not None else Stager(local, None, None)
        """Imports a build's deferred inputs where its run needs them; by default it imports nothing."""

    async def run(self, build: QueuedBuild, store: S) -> None:
        """Run *build* on *store*: its inputs there, the build, and its outputs back.

        Phases:

        1. ``prepare_build``: strip features, hold and send the inputs
        2. :meth:`_execute`: call the builder over its build connection
        3. the pull of the outputs, then :meth:`keep_outputs`: record stats, sign, say where the outputs came from
        """
        build.assigned_store_id = store.store_id
        # The decision is the use-event for the closure: queue the
        # derivation plus the inputs its request names as build seeds.
        # Synchronous queueing only -- `PathUse` expands and writes on
        # its own schedule -- so recording never slows the build start.
        # Issue #65.
        marks = self._marks()
        if marks is not None:
            marks.mark_paths(
                build_decision_seeds(
                    str(build.request.drv_path),
                    (str(p) for p in build.request.derivation.input_srcs),
                ),
                kind="build",
            )
        build_resp: BuildDerivationResponse | None = None
        completed = False
        try:
            # Before the build: the cold tier uploads a path as soon as it is valid.
            await self._note_who_answers(build)
            async with self.stager.staging(str(build.request.drv_path), build.absent_inputs) as staged:
                if (pods := self._pods(store)) is not None:
                    build_resp, completed = await self.build_in_pod(build, pods, store, staged)
                    if build_resp is not None and not completed:
                        await self.queue.complete(build.build_id, build_resp)
                        self.trigger()
                    return
                if (sandbox := self._sandbox(store)) is not None:
                    settings = await sandbox.local_build_settings(build.request, build.options)
                    if isinstance(settings, NotBuiltHere):
                        refusal = settings.refusal(str(build.request.drv_path), store.store_id)
                        await self._fail_unbuildable(build, refusal)
                    else:
                        # A build here reads its inputs from the local store: every deferred one comes in first.
                        await staged.into_local(StorePath(str(p)) for p in build.request.derivation.input_srcs)
                        await self.build_in_sandbox_holding(build, store, sandbox, capped(settings, build.cores_cap))
                    return
                build_resp, completed = await self._build_remote(
                    build,
                    self._talks(store),
                    store,
                    confined=unvouched(build) or bool(build.left_unvouched),
                    staged=staged,
                )

        except Exception as e:
            # Decided by the leaves: a task group on the way wraps a
            # BackendError in a group, which no `except BackendError` matches.
            # A dropped connection is the builder's fault as well: a keepalive
            # that closes a silent peer raises here. nixidae/nixidae#1063.
            if unavailable := [leaf for leaf in leaves(e) if isinstance(leaf, InputsUnavailable)]:
                await self._fail_unavailable(build, unavailable)
                return
            reason = error_text(e)
            retryable = (BackendError, InfrastructureError, EOFError, OSError, *ssh_errors())
            if all(isinstance(leaf, StoreUnreachable) for leaf in leaves(e)):
                await self._wait_for_store(build, store, reason)
            elif all(isinstance(leaf, retryable) for leaf in leaves(e)):
                log.warning("build_failed_retryable", build_id=build.build_id, error=reason)
                if not any(isinstance(leaf, BuildLost) for leaf in leaves(e)):
                    # The disk that a pull of found outputs filled is the one here.
                    self.note_disk_full(store, reason)
                await build.post_log_and_fanout(
                    LogNext(text=f"pynixd: {build.description} failed on {store.store_id}, retrying: {reason}\n")
                )
                gone = any(isinstance(leaf, (BuilderGone, StoreRefuses)) for leaf in leaves(e))
                build.reset_for_retry(store.store_id, reason, elsewhere=gone)
                if any(isinstance(leaf, StoreRefuses) for leaf in leaves(e)):
                    build.refused_by.add(store.store_id)
            else:
                log.exception("build_crashed", build_id=build.build_id)
                await build.post_log_and_fanout(LogNext(text=f"pynixd: internal error, failing build: {reason}\n"))
                await self.queue.fail(build.build_id, f"pynixd internal error: {reason}")
            self.trigger()

        if build_resp is not None and not completed:
            await self.queue.complete(build.build_id, build_resp)
            self.trigger()

    async def _fail_unavailable(self, build: QueuedBuild, unavailable: list[InputsUnavailable]) -> None:
        """Fail *build* for deferred inputs no import gave, with the words Nix gives a failed substitute.

        Not retryable: another store would stage the same path. A client with ``--fallback`` never deferred, and a
        new request probes again, so an input that went away builds there (``docs/design/deferred-inputs.md``). An input
        that a builder held is built again by the goals of this request (:attr:`QueuedBuild.lost_inputs`).
        """
        paths = {path for leaf in unavailable for path in leaf.paths}
        # Before the answer, which wakes the goals that read it.
        build.lost_inputs = frozenset(
            path for path in paths if (known := build.absent_inputs.get(path)) is not None and known.held_by is not None
        )
        log.warning(
            "build_inputs_unavailable",
            build_id=build.build_id,
            paths=sorted(map(str, paths)),
            held=len(build.lost_inputs),
        )
        await build.post_log_and_fanout(LogNext(text=f"pynixd: {unavailable[0]}\n"))
        await self.queue.fail(build.build_id, str(unavailable[0]), BuildResultStatus.TRANSIENT_FAILURE)
        self.trigger()

    async def _wait_for_store(self, build: QueuedBuild, store: S, reason: str) -> None:
        """*build* found no way to connect to *store*: queue it again, and fail the store for it after
        :attr:`~pynixd.config.StoreSpecBase.unreachable_wait` seconds of that. nixidae/nixidae#1901."""
        waited = build.wait_for_unreachable(store.store_id, reason, store.unreachable_wait)
        if waited is None:
            log.warning("build_gave_up_on_store", build_id=build.build_id, store_id=store.store_id, error=reason)
            text = (
                f"pynixd: {store.store_id} was unreachable for {store.unreachable_wait:.0f} s"
                f" for {build.description}: {reason}\n"
            )
        else:
            log.warning("build_waits_for_store", build_id=build.build_id, store_id=store.store_id, error=reason)
            text = (
                f"pynixd: cannot reach {store.store_id} for {build.description}, waiting for it"
                f" ({waited:.0f} of {store.unreachable_wait:.0f} s): {reason}\n"
            )
        await build.post_log_and_fanout(LogNext(text=text))

    async def _note_who_answers(self, build: QueuedBuild) -> None:
        """Record the outputs that *build* will make as unvouched, or find those that an older build left so."""
        build.left_unvouched = frozenset()
        rows = self._unvouched_paths
        if rows is None:
            return
        if unvouched(build):
            await rows.add_what_it_makes(build.request, self.local)
        else:
            build.left_unvouched = frozenset(await rows.among(named_outputs(build.request)))

    async def _to_make_again(self, build: QueuedBuild, target: Reads) -> set[StorePath]:
        """The outputs in :attr:`QueuedBuild.left_unvouched` that *build* on *target* has to make: neither this store nor
        *target* has them. A builder that has one keeps it, and nothing in its answer says so."""
        gone = set(build.left_unvouched)
        for store in (self.local, target):
            if gone:
                gone -= await store.query_valid_paths(gone)
        return gone

    async def _made_again(self, build: QueuedBuild, resp: BuildDerivationResponse, again: set[StorePath]) -> None:
        """pynixd answers for the outputs *again*, which *build* made. After they are here and not before: a build that
        fails can go to a builder that has the old ones."""
        if again and self._unvouched_paths is not None and resp.result.status == BuildResultStatus.BUILT:
            await self._unvouched_paths.forget(again)
            build.left_unvouched -= again

    async def _build_remote(
        self,
        build: QueuedBuild,
        target: T,
        charged: S,
        check: Callable[[BuildDerivationResponse], Awaitable[BuildDerivationResponse]] | None = None,
        *,
        confined: bool = False,
        before_complete: Callable[[], Awaitable[None]] | None = None,
        staged: Staged | None = None,
    ) -> tuple[BuildDerivationResponse | None, bool]:
        """Build *build* on *target* over the daemon protocol, then decide what its answer means.

        *staged* holds the build's deferred inputs, for :meth:`RemoteBuild.build`.

        *charged* is the store a failure counts against and the build is said to run on: *target* itself, or the
        builder whose pod *target* is. *check* reads the response before anything is held or pulled.
        *confined*: *target* is a build pod or builds outside the sandbox, and the pull takes from it only what a pod's
        grant lets it add (``build_grant.admitted``): a path they refer to that the local store lacks and that is no output and not
        content-addressed fails the pull. *before_complete* runs once the outputs are in, while the client's log still takes lines.
        Answers the response that is still to complete, and whether it completed here.
        """
        options = builder_options(
            build.options, charged.builds_here, build.cores_cap, keep_failed=self.settings.keep_failed_on_builders
        )
        may_defer = await self._may_defer(build, charged, confined=confined)
        again = await self._to_make_again(build, target)
        outcome = await self.remote.build(
            build,
            target,
            charged,
            options,
            check,
            confined=confined,
            staged=staged,
            may_defer=may_defer,
        )
        resp = outcome.response
        note_output_times(build, resp)
        note_cost(build, resp)
        await self._record_kill(build, resp)
        succeeded = result_succeeded(resp.result)
        if not succeeded:
            if (cores := fewer_cores_on_a_daemon(resp, ran_with(build, target))) is not None:
                await self.retry_with_fewer_cores(build, charged, resp, cores)
                return None, False
            if await self._queued_again(build, charged, resp):
                return None, False
        if not charged.builds_here:
            await self.keep_log(build, outcome.log_file)
            if not succeeded and (warning := kept_on_the_builder(build, kept=self.settings.keep_failed_on_builders)):
                await build.post_log_and_fanout(LogNext(text=warning))
        if not succeeded:
            return resp, False
        if outcome.deferred:
            # Nothing came here: nothing to sign, no location, no local hook. The builder ran its own hook.
            await self._record_observation(build, resp)
            await self.queue.complete(build.build_id, resp)
            self.trigger()
            return resp, True
        # The outputs first, and the completion after. It ran the other way
        # round and logged a collection failure on the server, so a client
        # held a successful BuildResult and then asked the local store for a
        # path that is not there. The error it got named the missing path,
        # never the copy that failed. Issue #12.
        try:
            if outcome.pull_error is None:
                await self._made_again(build, resp, again)
            await self.keep_outputs(build, resp, charged=charged, source=target.store_id, pull_error=outcome.pull_error)
        except Exception as e:
            log.exception("output_pull_failed", build_id=build.build_id, store_id=charged.store_id)
            reason = f"built on {charged.store_id}, but pynixd could not collect the outputs: {e}"
            await build.post_log_and_fanout(LogNext(text=f"pynixd: {reason}\n"))
            await self.queue.fail(build.build_id, reason)
            self.trigger()
            return None, False
        resp = await self.post_build_hook_here(build, charged, resp)
        await self.record_the_build_trace(build, resp, ours=not charged.session_only)
        if before_complete is not None:
            await before_complete()
        await self.queue.complete(build.build_id, resp)
        self.trigger()
        return resp, True

    async def _may_defer(self, build: QueuedBuild, charged: S, *, confined: bool) -> bool:
        """Whether a run of *build* on *charged* may leave its outputs there (``docs/design/deferred-outputs.md``).

        Not a confined one's: a build pod ends with the build, and the pull of a held output does not check what an
        unsandboxed build refers to, and signs it. Not a client's own builder's, which pynixd signs nothing
        from; not when the local store's post-build hook runs for the client, as it must for each built output.
        A build a goal wants here asks nothing more: :attr:`QueuedBuild.wants_here` only turns true later.
        """
        if build.wants_here or confined or charged.builds_here or charged.session_only:
            return False
        return self.post_build_hook is None or not await self.post_build_hook.configured(build.options)

    async def _fail_unbuildable(self, build: QueuedBuild, message: str) -> None:
        log.info("build_unbuildable", build_id=build.build_id, error=message)
        await build.post_log_and_fanout(LogNext(text=f"{message}\n"))
        await self.queue.fail(build.build_id, message, BuildResultStatus.INPUT_REJECTED)
        self.trigger()

    async def build_in_sandbox_holding(
        self, build: QueuedBuild, store: S, sandbox: Sandbox[H], settings: BuildSettings
    ) -> None:
        """:meth:`build_in_sandbox` under temporary roots on the sandbox's target, closed when it ends.

        Into the local store the roots hold the derivation and its outputs. Into another local store they hold
        the input closure that ``send_inputs`` sends first, and then the outputs until the pull ends.
        """
        roots = sandbox.target.engine.temp_roots()
        try:
            if store is self.local_builder:
                # `derivation-building-goal.cc:44`, `derivation-goal.cc:67`: the derivation and its outputs.
                # The collector matches hash parts, so the `.lock` and `.drv.chroot` beside them stay too.
                await _hold(
                    roots,
                    [build.request.drv_path, *build.request.derivation.output_paths().values()],
                    sandbox.target.store_id,
                )
                await self.build_in_sandbox(build, store, sandbox, settings)
            else:
                with build.trace.phase(Phase.INPUTS):
                    await self.send_inputs(build, sandbox.target, roots)
                await self.build_in_sandbox(build, store, sandbox, settings, roots)
        finally:
            with anyio.CancelScope(shield=True), anyio.move_on_after(ROOTS_CLOSE_SECONDS):
                await roots.close()

    async def build_in_sandbox(
        self,
        build: QueuedBuild,
        store: S,
        sandbox: Sandbox[H],
        settings: BuildSettings,
        roots: Roots | None = None,
    ) -> None:
        """pynixd's own *sandbox* builds it into its target (``docs/design/builder.md``).

        Into the local store, nothing is pulled and no worker of the daemon
        holds a root. Into another local store, which has no daemon, *roots*
        hold the outputs there, and they are pulled as from a builder. Each
        log message goes to the build's log as it arrives.
        """
        observation = build.observation = BuildObservation(
            store_id=str(store.store_id), status=-1, queued_ms=ms_since(build.enqueued_at), cores=settings.build_cores
        )
        await say_where_it_builds(build, store)
        build.started_at = build.last_output_at = time.monotonic()
        if build.wait_time is not None:
            metrics.QUEUE_WAIT_DURATION.observe(build.wait_time)

        # The local builder writes its log into the local store itself. Into another store it writes the log there,
        # and the local store keeps its own copy, as from any builder (`keep_log`).
        log_file = bytearray() if store is not self.local_builder and keeps_build_log(build) else None

        async def keep(message: LogMessage) -> None:
            build.last_output_at = time.monotonic()
            if log_file is not None and (line := log_file_line(message)) is not None:
                log_file.extend(line)
            await build.post_log(message)

        verbosity = build.options.verbosity if build.options is not None else Verbosity.INFO
        again = await self._to_make_again(build, sandbox.target)
        try:
            with build.trace.phase(Phase.BUILD):
                resp = without_error_prefix(
                    await sandbox.build_here(build.request, settings, keep, verbosity, build.service)
                )
        except Exception as e:
            # pynixd's own builder raised: a bug, or this machine (a full disk). Either way not a
            # lost connection, so the same store gets no second try; another store may.
            log.exception("local_build_crashed", build_id=build.build_id)
            resp = BuildDerivationResponse(result=failure(f"pynixd's sandbox failed: {error_text(e)}"))
        observation.build_ms = ms_since(build.started_at)
        note_output_times(build, resp)
        note_cost(build, resp)
        await self._record_kill(build, resp)
        if result_succeeded(resp.result) and roots is not None:
            try:
                # Until the pull ends, as `_hold_outputs` holds them on a builder.
                await _hold(roots, output_paths(build, resp), sandbox.target.store_id)
                with build.trace.phase(Phase.OUTPUTS):
                    await self.stream(
                        sandbox.target,
                        self.local,
                        output_paths(build, resp),
                        peer_store_id=store.store_id,
                        direction="in",
                    )
            except Exception as e:
                log.exception("output_pull_failed", build_id=build.build_id, store_id=store.store_id)
                reason = f"built on {store.store_id}, but pynixd could not collect the outputs: {e}"
                await build.post_log_and_fanout(LogNext(text=f"pynixd: {reason}\n"))
                await self.queue.fail(build.build_id, reason)
                self.trigger()
                return
        await self._made_again(build, resp, again)
        resp = await self.post_build_hook_here(build, store, resp)
        if result_succeeded(resp.result):
            await self._record_observation(build, resp)
            for path in output_paths(build, resp):
                self.output_locations[str(path)] = store.store_id
            # Into the local store itself, the sandbox signed what it built.
            ours = store is not self.local_builder and not store.session_only
            await self.record_the_build_trace(build, resp, ours=ours)
        elif await self._queued_again(build, store, resp):
            return
        if store is not self.local_builder:
            await self.keep_log(build, None if log_file is None else bytes(log_file))
            if not result_succeeded(resp.result) and (
                warning := kept_on_the_builder(build, kept=self.settings.keep_failed_on_builders)
            ):
                await build.post_log_and_fanout(LogNext(text=warning))
        await self.queue.complete(build.build_id, resp)
        self.trigger()

    async def build_in_pod(
        self, build: QueuedBuild, store: Pods, charged: S, staged: Staged | None = None
    ) -> tuple[BuildDerivationResponse | None, bool]:
        """A pod of its own builds it, as a reverse builder that takes this build alone (:meth:`PodBuilder.pod_for`).

        The build takes the path of any remote build (:meth:`_build_remote`) inside the attempt, charged to
        *charged*, so it completes before the pod is deleted. A pod that Kubernetes takes for another goes back
        to the queue, with no failure counted. *staged* holds the build's deferred inputs.
        """
        attempt: PodAttempt | None = None
        try:
            async with store.pod_for(build, staged) as attempt:
                times = attempt.times
                pod = attempt

                async def check(resp: BuildDerivationResponse) -> BuildDerivationResponse:
                    resp = checked_result(build.request, resp)
                    if not result_succeeded(resp.result):
                        await pod.raise_if_out_of_memory()
                    return resp

                async def report_times() -> None:
                    times.ended = time.monotonic()
                    await build.post_log_and_fanout(LogNext(text=seconds_line(CENTRAL_SECONDS, times.parts()) + "\n"))

                result = await self._build_remote(
                    build,
                    cast("T", attempt.store),
                    charged,
                    check=check,
                    confined=True,
                    before_complete=report_times,
                    staged=staged,
                )
        except NoNodeNow as e:
            # The node went after the placement. The next pass reads the same nodes, so the build waits there.
            log.info("build_pod_without_a_node", build_id=build.build_id, error=error_text(e))
            build.reset_for_disruption()
            self.trigger()
            return None, False
        except PodUnplaced:
            build.pod_unplaced = True
            raise
        except PodOutOfMemory as e:
            await self._after_out_of_memory(build, e)
            return None, False
        except PodDisrupted as e:
            # What a Job's `podFailurePolicy` calls Ignore: a low-priority pod gives way, and no store failed.
            log.info("build_pod_disrupted", build_id=build.build_id, error=error_text(e))
            await build.post_log_and_fanout(
                LogNext(text=f"pynixd: build pod disrupted: {error_text(e)}; queued again\n")
            )
            build.reset_for_disruption()
            self.trigger()
            return None, False
        build.trace.annotate(attempt.times.attributes())
        observation = build.observation
        log.info(
            "build_pod_done",
            build_id=build.build_id,
            pod=attempt.name,
            inputs_bytes=observation.inputs_bytes if observation is not None else None,
            fixed_seconds=attempt.times.fixed(),
            **{str(part): seconds for part, seconds in attempt.times.parts().items()},
        )
        return result

    async def _after_out_of_memory(self, build: QueuedBuild, killed: PodOutOfMemory) -> None:
        """Queue the build again for a larger pod, or fail it: at the largest one, or when no node took a larger one."""
        build.was_killed_at(killed.limit_bytes)
        largest = killed.most_bytes is not None and killed.limit_bytes >= killed.most_bytes
        log.warning(
            "build_pod_out_of_memory",
            build_id=build.build_id,
            limit_bytes=killed.limit_bytes,
            largest=largest,
            unplaced=build.pod_unplaced,
        )
        if largest or build.pod_unplaced:
            why = "the largest pod that it may have" if largest else "and no node has room for a larger pod"
            message = f"pynixd: {killed}, {why}"
            await build.post_log_and_fanout(LogNext(text=f"{message}\n"))
            await self.queue.fail(build.build_id, message, BuildResultStatus.TRANSIENT_FAILURE)
        else:
            await build.post_log_and_fanout(LogNext(text=f"pynixd: {killed}; building again in a larger pod\n"))
            build.reset_for_disruption()
        self.trigger()

    async def send_inputs(self, build: QueuedBuild, to: H, roots: Roots) -> None:
        """Copy the input closure that *to* lacks, before pynixd builds into it.

        *roots* hold the whole closure on *to* first, as :meth:`hold_inputs_on` does
        on a builder. No substitution, unlike a push to a builder
        (nixidae/nixidae#1074): the local store holds every input, and both
        stores share this machine's disk.
        """
        inputs = {StorePath(path=str(p)) for p in build.request.derivation.input_srcs}
        closure = await self.local.query_closure_with_info(inputs)
        await _hold(roots, inputs | {info.path for info in closure}, to.store_id)
        sent = await self.stream(self.local, to, inputs, peer_store_id=to.store_id, direction="out")
        log.debug("build_inputs_sent", build_id=build.build_id, store_id=to.store_id, bytes=sent)

    async def post_build_hook_here(
        self, build: QueuedBuild, store: S, resp: BuildDerivationResponse
    ) -> BuildDerivationResponse:
        """*resp*, failed when the local post-build hook fails after a build on a builder.

        ``buildWithHook`` runs the hook locally once the outputs are valid (``derivation-building-goal.cc:765``),
        and the builder runs its own as well. ``build-remote-input-addressed.sh:35`` counts both. The local
        goal never sees the builder's status, so an :attr:`ALREADY_VALID` answer runs the hook too.

        NIX-DEVIATION (#27): Nix runs the hook after any build. A hook is how outputs are signed and pushed, and pynixd
        does not answer for a build outside the sandbox on a pool's machine (:func:`unvouched`).
        """
        if store.builds_here or self.post_build_hook is None or not result_succeeded(resp.result):
            return resp
        vouched = vouched_outputs(build, resp)
        # An answer can name no output, and Nix runs the hook all the same.
        if not vouched and (unvouched(build) or build.left_unvouched):
            return resp
        failed = await self.post_build_hook.after(build.request, build.options, vouched, build.post_log_and_fanout)
        if failed is None:
            return resp
        return resp.model_copy(update={"result": failure(failed)})

    async def keep_log(self, build: QueuedBuild, text: bytes | None) -> None:
        """Write the log of a build on a builder to the local store, as Nix's build hook does; ``None`` writes none."""
        if text is None:
            return
        try:
            # The base name, as `AddBuildLog` carries it (`daemon.cc:1013`).
            await self._add_build_log(StorePath(build.request.drv_path).name, text)
        except Exception:
            # `LogFile` failing ends Nix's goal; pynixd keeps the build, which has its outputs.
            log.warning("build_log_not_kept", build_id=build.build_id, exc_info=True)

    async def record_the_build_trace(self, build: QueuedBuild, resp: BuildDerivationResponse, *, ours: bool) -> None:
        """Register each output of the derivation it built in the local store, wherever it built.

        ``DerivationBuildingGoal::checkPathValidity`` (``derivation-building-goal.cc:1329``) does this after every
        build, a remote one included. A Nix 2.35 client resolves a derivation with content-addressed inputs itself
        and asks for the realisation of the resolved one (``resolveDerivation``, ``outputs-query.cc``). The store that
        built it held that realisation, and the local store did not: "cannot operate on output 'out' of the unbuilt
        derivation". nixidae/nixidae#1719.

        The builder's signatures stay behind: it signed under its own key shape, which may not be this store's. pynixd
        signs with its own keys what it answers for (:func:`signable_entries`) when *ours* says that the builder is its
        own and not a client's. No check of signatures, as in Nix: this pynixd had it built.

        The outputs are here, so no fault of the record costs the build: the client then lacks the record and not the work.
        """
        try:
            await self._record_the_build_trace(build, resp, signable_entries(build, resp) if ours else set())
        except Exception:
            log.warning("build_trace_not_recorded", build_id=build.build_id, exc_info=True)

    async def _record_the_build_trace(
        self, build: QueuedBuild, resp: BuildDerivationResponse, signable: StorePathSet
    ) -> None:
        derivation = build.request.derivation
        if not result_succeeded(resp.result) or derivation.has_impure or not self.ca_derivations():
            return
        paths = derivation.output_paths()
        for name, realisation in resp.result.realised_outputs().items():
            if realisation.out_path:
                paths[name] = StorePath(str(realisation.out_path)).with_store_prefix()
        paths = {name: path for name, path in paths.items() if path}
        valid = await self.local.query_valid_paths(paths.values())
        hashes = await basic_output_hashes(derivation)
        drv_path = StorePath(str(build.request.drv_path))
        for name, path in paths.items():
            if path not in valid:
                continue
            key = DrvOutput(drv_hash=f"sha256:{hashes[name]}", output_name=name)
            known = await self.local.find_realisation(key, drv_path, by_path=False)
            if known is not None and not _names(known, path):
                continue
            entry = Realisation(id=key, out_path=path)
            if path in signable:
                entry = await self._signed_entry(build, entry, drv_path)
            if known is not None and set(entry.signatures) <= set(known.signatures):
                continue
            try:
                await self.local.register_drv_output(entry, drv_path, check_sigs=False)
            except BackendError as e:
                log.warning("build_trace_not_recorded", build_id=build.build_id, error=error_text(e))

    async def _signed_entry(self, build: QueuedBuild, entry: Realisation, drv_path: StorePath) -> Realisation:
        """*entry* with the signatures of pynixd's keys; as it is when they cannot sign, for a client needs the entry more."""
        signer = self._signer()
        if signer is None:
            return entry
        try:
            [signed] = await signer.sign_built([entry], drv_path)
        except Exception:
            log.warning("build_trace_not_signed", build_id=build.build_id, exc_info=True)
            return entry
        return signed

    async def pull_held(self, store_id: StoreId, paths: Collection[StorePath]) -> set[StorePath]:
        """Pull *paths* that a build left on *store_id* into the local store; answer the ones the local store holds.

        The outputs among them are signed and located as :meth:`keep_outputs` does for a build's own pull
        (``docs/design/deferred-outputs.md``).
        """
        # Before the pull: the last request that holds them may end meanwhile, and what comes is signed all the same.
        built = self.queue.holds.outputs(store_id) & set(paths)
        await self.remote.pull_held(store_id, paths)
        signer = self._signer()
        if signer is not None and built:
            await signer.sign_pulled(built)
        for path in built:
            self.output_locations[str(path)] = store_id
        # The realisation the build's own pull would have written (nixidae/nixidae#1719).
        for build in self.queue.queue:
            if build.held_outputs.keys() & built and build.answer.done():
                # No output stays on a client's own builder (`_build_remote`).
                await self.record_the_build_trace(build, build.answer.result(), ours=True)
        return await self.local.query_valid_paths(paths)

    async def keep_outputs(
        self,
        build: QueuedBuild,
        resp: BuildDerivationResponse,
        *,
        charged: S,
        source: StoreId,
        pull_error: Exception | None = None,
    ) -> None:
        """Record what a successful build on *source* cost, then sign its pulled outputs and say where they came from.

        *pull_error* is why the pull failed, raised here once the record holds the rest. *charged*: as
        :meth:`_build_remote`\\ 's.
        """
        # After the pull, so the record holds the pull's cost, and before
        # the pull's error, so a failed pull keeps the rest. Issue #12.
        if not charged.records_its_builds:
            await self._record_observation(build, resp)
        if pull_error is not None:
            raise pull_error
        all_output_paths = output_paths(build, resp)
        # The outputs alone: the pull brings their closure, which pynixd did
        # not build. A client's own builder signs nothing with pynixd's key.
        signer = self._signer()
        if signer is not None and not charged.builds_here and not charged.session_only and not unvouched(build):
            await signer.sign_pulled(vouched_outputs(build, resp))
            # An input that went from one builder to this one came back with the outputs that refer to it.
            if build.sent_on and (came := await self.local.query_valid_paths(build.sent_on.keys())):
                await signer.sign_pulled(came, expected={str(path): build.sent_on[path].info for path in came})
        # After the pull, and not before it: `_ensure_opaque` answers success
        # for a path named here, and a failed pull left nothing local to serve.
        for path in all_output_paths:
            self.output_locations[str(path)] = source

    async def _record_kill(self, build: QueuedBuild, resp: BuildDerivationResponse) -> None:
        """Keep the attempt a pynixd builder lost to the OOM killer before it built again with fewer cores.

        Whatever the last attempt did: when it failed for another reason, this row is all that says how many cores
        were too many.
        """
        used = resp.result.resources
        if used.killed_cores:
            build.trace.event(
                "oom_kill", {"pynixd.cores": used.killed_cores, "pynixd.peak_memory_bytes": used.killed_peak_bytes}
            )
        records, observation = self._records(), build.observation
        if not used.killed_cores or records is None or observation is None:
            return
        killed = BuildObservation(
            store_id=observation.store_id,
            status=int(BuildResultStatus.PERMANENT_FAILURE),
            resource_source=used.source,
            peak_memory_bytes=used.killed_peak_bytes or None,
            cores=used.killed_cores,
            oom_kills=1,
        )
        await records.record_build_observation(identity_of(build.request.derivation), killed)

    async def _record_observation(self, build: QueuedBuild, resp: BuildDerivationResponse) -> None:
        """Write what this build cost, for the next build of the same identity.

        Every success, :attr:`ALREADY_VALID` included: a build that built nothing
        measures what delegating it cost. The estimator reads :attr:`BUILT` alone.
        nixidae/nixidae#1001.
        """
        observation = build.observation
        records = self._records()
        if records is None or observation is None:
            return
        observation.status = int(resp.result.status)
        take_cost(observation, resp.result)
        identity = identity_of(build.request.derivation)
        observation_id = await records.record_build_observation(identity, observation)
        build.trace.observed(observation, observation_id)
        log.info(
            "build_observed",
            name=identity.name,
            store_id=observation.store_id,
            status=observation.status,
            expected_ms=build.expected_duration,
            build_ms=observation.build_ms,
            inputs_ms=observation.inputs_ms,
            pull_ms=observation.pull_ms,
        )

    def note_disk_full(self, store: S, message: str) -> None:
        """Hold *store* back from builds when it ran out of disk. nixidae/nixidae#1013."""
        if "No space left on device" in message:
            store.disk_full_until = time.monotonic() + self.settings.disk_full_hold_seconds
            log.warning("store_held_back_for_disk", store_id=store.store_id)

    def retryable_elsewhere(self, build: QueuedBuild, store: S, resp: BuildDerivationResponse) -> str | None:
        """The machine fault behind a failed result, when another store has not tried yet, or may still come.

        The local store is a store like the others here: a remote's fault
        may fall back to it, and its own fault may move to a remote. It stays
        out when the client forbids local builds (``--max-jobs 0``). A store that takes no build now
        (:func:`~pynixd.allocator.takes_no_build_now`) does not count: to wait for its try may have no end.

        A builder that a pool launches or a dynamic platform registers counts,
        for a build that has failed on fewer than :data:`COMING_BUILDER_WAITS`
        stores, *store* included: placement waits for it, with no end. sg1's pynixd-0 failed a build to the
        client 48 s before its first builder pod registered. nixidae/nixidae#1542.

        A build that the memory of its machine did not hold waits for none: it ran, and a builder that comes says
        nothing about its room. Only a store that is here may try it (nixidae/nixidae#1544).
        """
        fault = machine_fault(resp.result) or found_no_place(store.places_builds, resp.result)
        if fault is None:
            return None
        platform = build.request.derivation.platform
        features = effective_required_features(build.request)
        local_forbidden = client_forbids_local(self.queue, build)
        untried = [
            other
            for other in self._stores().values()
            if other.store_id != store.store_id
            and outside_its_reach(other, build, local=other.store_id == self.local_id) is None
            and not takes_no_build_now(other)
            and other.store_id not in build.store_failures
            and not (other.store_id == self.local_id and local_forbidden)
            and other.supports_derivation(platform, features)
            and takes_after_kill(other, build, 0, 0)
        ]
        killed = any(marker in str(resp.result.error_msg) for marker in KILLED_MARKERS)
        coming = (
            not killed
            and len(build.store_failures.keys() | {store.store_id}) < COMING_BUILDER_WAITS
            and self.builder_may_come(build, features)
        )
        return fault if untried or coming else None

    async def retry_with_fewer_cores(
        self, build: QueuedBuild, store: S, resp: BuildDerivationResponse, cores: int
    ) -> None:
        """A Nix daemon's builder lost the build to SIGKILL: queue it again, on at most *cores* cores.

        The killed attempt is kept, so the next build of the derivation is placed below its cores. Its peak, when the
        builder measured one, is a lower bound on what those cores need, and placement reads it for this build too.
        """
        error = str(resp.result.error_msg)
        if (observation := build.observation) is not None:
            observation.oom_kills = max(1, resp.result.resources.oom_kills)
            await self._record_observation(build, resp)
            peak = observation.host_peak_memory_bytes or observation.peak_memory_bytes
            if observation.cores and peak:
                build.memory_model = (build.memory_model or MemoryModel(0.0, 0.0)).killed_at(observation.cores, peak)
        log.warning("build_killed_on_the_daemon", build_id=build.build_id, store_id=store.store_id, cores=cores)
        await build.post_log_and_fanout(
            LogNext(
                text=f"pynixd: the builder on {store.store_id} was killed, likely out of memory; "
                f"building again with {cores} cores:\n{error.rstrip()}\n"
            )
        )
        build.reset_for_fewer_cores(cores)
        self.trigger()

    async def _queued_again(self, build: QueuedBuild, store: S, resp: BuildDerivationResponse) -> bool:
        """Queue a failed build again when its machine failed it, and answer whether it is.

        Killed for memory: when a store has more room. Killed with no other build beside it, and too large for the
        machine: on another store at once, or not at all.
        """
        killed = killed_for_memory(resp)
        if killed:
            build.outgrew = outgrew(resp, store.monitor, terms_of(build.request).memory)
            build.leaves_machine = (build.outgrew and not build.had_company) or not build.may_wait_for_room()
            build.was_killed_for_room(held_at_kill(resp.result.resources))
        if killed and not build.leaves_machine:
            await self.retry_with_room(build, store, resp)
        elif (fault := self.retryable_elsewhere(build, store, resp)) is not None:
            await self.retry_elsewhere(build, store, resp, fault)
        else:
            return False
        return True

    async def retry_with_room(self, build: QueuedBuild, store: S, resp: BuildDerivationResponse) -> None:
        """The machine of *store* had less memory free than this build needs: queue it until one has more.

        What other builds and pods took says nothing about the build. With each kill a failure of the build, 16 of 24
        builds of 1 GiB failed on a 7 GiB node beside a pod that grew and shrank (nixidae/nixidae#1544).
        """
        held = held_at_kill(resp.result.resources)
        log.warning(
            "build_killed_for_room",
            build_id=build.build_id,
            store_id=store.store_id,
            held_bytes=held,
            alone=not build.had_company,
        )
        await build.post_log_and_fanout(
            LogNext(text=f"pynixd: {store.store_id} ran out of memory; building again when it has more free\n")
        )
        build.reset_for_room()
        self.trigger()

    async def retry_elsewhere(self, build: QueuedBuild, store: S, resp: BuildDerivationResponse, fault: str) -> None:
        """The builder's machine failed, not the derivation: try another store.

        The local one is included, as a crashed connection already does.
        nixidae/nixidae#1015.
        """
        # The error with it: a store that failed every build in 0.33 s said only "misc_failure" (sg1 pynixd-0).
        error = str(resp.result.error_msg)
        log.warning(
            "build_failed_on_the_machine", build_id=build.build_id, store_id=store.store_id, fault=fault, error=error
        )
        self.note_disk_full(store, error)
        used = resp.result.resources
        if used.oom_kills:
            build.was_killed_at(held_at_kill(used))
        why = f":\n{error.rstrip()}" if error.strip() else ""
        await build.post_log_and_fanout(
            LogNext(text=f"pynixd: build failed on {store.store_id} ({fault}), retrying elsewhere{why}\n")
        )
        build.reset_for_retry(store.store_id, error or fault, elsewhere=True)
        build.machine_faults.add(store.store_id)
        self.trigger()
