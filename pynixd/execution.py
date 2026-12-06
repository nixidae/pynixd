"""Running a placed build on its store, typed over the stores it reads.

`Scheduler.schedule` places a build through `Placer`, and the placer's spawn
callback runs it here. Each dependency is a Protocol or a real object, so a
test's fake that lacks a member fails `checks.types`, not the guest's unit
phase. nixidae/nixidae#1246.
"""

from __future__ import annotations

import contextlib
import dataclasses
import functools
import json
import re
import time
from typing import TYPE_CHECKING, Any, Final, Literal, Protocol, cast

import anyio
import structlog

from nix_daemon_protocol.ids import LOCAL_STORE_ID
from nix_daemon_protocol.logs import LogResult, LogStartActivity, LogStopActivity
from nix_daemon_protocol.protocol import ResultType, Verbosity
from nix_daemon_protocol.wire_time import TimeSpan
from pynixd_store.build_stats import BuildObservation, identity_of
from pynixd_store.builder.settings import NotBuiltHere
from pynixd_store.builder.usage import UsageSource
from pynixd_store.drv_parser import from_basic_derivation
from pynixd_store.memory_model import MemoryModel
from pynixd_store.store_path import StorePath

from . import metrics
from ._lazy import ssh_errors
from .allocator import outside_the_session
from .build_job import CENTRAL_SECONDS, seconds_line
from .build_result import failure, result_succeeded
from .exceptions import BackendError, BuilderGone, InfrastructureError, StoreRefuses, error_text, leaves
from .placement import client_forbids_local, ms_since
from .pod_size import size_pod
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
from .store.base import get_current_system
from .store.build_pods import (
    FARM_ROOT_NAME,
    RUNNER_ROOT_NAME,
    BuildPodStore,
    PodAttempt,
    PodDisrupted,
    PodUnplaced,
    checked_result,
    farm_references,
    farm_text,
    runner_references,
)
from .store.local_db import LocalDBStore
from .system_features import effective_required_features
from .tracing import Phase
from .trust import warning_text
from .wire import FEATURE_ADD_TEMP_ROOTS

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Iterable, Mapping, MutableMapping
    from contextlib import AbstractAsyncContextManager

    from nix_daemon_protocol.aliases import StorePathSet
    from nix_daemon_protocol.context import LogSink
    from nix_daemon_protocol.ids import StoreId
    from nix_daemon_protocol.logs import LogMessage
    from nix_daemon_protocol.valid_path_info import ValidPathInfo
    from nix_daemon_protocol.wire_ops import WireRequest
    from pynixd_store.build_stats import DerivationIdentity
    from pynixd_store.builder.settings import BuildSettings
    from pynixd_store.local_store_db import MarkKind

    from .build_queue import BuildQueue, QueuedBuild
    from .config import StoreRankingSettings
    from .placement_trace import PlacementTrace
    from .serde import BuildDerivationRequest, BuildResult

log = structlog.get_logger(__name__)

_PULL_ATTEMPTS = 3
PULL_BACKOFF_SECONDS = 2.0
"""The first wait before a pull again; it doubles. A test passes 0, not a
patched `anyio.sleep`: nixidae/nixidae#1019."""
SILENT_BUILD_PROBE = 600.0
"""How long a build on a builder is silent before pynixd asks its daemon for a fresh handshake."""
HANDSHAKE_TIMEOUT = 60.0
"""How long that handshake may take before pynixd moves the build to another store."""
_ROOTS_CLOSE_SECONDS = 10.0
"""The bound on releasing a build's roots on a store with no daemon, under a shield."""
COMING_BUILDER_WAITS = 2
"""How many stores a build may fail on and still wait for a builder that has not registered yet.

Each nixkube builder pod is a new store, so without a bound a build that a
machine fault fails on every machine moves from pod to pod forever."""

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
    """Why a failed result is the machine's fault, or `None` for the derivation's own failure.

    Nix marks a build that failed with a full disk, or any unsandboxed build,
    `TransientFailure` (`derivation-builder.cc:242-250`), and an error outside
    the builder `MiscFailure` (`derivation-building-goal.cc:805`). A builder
    whose goal never finished answers `Cancelled`. The text catches a disk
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


class Named(Protocol):
    @property
    def store_id(self) -> StoreId: ...


class Reads(Named, Protocol):
    """A store, as execution reads it: through the plain methods of `Store`."""

    async def query_valid_paths(self, paths: Iterable[StorePath], *, substitute: bool = False) -> set[StorePath]: ...
    async def query_closure_with_info(self, paths: Iterable[StorePath]) -> list[ValidPathInfo]: ...
    async def find_realisation(self, key: DrvOutput, drv_path: StorePath, *, by_path: bool) -> Realisation | None: ...


class Answers(Reads, Protocol):
    """The local store, as execution reads and writes it: it also takes the realisations of what was built."""

    async def register_drv_output(self, realisation: Realisation, drv_path: StorePath) -> None: ...


class BuildConn(Protocol):
    """A connection to a builder's daemon. Its temporary roots live as long as it does."""

    @property
    def standard_features(self) -> frozenset[str]: ...

    holds_roots: bool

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


class Talks(Reads, Protocol):
    """The store a builder talks to: its build and transfer connections."""

    @property
    def cores(self) -> int | None: ...

    def build_conn(self, options: SetOptionsRequest | None = None, /) -> AbstractAsyncContextManager[BuildConn]: ...
    def transfer_conn(self) -> AbstractAsyncContextManager[BuildConn]: ...
    async def answer_handshake(self) -> None: ...


class Builder(Named, Protocol):
    """What execution reads of a builder (`pynixd/builders.py`)."""

    @property
    def session_only(self) -> bool: ...
    @property
    def pool(self) -> str | None: ...
    @property
    def mandatory_features(self) -> frozenset[str]: ...
    @property
    def runs_daemon(self) -> bool: ...
    @property
    def cores(self) -> int | None: ...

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
    """The instance `Signer`: what signs the outputs pulled from a builder."""

    async def sign_pulled(self, out_paths: Iterable[StorePath], /) -> None: ...


class Roots(Protocol):
    """Temporary roots in a store pynixd builds into itself."""

    async def add(self, path: str | StorePath) -> bool: ...
    async def close(self) -> None: ...


class Engine(Protocol):
    def temp_roots(self) -> Roots: ...


class Sandbox(Answers, Protocol):
    """A local store that pynixd's own builder builds into (`docs/design/builder.md`)."""

    @property
    def engine(self) -> Engine: ...

    async def local_build_settings(
        self, request: BuildDerivationRequest, options: SetOptionsRequest | None, /
    ) -> BuildSettings | NotBuiltHere: ...
    async def build_here(
        self,
        request: BuildDerivationRequest,
        settings: BuildSettings,
        on_log: Callable[[LogMessage], Awaitable[None]],
        verbosity: int,
        /,
    ) -> BuildDerivationResponse: ...
    async def post_build_hook_after(
        self,
        request: BuildDerivationRequest,
        options: SetOptionsRequest | None,
        out_paths: Iterable[StorePath],
        on_log: Callable[[LogMessage], Awaitable[None]],
        /,
    ) -> str | None: ...


class Streams[E](Protocol):
    """`stream_paths_store_to_store`, between the local store and a store that builds."""

    def __call__(
        self,
        src: E,
        dst: E,
        paths: Iterable[StorePath],
        cancel_event: anyio.Event | None = None,
        *,
        peer_store_id: str | None = None,
        direction: Literal["in", "out"] | None = None,
        substitute: bool = False,
        only: frozenset[StorePath] | None = None,
    ) -> Awaitable[int]: ...


class _OutputClock:
    """The log sink of a build on a builder: each message goes to the build's log as it arrives.

    A post never waits for a client, so a client that stops reading does not stall the read of the builder's stream.
    """

    options = None

    def __init__(self, build: QueuedBuild) -> None:
        self._build = build
        self.traceparent = build.trace.traceparent()
        """The build's own span, so a pynixd builder's trace of it joins this one (nixidae/nixidae#1570)."""
        self.log_file: bytearray | None = bytearray() if keeps_build_log(build) else None
        """The text of the log the local store keeps, as bytes: as `LogResult` models a long build log was hundreds
        of thousands of objects for the garbage collector to walk (nixidae/nixidae#1632)."""
        self.open_activities: set[int] = set()

    async def send(self, msg: LogMessage) -> None:
        self._build.last_output_at = time.monotonic()
        if isinstance(msg, LogStartActivity):
            self.open_activities.add(msg.act_id)
        elif isinstance(msg, LogStopActivity):
            self.open_activities.discard(msg.act_id)
        if self.log_file is not None and (line := log_file_line(msg)) is not None:
            self.log_file += line
        await self._build.post_log(msg)

    async def stop_open_activities(self) -> None:
        """Close the activities of an attempt that ended without the builder closing them, so no client shows a
        progress bar that never ends. A retry opens its own."""
        for act_id in sorted(self.open_activities):
            await self._build.post_log(LogStopActivity(act_id=act_id))
        self.open_activities.clear()


def output_paths(build: QueuedBuild, resp: BuildDerivationResponse) -> StorePathSet:
    """The output paths of a successful build: the static ones and the realised ones."""
    realised = resp.result.realised_outputs() or {}
    ca_paths = {StorePath(str(r.out_path)).with_store_prefix() for r in realised.values() if r.out_path}
    static_paths = {p for p in build.request.derivation.output_paths().values() if p != StorePath("")}
    return static_paths | ca_paths


def keeps_build_log(build: QueuedBuild) -> bool:
    """Whether a build on another store leaves its log in the local store: not under `keep-build-log = false`."""
    overrides = build.options.overrides if build.options is not None else {}
    return overrides.get("keep-build-log") != "false"


def log_file_line(message: LogMessage) -> bytes | None:
    """What one message of a build on a builder adds to the log the local store keeps.

    `buildWithHook` (`derivation-building-goal.cc:619`) opens a local `LogFile` for a build on a
    builder too. From an `ssh-ng://` builder it writes each `BUILD_LOG_LINE` result with a
    newline, and each `SET_PHASE` result as the `@nix` line stdenv prints
    (`derivation-building-goal.cc:671`). `build-remote.sh:74` reads the log back with `nix log`.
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


def kept_on_the_builder(build: QueuedBuild) -> str | None:
    """The hook's warning for a failed build under `--keep-failed` (`build-remote.cc:328`), or None.

    `build-remote.sh:87` asserts it.
    """
    if build.options is None or not build.options.keep_failed:
        return None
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


def _cannot_build_there(build: QueuedBuild, store_id: StoreId, refusal: NotBuiltHere) -> str:
    """A build pynixd's builder leaves to a daemon, on a store that runs none. No retry changes the answer."""
    return (
        f"pynixd cannot build '{build.request.drv_path}' in store {store_id}: {refusal.reason}, "
        "and the store runs no Nix daemon to build it"
    )


def with_build_times(resp: BuildDerivationResponse, start: int, stop: int) -> BuildDerivationResponse:
    """*resp* with the times pynixd measured where a builder left Nix's zero.

    NIX-DEFECT (#23): `Store::buildDerivation` (`entry-points.cc:85`) runs a `DerivationTrampolineGoal`,
    whose `doneSuccess` (`derivation-trampoline-goal.cc:227`) answers with a new `BuildResult` that holds the
    status and the outputs alone. A build that ran answers `timesBuilt`, `startTime` and `stopTime` of 0, so
    a client cannot tell how long it took. pynixd fills each field that still holds 0, and only for `Built`:
    a builder that fills one keeps its own value, so pynixd follows Nix again once Nix fixes it.
    Lillecarl/nix#283 merges the stats in the trampoline goal. nixidae/nixidae#1217.
    """
    result = resp.result
    if result.status != BuildResultStatus.BUILT:
        return resp
    update: dict[str, int] = {}
    if not result.times_built:
        update["times_built"] = 1
    if not result.start_time:
        update["start_time"] = start
    if not result.stop_time:
        update["stop_time"] = stop
    if not update:
        return resp
    return resp.model_copy(update={"result": result.model_copy(update=update)})


_ERROR_PREFIX = re.compile(r"\x1b\[31;1merror(?: \[[^\]]*\])?:\x1b\[0m ")
"""What `showErrorInfo` writes before an error's message (`error.cc:223`, `:262`)."""


def without_error_prefix(resp: BuildDerivationResponse) -> BuildDerivationResponse:
    """*resp* with the `error: ` prefix taken off the front of its `errorMsg`.

    NIX-DEFECT (#23): `Store::buildDerivation` (`entry-points.cc:95`) answers an `Error` that escapes the goal
    with `.msg = e.msg()`, the whole formatted text, prefix and all, where `message()` (`error.hh:164`) is the
    message alone. The client adds its own prefix, so it prints `error: error: ...`; Nix's own remote builds
    embed the doubled text the same way. pynixd removes the leading prefix from a daemon's answer and from its
    own builder's, which copies `e.msg()`, so the client prints one, as the daemon alone prints it. A client that
    sends `BuildDerivation` to pynixd gets the message without the prefix too. Lillecarl/nix#409.
    nixidae/nixidae#1204.
    """
    message = resp.result.error_msg
    prefix = _ERROR_PREFIX.match(message)
    if prefix is None:
        return resp
    return resp.model_copy(update={"result": resp.result.model_copy(update={"error_msg": message[prefix.end() :]})})


def marked_raised(resp: BuildDerivationResponse) -> BuildDerivationResponse:
    """*resp* as `RAISED` when the builder's Nix answers `MiscFailure` with a message.

    A builder answers so for an `Error` that escaped its worker (`entry-points.cc:85`): the provenance tag check
    (`provenance.cc:12`) is one. `nix-daemon` lets that `Error` end a `BuildPathsWithResults`, and the client
    prints it. `BuildPathsWithResultsGoal` ends the request with the message. Only a builder's answer is marked:
    pynixd's own `MiscFailure` results stay results. nixidae/nixidae#1277.

    NIX-DEFECT (#23): Determinate's `isCancelled` (`build-result.hh:218`) counts every `MiscFailure` as
    cancelled, and `throwBuildErrors` (`installables.cc:491`) prints `(cancelled)` with no text. A result
    would reach a Determinate client as no reason at all; the error reaches every client. Lillecarl/nix#421.
    """
    result = resp.result
    if result.status != BuildResultStatus.MISC_FAILURE or not result.error_msg:
        return resp
    return resp.model_copy(update={"result": result.model_copy(update={"status": BuildResultStatus.RAISED})})


def builder_options(
    options: SetOptionsRequest | None, builder: object, local_builder: object, cores_cap: int | None = None
) -> SetOptionsRequest | None:
    """The client's options, with `max-jobs = 1` for a builder, as the hook sends them (`build-remote.cc:97`).

    The client's `--max-jobs 0` means "not here"; forwarded, it makes the builder refuse the build. *cores_cap*
    bounds `cores` after an OOM kill; without client options it sends Nix's client defaults with that cap.
    """
    if cores_cap is not None:
        base = options or _client_defaults()
        cores = cores_cap if base.build_cores == 0 else min(base.build_cores, cores_cap)
        options = base.model_copy(update={"build_cores": cores})
    if options is None or builder is local_builder:
        return options
    return options.model_copy(update={"max_build_jobs": 1})


def _client_defaults() -> SetOptionsRequest:
    """What a Nix client with no settings sends (`RemoteStore::setOptions`, `remote-store.cc:115`)."""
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
)
"""What a build's error says when SIGKILL ended one of its processes, which the OOM killer sends. The builder
itself (`statusToString`, `processes.cc:387`); more often a compiler under it, and the builder then exits 2 and Nix
says only that: gcc's driver, make's `Error 137` (128 + 9), cargo's rustc. Nix puts the log's tail in the error."""

BUILDER_FAILED: Final = frozenset({int(BuildResultStatus.PERMANENT_FAILURE), int(BuildResultStatus.TRANSIENT_FAILURE)})
"""The statuses of a builder that exited badly (`derivation-builder.cc:242-250`), not a timeout or a refusal."""


def fewer_cores_on_a_daemon(resp: BuildDerivationResponse, ran_with: int | None) -> int | None:
    """Half the cores of a build that its builder lost to SIGKILL, or `None` when that cannot help.

    A pynixd builder with a build cgroup counts the OOM kills (`resources.source` is `cgroup`) and builds again
    with fewer cores itself (`LocalDBStore.build_here`). A Nix daemon, or a pynixd builder without a cgroup, counts
    none, so pynixd reads SIGKILL in the error as the OOM killer here and queues the build again. Something else may
    have sent it; halving bounds the cost to one attempt per halving. `NIX_BUILD_CORES` is not part of the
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


def capped(settings: BuildSettings, cores_cap: int | None) -> BuildSettings:
    """*settings* with at most *cores_cap* cores."""
    if cores_cap is None or settings.build_cores <= cores_cap:
        return settings
    return dataclasses.replace(settings, build_cores=cores_cap)


def ran_with(build: QueuedBuild, store: Talks) -> int | None:
    """The cores the last attempt of *build* had on *store*: the cap, the client's `cores`, or the store's own."""
    if build.cores_cap is not None:
        return build.cores_cap
    if build.options is not None and build.options.build_cores > 0:
        return build.options.build_cores
    return store.cores


def build_decision_seeds(drv_path: str, input_srcs: Iterable[str]) -> set[str]:
    """The seed set a build decision records, as build-kind.

    The derivation plus the inputs its request names: no derivation file
    is read, because the wire request already carries every input path.
    Deeper layers resolve through the store's own references at flush --
    if they needed building, their own decisions record them in turn.
    Issue #65.
    """
    return {drv_path, *input_srcs}


async def say_where_it_builds(build: QueuedBuild, store: Named) -> None:
    """Name the backend, but only when the backend is not the local one.

    Nix writes `building '<drv>'...` for a local build, and `building
    '<drv>' on '<machine>'...` for a remote one. The location is news only
    in the second case, and the backend daemon writes the first line
    itself, which pynixd forwards to the client.

    pynixd wrote `pynixd: starting build on local at <timestamp>` for every
    build, and two faults came from that. The extra line broke
    `main:cli-characterisation`, which compares the output of a command
    against a recorded `.exp` file. The timestamp also made the output
    different on each run, so no two recordings of one build could agree.
    """
    if store.store_id == LOCAL_STORE_ID:
        return
    await build.post_log_and_fanout(LogNext(text=f"pynixd: building on {store.store_id}\n"))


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


class Executor[S: Builder, T: Talks, L: Answers, H: Sandbox]:
    """Runs a build on the builder the placer chose, and moves it on when the machine fails.

    *S* is a builder, *T* the store a builder talks to (`talks`), *L* the
    local store, and *H* a local store that pynixd's own builder builds
    into. *here* is the local store as such a store, or `None` when a daemon
    builds for it.
    """

    def __init__(
        self,
        *,
        queue: BuildQueue,
        local: L,
        local_builder: S | None,
        talks: Callable[[S], T],
        here: H | None,
        sandbox_at: Callable[[StoreId], H | None],
        current: Callable[[StoreId], T | None],
        stores: Callable[[], Mapping[StoreId, S]],
        settings: StoreRankingSettings,
        trigger: Callable[[], None],
        strip_handled_features: Callable[[QueuedBuild], None],
        stream: Streams[T | L | H],
        marks: Callable[[], Marks | None],
        records: Callable[[], Records | None],
        signer: Callable[[], OutputSigner | None],
        add_build_log: Callable[[str, bytes], Awaitable[object]],
        output_locations: MutableMapping[str, StoreId],
        trace: PlacementTrace,
        ca_derivations: Callable[[], bool] = lambda: False,
        builder_may_come: Callable[[QueuedBuild, set[str]], bool] = lambda _build, _features: False,
        pull_backoff: float = PULL_BACKOFF_SECONDS,
        silent_build_probe: float = SILENT_BUILD_PROBE,
        handshake_timeout: float = HANDSHAKE_TIMEOUT,
    ) -> None:
        self.queue = queue
        self.local = local
        self.local_id = local.store_id
        self.local_builder = local_builder
        """The builder that builds into the local store, or `None`; `local` answers its reads."""
        self._talks = talks
        self.here = here
        self._sandbox_at = sandbox_at
        self._current = current
        self._stores = stores
        self.settings = settings
        self.trigger = trigger
        self.strip_handled_features = strip_handled_features
        self.stream = stream
        self._marks = marks
        self._records = records
        """The instance's records (`InstanceState`), or `None` when the instance keeps none."""
        self._signer = signer
        """The instance `Signer`, or `None` when the instance signs nothing."""
        self._add_build_log = add_build_log
        self.output_locations = output_locations
        self.trace = trace
        self.ca_derivations = ca_derivations
        """Whether the local store keeps a build trace: `ca-derivations` is on."""
        self.builder_may_come = builder_may_come
        """Whether a builder that is not registered yet may still take a build: `Placer.builder_may_come`."""
        self.pull_backoff = pull_backoff
        self.silent_build_probe = silent_build_probe
        self.handshake_timeout = handshake_timeout

    async def run(self, build: QueuedBuild, store: S) -> None:
        """Run *build* on *store*: its inputs there, the build, and its outputs back.

        Phases:
        1. `prepare_build`: strip features, hold and send the inputs
        2. `_execute`: call the builder over its build connection
        3. the pull of the outputs, then `keep_outputs`: record stats, sign, say where the outputs came from
        """
        build.assigned_store_id = store.store_id
        # The decision is the use-event for the closure: queue the
        # derivation plus the inputs its request names as build seeds.
        # Synchronous queueing only -- the flush expands and writes on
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
            here = self.here
            if store is self.local_builder and here is not None:
                settings = await here.local_build_settings(build.request, build.options)
                if not isinstance(settings, NotBuiltHere):
                    settings = capped(settings, build.cores_cap)
                    # `derivation-building-goal.cc:44`, `derivation-goal.cc:67`: the derivation and its outputs.
                    # The collector matches hash parts, so the `.lock` and `.drv.chroot` beside them stay too.
                    roots = here.engine.temp_roots()
                    try:
                        await _hold(
                            roots,
                            [build.request.drv_path, *build.request.derivation.output_paths().values()],
                            here.store_id,
                        )
                        await self.build_in_sandbox(build, store, here, settings)
                    finally:
                        with anyio.CancelScope(shield=True), anyio.move_on_after(_ROOTS_CLOSE_SECONDS):
                            await roots.close()
                    return
                if not store.runs_daemon:
                    await self._fail_unbuildable(build, _cannot_build_there(build, store.store_id, settings))
                    return
            target = self._talks(store)
            if isinstance(target, BuildPodStore):
                build_resp, completed = await self.build_in_pod(build, target, store)
                if build_resp is not None and not completed:
                    await self.queue.complete(build.build_id, build_resp)
                    self.trigger()
                return
            # A local store with no daemon has none to delegate to: pynixd builds into it itself.
            other = self._sandbox_at(store.store_id)
            if other is not None and not store.runs_daemon:
                settings = await other.local_build_settings(build.request, build.options)
                if isinstance(settings, NotBuiltHere):
                    await self._fail_unbuildable(build, _cannot_build_there(build, store.store_id, settings))
                    return
                settings = capped(settings, build.cores_cap)
                roots = other.engine.temp_roots()
                try:
                    with build.trace.phase(Phase.INPUTS):
                        await self.send_inputs(build, other, roots)
                    await self.build_in_sandbox(build, store, other, settings, roots)
                finally:
                    with anyio.CancelScope(shield=True), anyio.move_on_after(_ROOTS_CLOSE_SECONDS):
                        await roots.close()
                return
            build_resp, completed = await self._build_remote(build, target, store)

        except Exception as e:
            # Decided by the leaves: a task group on the way wraps a
            # BackendError in a group, which no `except BackendError` matches.
            # A dropped connection is the builder's fault as well: a keepalive
            # that closes a silent peer raises here. nixidae/nixidae#1063.
            reason = error_text(e)
            retryable = (BackendError, InfrastructureError, EOFError, OSError, *ssh_errors())
            if all(isinstance(leaf, retryable) for leaf in leaves(e)):
                log.warning("build_failed_retryable", build_id=build.build_id, error=reason)
                self.note_disk_full(store, reason)
                await build.post_log_and_fanout(
                    LogNext(text=f"pynixd: build failed on {store.store_id}, retrying: {reason}\n")
                )
                gone = any(isinstance(leaf, (BuilderGone, StoreRefuses)) for leaf in leaves(e))
                build.reset_for_retry(store.store_id, reason, elsewhere=gone)
            else:
                log.exception("build_crashed", build_id=build.build_id)
                await build.post_log_and_fanout(LogNext(text=f"pynixd: internal error, failing build: {reason}\n"))
                await self.queue.fail(build.build_id, f"pynixd internal error: {reason}")
            self.trigger()

        if build_resp is not None and not completed:
            await self.queue.complete(build.build_id, build_resp)
            self.trigger()

    async def _build_remote(
        self,
        build: QueuedBuild,
        target: T,
        charged: S,
        check: Callable[[BuildDerivationResponse], BuildDerivationResponse] | None = None,
        *,
        confined: bool = False,
        before_complete: Callable[[], Awaitable[None]] | None = None,
    ) -> tuple[BuildDerivationResponse | None, bool]:
        """Build *build* on *target* over the daemon protocol, then decide what its answer means.

        *charged* is the store a failure counts against and the build is said to run on: *target* itself, or the
        `BuildPodStore` whose pod *target* is. *check* reads the response before anything is held or pulled.
        *confined*: *target* adds its outputs alone, and a path they refer to that the local store lacks fails
        the pull. *before_complete* runs once the outputs are in, while the client's log still takes lines.
        Answers the response that is still to complete, and whether it completed here.
        """
        options = builder_options(build.options, charged, self.local_builder, build.cores_cap)
        outcome = await self._remote_sequence(build, target, charged, options, check, confined=confined)
        resp = outcome.response
        await self._record_kill(build, resp)
        succeeded = result_succeeded(resp.result)
        if not succeeded:
            if (cores := fewer_cores_on_a_daemon(resp, ran_with(build, target))) is not None:
                await self.retry_with_fewer_cores(build, charged, resp, cores)
                return None, False
            if (fault := self.retryable_elsewhere(build, charged, resp)) is not None:
                await self.retry_elsewhere(build, charged, resp, fault)
                return None, False
        if charged is not self.local_builder:
            await self.keep_log(build, outcome.log_file)
            if not succeeded and (warning := kept_on_the_builder(build)):
                await build.post_log_and_fanout(LogNext(text=warning))
        if not succeeded:
            return resp, False
        # The outputs first, and the completion after. It ran the other way
        # round and logged a collection failure on the server, so a client
        # held a successful BuildResult and then asked the local store for a
        # path that is not there. The error it got named the missing path,
        # never the copy that failed. Issue #12.
        try:
            await self.keep_outputs(build, resp, charged=charged, source=target.store_id, pull_error=outcome.pull_error)
        except Exception as e:
            log.exception("output_pull_failed", build_id=build.build_id, store_id=charged.store_id)
            reason = f"built on {charged.store_id}, but pynixd could not collect the outputs: {e}"
            await build.post_log_and_fanout(LogNext(text=f"pynixd: {reason}\n"))
            await self.queue.fail(build.build_id, reason)
            self.trigger()
            return None, False
        resp = await self.post_build_hook_here(build, charged, resp)
        await self.record_the_build_trace(build, resp)
        if before_complete is not None:
            await before_complete()
        await self.queue.complete(build.build_id, resp)
        self.trigger()
        return resp, True

    async def _remote_sequence(
        self,
        build: QueuedBuild,
        target: T,
        charged: Named,
        options: SetOptionsRequest | None,
        check: Callable[[BuildDerivationResponse], BuildDerivationResponse] | None,
        *,
        confined: bool,
    ) -> RemoteOutcome:
        """The inputs on *target*, the build, and on success the outputs back; measured in `build.observation`.

        The build connection's daemon worker roots the inputs and the outputs. Before it ends, a transfer
        connection roots the outputs again (`_hold_outputs`) and holds them until the pull ends. The build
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
                with build.trace.phase(Phase.INPUTS):
                    observation.inputs_bytes = await self.prepare_build(build, target, conn)
                observation.inputs_ms = ms_since(inputs_started)
                await say_where_it_builds(build, charged)
                with build.trace.phase(Phase.BUILD):
                    resp, log_file = await self._execute(build, target, options, conn)
                if check is not None:
                    resp = check(resp)
                if build.started_at is not None:
                    observation.build_ms = ms_since(build.started_at)
                # Every success, not `BUILT` alone. A builder that already
                # holds the outputs answers `ALREADY_VALID`, and the local
                # store still lacks them. A dynamic derivation's produced
                # `.drv` then failed with "derivation not found" on each run
                # until the builder collected it. nixidae/nixidae#998.
                if not result_succeeded(resp.result):
                    return RemoteOutcome(resp, log_file)
                await self._hold_outputs(held, build, target, resp)
            paths = output_paths(build, resp)
            log.info("pulling_paths", store_id=target.store_id, count=len(paths))
            pull_started = time.monotonic()
            try:
                with build.trace.phase(Phase.OUTPUTS):
                    observation.pull_bytes = await self._pull_with_retries(
                        build, target, paths, frozenset(paths) if confined else None
                    )
            except Exception as e:
                return RemoteOutcome(resp, log_file, pull_error=e)
            observation.pull_ms = ms_since(pull_started)
        return RemoteOutcome(resp, log_file)

    async def _fail_unbuildable(self, build: QueuedBuild, message: str) -> None:
        log.info("build_unbuildable", build_id=build.build_id, error=message)
        await build.post_log_and_fanout(LogNext(text=f"{message}\n"))
        await self.queue.fail(build.build_id, message, BuildResultStatus.INPUT_REJECTED)
        self.trigger()

    async def build_in_sandbox(
        self,
        build: QueuedBuild,
        store: S,
        local: H,
        settings: BuildSettings,
        roots: Roots | None = None,
    ) -> None:
        """pynixd's own sandbox builds it into *local* (`docs/design/builder.md`).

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

        async def keep(message: LogMessage) -> None:
            build.last_output_at = time.monotonic()
            await build.post_log(message)

        verbosity = build.options.verbosity if build.options is not None else Verbosity.INFO
        try:
            with build.trace.phase(Phase.BUILD):
                resp = without_error_prefix(await local.build_here(build.request, settings, keep, verbosity))
        except Exception as e:
            # pynixd's own builder raised: a bug, or this machine (a full disk). Either way not a
            # lost connection, so the same store gets no second try; another store may.
            log.exception("local_build_crashed", build_id=build.build_id)
            resp = BuildDerivationResponse(result=failure(f"pynixd's sandbox failed: {error_text(e)}"))
        observation.build_ms = ms_since(build.started_at)
        await self._record_kill(build, resp)
        if result_succeeded(resp.result) and roots is not None:
            try:
                # Until the pull ends, as `_hold_outputs` holds them on a builder.
                await _hold(roots, output_paths(build, resp), local.store_id)
                with build.trace.phase(Phase.OUTPUTS):
                    await self.stream(
                        local, self.local, output_paths(build, resp), peer_store_id=store.store_id, direction="in"
                    )
            except Exception as e:
                log.exception("output_pull_failed", build_id=build.build_id, store_id=store.store_id)
                reason = f"built on {store.store_id}, but pynixd could not collect the outputs: {e}"
                await build.post_log_and_fanout(LogNext(text=f"pynixd: {reason}\n"))
                await self.queue.fail(build.build_id, reason)
                self.trigger()
                return
        if result_succeeded(resp.result):
            await self._record_observation(build, resp)
            for path in output_paths(build, resp):
                self.output_locations[str(path)] = store.store_id
            await self.record_the_build_trace(build, resp)
        elif (fault := self.retryable_elsewhere(build, store, resp)) is not None:
            await self.retry_elsewhere(build, store, resp, fault)
            return
        await self.queue.complete(build.build_id, resp)
        self.trigger()

    async def _farm_root(
        self, build: QueuedBuild, store: BuildPodStore, template: str, held: contextlib.AsyncExitStack
    ) -> tuple[str | None, str | None]:
        """The path the `/nix` of *template*'s pod is a farm of (`BuildPodFarmSpec`), and for a runner template
        the path its runner's store is made of; both rooted until *held* closes.

        A node realises them from this store while the pod waits for its volume, so they must outlive the build.
        """
        if store.spec.farm is None:
            return None, None
        if not isinstance(self.local, LocalDBStore):
            raise InfrastructureError(f"{store.store_id}: a build pod's farm needs a local store pynixd runs")
        references = farm_references(build.request, store.template_paths[template])
        runner_root = None
        if (runner := store.runners.get(template)) is not None:
            wanted = runner_references(build.request, runner.shell)
            runner_root = await self.local.add_text_to_store(RUNNER_ROOT_NAME, farm_text(wanted), wanted)
            # The farm holds it, so the node realises it with the farm, and it is a store path of the volume.
            references |= {runner_root}
        root = await self.local.add_text_to_store(FARM_ROOT_NAME, farm_text(references), references)
        roots = self.local.engine.temp_roots()

        async def release() -> None:
            with anyio.CancelScope(shield=True), anyio.move_on_after(_ROOTS_CLOSE_SECONDS):
                await roots.close()

        held.push_async_callback(release)
        await roots.add(StorePath(root))
        log.info("build_pod_farm", build_id=build.build_id, root=root, paths=len(references), runner_root=runner_root)
        return root, runner_root

    async def build_in_pod(
        self, build: QueuedBuild, store: BuildPodStore, charged: S
    ) -> tuple[BuildDerivationResponse | None, bool]:
        """A pod of its own builds it, as a reverse builder that takes this build alone (`store/build_pods.py`).

        The pod registers with a token for this attempt, and the build then takes the path of any remote build
        (`_build_remote`), charged to *store*. A pod that Kubernetes takes for another goes back to the queue,
        with no failure counted.
        """
        size = size_pod(
            cores=store.spec.pod_cores,
            memory_bytes=store.spec.pod_memory_bytes,
            model=build.memory_model,
            cores_used=build.cores_used,
            ceilings=(build.options.build_cores if build.options is not None else None, build.cores_ceiling),
            unplaced=build.pod_unplaced,
            cpu_share=store.spec.cpu_share,
        )
        build.cores_cap, build.expected_peak_bytes = size.cores, size.memory_bytes
        attempt: PodAttempt | None = None
        try:
            async with contextlib.AsyncExitStack() as held:
                template = await store.pick_template()
                farm_root, runner_root = await self._farm_root(build, store, template, held)
                async with store.attempt(
                    build.request,
                    farm_root,
                    build.depth,
                    template,
                    runner_root=runner_root,
                    size=size,
                    traceparent=build.trace.traceparent(),
                ) as attempt:
                    times = attempt.times

                    async def report_times() -> None:
                        times.ended = time.monotonic()
                        await build.post_log_and_fanout(
                            LogNext(text=seconds_line(CENTRAL_SECONDS, times.parts()) + "\n")
                        )

                    result = await self._build_remote(
                        build,
                        cast("T", attempt.store),
                        charged,
                        check=functools.partial(checked_result, build.request),
                        confined=True,
                        before_complete=report_times,
                    )
        except PodUnplaced:
            build.pod_unplaced = True
            raise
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

    async def send_inputs(self, build: QueuedBuild, to: H, roots: Roots) -> None:
        """Copy the input closure that *to* lacks, before pynixd builds into it.

        *roots* hold the whole closure on *to* first, as `hold_inputs_on` does
        on a builder. No substitution, unlike a push to a builder
        (nixidae/nixidae#1074): the local store holds every input, and both
        stores share this machine's disk.
        """
        inputs = {StorePath(path=str(p)) for p in build.request.derivation.input_srcs}
        closure = await self.local.query_closure_with_info(inputs)
        await _hold(roots, inputs | {info.path for info in closure}, to.store_id)
        sent = await self.stream(self.local, to, inputs, peer_store_id=to.store_id, direction="out")
        log.debug("build_inputs_sent", build_id=build.build_id, store_id=to.store_id, bytes=sent)

    async def _execute(
        self, build: QueuedBuild, store: T, options: SetOptionsRequest | None, conn: BuildConn
    ) -> tuple[BuildDerivationResponse, bytes | None]:
        """Call the backend daemon; return the response and the text of the log the local store keeps.

        `_OutputClock` posts each message to the build's log as it arrives. The response keeps only the
        terminating `LogError`, which is never streamed.
        """
        log.debug("build_executing", build_id=build.build_id, store_id=store.store_id)
        build.started_at = build.last_output_at = time.monotonic()
        if build.wait_time is not None:
            metrics.QUEUE_WAIT_DURATION.observe(build.wait_time)

        start = int(time.time())
        clock = _OutputClock(build)
        call = functools.partial(
            conn.call,
            build.request,
            sink=clock,
            traceparent=clock.traceparent,
            options=options,
        )
        try:
            resp: BuildDerivationResponse = await self._while_the_builder_answers(build, store, call)
        except BaseException:
            with anyio.CancelScope(shield=True):
                await clock.stop_open_activities()
            raise
        resp = marked_raised(without_error_prefix(with_build_times(resp, start, int(time.time()))))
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
        return resp, None if clock.log_file is None else bytes(clock.log_file)

    async def _while_the_builder_answers[R](self, build: QueuedBuild, store: T, call: Callable[[], Awaitable[R]]) -> R:
        """*call*, or `BuilderGone` once *build* is silent and *store* does not answer a fresh handshake.

        NIX-DEVIATION (#27): `Worker::waitForInput` at `worker.cc:499-501`
        ends a silent build only at `max-silent-time`, and then fails it. A
        builder whose SSH answers keepalives while its daemon hangs held 48
        builds for 55 min (nixidae/nixidae#1063). Silence alone is no proof:
        a busy builder compiles for minutes with no output, and its health
        stream stalls too. So pynixd asks the daemon for a new session, and
        moves the build to another store only when that fails. To reverse
        it, measure a build moved off a builder that would have finished it.
        """
        gone: list[str] = []
        result: list[R] = []
        try:
            async with anyio.create_task_group() as tg:

                async def run() -> None:
                    result.append(await call())
                    tg.cancel_scope.cancel()

                tg.start_soon(self._watch_silence, build, store, tg.cancel_scope, gone)
                tg.start_soon(run)
        except BaseExceptionGroup as group:
            # The watcher never raises: the one error is the call's, and a caller matches it by its class.
            if len(group.exceptions) == 1:
                raise group.exceptions[0] from None
            raise
        if gone:
            log.warning("builder_gone", build_id=build.build_id, store_id=store.store_id, error=gone[0])
            raise BuilderGone(
                f"{store.store_id} sent nothing for {self.silent_build_probe:g} s"
                f" and did not answer a new session: {gone[0]}"
            )
        return result[0]

    async def _watch_silence(self, build: QueuedBuild, store: T, scope: anyio.CancelScope, gone: list[str]) -> None:
        """Ask *store* for a handshake each time *build* is silent for `silent_build_probe`; cancel *scope* when it fails."""
        answered_at = time.monotonic()
        while True:
            heard = max(answered_at, build.last_output_at or answered_at)
            if (left := heard + self.silent_build_probe - time.monotonic()) > 0:
                await anyio.sleep(left)
                continue
            try:
                with anyio.fail_after(self.handshake_timeout):
                    await store.answer_handshake()
            except Exception as e:
                gone.append(error_text(e))
                scope.cancel()
                return
            answered_at = time.monotonic()

    async def post_build_hook_here(
        self, build: QueuedBuild, store: S, resp: BuildDerivationResponse
    ) -> BuildDerivationResponse:
        """*resp*, failed when the local post-build hook fails after a build on a builder.

        `buildWithHook` runs the hook locally once the outputs are valid (`derivation-building-goal.cc:765`),
        and the builder runs its own as well. `build-remote-input-addressed.sh:35` counts both. The local
        goal never sees the builder's status, so an `ALREADY_VALID` answer runs the hook too.
        """
        if store is self.local_builder or self.here is None or not result_succeeded(resp.result):
            return resp
        failed = await self.here.post_build_hook_after(
            build.request, build.options, output_paths(build, resp), build.post_log_and_fanout
        )
        if failed is None:
            return resp
        return resp.model_copy(update={"result": failure(failed)})

    async def keep_log(self, build: QueuedBuild, text: bytes | None) -> None:
        """Write the log of a build on a builder to the local store, as Nix's build hook does; `None` writes none."""
        if text is None:
            return
        try:
            # The base name, as `AddBuildLog` carries it (`daemon.cc:1013`).
            await self._add_build_log(StorePath(build.request.drv_path).name, text)
        except Exception:
            # `LogFile` failing ends Nix's goal; pynixd keeps the build, which has its outputs.
            log.warning("build_log_not_kept", build_id=build.build_id, exc_info=True)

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

    async def record_the_build_trace(self, build: QueuedBuild, resp: BuildDerivationResponse) -> None:
        """Register each output of the derivation it built in the local store, wherever it built.

        `DerivationBuildingGoal::checkPathValidity` (`derivation-building-goal.cc:1329`) does this after every
        build, a remote one included. A Nix 2.35 client resolves a derivation with content-addressed inputs itself
        and asks for the realisation of the resolved one (`resolveDerivation`, `outputs-query.cc`). The store that
        built it held that realisation, and the local store did not: "cannot operate on output 'out' of the unbuilt
        derivation". nixidae/nixidae#1719.

        No signatures: a builder signed under its own key shape, which may not be this store's.
        """
        derivation = build.request.derivation
        if not result_succeeded(resp.result) or derivation.has_impure or not self.ca_derivations():
            return
        paths = derivation.output_paths()
        for name, realisation in resp.result.realised_outputs().items():
            if realisation.out_path:
                paths[name] = StorePath(str(realisation.out_path)).with_store_prefix()
        paths = {name: path for name, path in paths.items() if path}
        try:
            valid = await self.local.query_valid_paths(paths.values())
        except BackendError as e:
            log.warning("build_trace_not_recorded", build_id=build.build_id, error=error_text(e))
            return
        hashes = from_basic_derivation(derivation).hash_derivation_modulo(mask_outputs=True)
        drv_path = build.request.drv_path
        for name, path in paths.items():
            key = DrvOutput(drv_hash=f"sha256:{hashes[name]}", output_name=name)
            if path not in valid or await self.local.find_realisation(key, drv_path, by_path=False) is not None:
                continue
            try:
                await self.local.register_drv_output(Realisation(id=key, out_path=path), StorePath(str(drv_path)))
            except BackendError as e:
                log.warning("build_trace_not_recorded", build_id=build.build_id, error=error_text(e))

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
        `_build_remote`'s.
        """
        # After the pull, so the record holds the pull's cost, and before
        # the pull's error, so a failed pull keeps the rest. Issue #12.
        await self._record_observation(build, resp)
        if pull_error is not None:
            raise pull_error
        all_output_paths = output_paths(build, resp)
        # The outputs alone: the pull brings their closure, which pynixd did
        # not build. A client's own builder signs nothing with pynixd's key.
        signer = self._signer()
        if signer is not None and charged is not self.local_builder and not charged.session_only:
            await signer.sign_pulled(all_output_paths)
        # After the pull, and not before it: `_ensure_opaque` answers success
        # for a path named here, and a failed pull left nothing local to serve.
        for path in all_output_paths:
            self.output_locations[str(path)] = source

    async def _pull_with_retries(
        self, build: QueuedBuild, store: T, paths: StorePathSet, only: frozenset[StorePath] | None = None
    ) -> int:
        """The pull, tried again when it fails: the build succeeded, and one dropped stream is no reason to fail it.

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
                return await self._pull_outputs(store, paths, only)
            except Exception as e:
                if attempt >= _PULL_ATTEMPTS:
                    raise
                log.warning(
                    "output_pull_retrying",
                    build_id=build.build_id,
                    store_id=store.store_id,
                    attempt=attempt,
                    error=error_text(e),
                )
                await anyio.sleep(self.pull_backoff * 2 ** (attempt - 1))
                attempt += 1
                current = self._current(store.store_id)
                if current is not None:
                    store = current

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

        Every success, `ALREADY_VALID` included: a build that built nothing
        measures what delegating it cost. The estimator reads `BUILT` alone.
        nixidae/nixidae#1001.
        """
        observation = build.observation
        records = self._records()
        if records is None or observation is None:
            return
        observation.status = int(resp.result.status)
        observation.cpu_user_us = resp.result.cpu_user.value if resp.result.cpu_user else None
        observation.cpu_system_us = resp.result.cpu_system.value if resp.result.cpu_system else None
        if (used := resp.result.resources).measured:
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
        identity = identity_of(build.request.derivation)
        observation_id = await records.record_build_observation(identity, observation)
        if build.placement is not None and observation_id is not None:
            self.trace.observed(build.placement, observation_id)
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
        out when the client forbids local builds (`--max-jobs 0`).

        A builder that a pool launches or a dynamic platform registers counts,
        for a build that has failed on fewer than `COMING_BUILDER_WAITS`
        stores: placement waits for it. sg1's pynixd-0 failed a build to the
        client 48 s before its first builder pod registered. nixidae/nixidae#1542.
        """
        fault = machine_fault(resp.result)
        if fault is None:
            return None
        platform = build.request.derivation.platform
        features = effective_required_features(build.request.derivation)
        local_forbidden = client_forbids_local(self.queue, build)
        untried = [
            other
            for other in self._stores().values()
            if other.store_id != store.store_id
            and (other.store_id == self.local_id or outside_the_session(other, build) is None)
            and other.store_id not in build.store_failures
            and not (other.store_id == self.local_id and local_forbidden)
            and other.supports_derivation(platform, features)
        ]
        coming = len(build.store_failures) < COMING_BUILDER_WAITS and self.builder_may_come(build, features)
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
        why = f":\n{error.rstrip()}" if error.strip() else ""
        await build.post_log_and_fanout(
            LogNext(text=f"pynixd: build failed on {store.store_id} ({fault}), retrying elsewhere{why}\n")
        )
        build.reset_for_retry(store.store_id, error or fault, elsewhere=True)
        self.trigger()

    async def prepare_build(self, build: QueuedBuild, store: T, conn: BuildConn) -> int:
        """Hold the inputs on the builder and send what it lacks; answer the NAR bytes sent.

        All operations that must happen before the build request is sent
        to the backend daemon.
        """
        self.strip_handled_features(build)

        # The builder substitutes first, and pynixd pushes only what no
        # substituter of the builder holds: a builder next to a cache pulls
        # from it, not over the link from this host. A failed substitution is
        # only a warning on the builder (`store-api.cc:758`), and the push
        # covers it. nixidae/nixidae#1074.
        input_srcs = build.request.derivation.input_srcs
        substitute = True
        if input_srcs:
            paths_to_check = {StorePath(path=str(p)) for p in input_srcs}
            await self.hold_inputs_on(conn, paths_to_check, build.input_closure)
            try:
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
        log.debug("build_sending_inputs", build_id=build.build_id, store_id=store.store_id, count=len(missing_paths))
        return await self.stream(
            self.local, store, missing_paths, peer_store_id=store.store_id, direction="out", substitute=substitute
        )

    async def hold_inputs_on(
        self, conn: BuildConn, inputs: set[StorePath], known: Mapping[StorePath, int] | None = None
    ) -> None:
        """Root the closure of *inputs* on the builder, for the build connection's life; *known* is that closure, if read.

        Before the validity check, as `copyPaths` in `src/libstore/store-api.cc`
        does: a path the builder holds and its collector deletes between the
        check and the copy is neither sent nor present, and the copy fails on
        it. The whole closure and not the inputs alone, because a root keeps
        alive only the closure of a path that is valid, and an input the
        builder lacks protects none of its references there. Issue #887.
        """
        if known is None:
            closure = await self.local.query_closure_with_info(inputs)
            known = {info.path: info.info.nar_size for info in closure}
        await add_temp_roots(conn, inputs | known.keys())

    async def _pull_outputs(self, store: T, paths: StorePathSet, only: frozenset[StorePath] | None = None) -> int:
        """Bring the outputs of a backend build into the local store, answering the NAR bytes moved.

        The local store has to hold the paths, and a record of where they came
        from is not enough. A client on a Unix socket never asks pynixd for a
        NAR: `UDSRemoteStore::narFromPath` calls `Store::narFromPath`, which
        reads the store directory through `LocalFSStore::getFSAccessor`. So
        `nix copy --from unix://...` of a backend-built path reported "path
        ... does not exist" and named the local store directory -- issue nixidae/nixidae#199.

        `ctx.output_locations` still holds, and it still answers for the
        clients that do use the wire, such as `ssh-ng://` and the HTTP cache.
        This is the transfer that path mapping cannot replace.

        One route, over the wire, for every backend. A second route copied the
        store directory and then the SQLite rows of the builder database
        straight into the local one, when both ends were a `LocalDBStore`.
        Issue nixidae/nixidae#197 removed it, and it was wrong in four ways:

        - No NAR was written and no hash was checked, so a truncated copy
          registered as valid.
        - The `Refs` copy carried only rows whose referrer was a new output,
          and inserted with `INSERT OR IGNORE ... SELECT`. A reference whose
          path had no row in the destination yet was dropped in silence.
        - It wrote into a running daemon's database behind that daemon's back.
        - It copied `ultimate` verbatim, which marked the local store as the
          builder of a path it never built. Nix sets `ultimate` in
          `unix/build/derivation-builder.cc` alone -- the local builder -- and
          clears it on every copy. A distributed build leaves `ultimate =
          false` in the store that receives the output, and the shortcut said
          `true`.

        `stream_paths_store_to_store` has none of those. It asks for the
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
        if only is not None:
            return await self.stream(store, self.local, paths, peer_store_id=store.store_id, direction="in", only=only)
        return await self.stream(store, self.local, paths, peer_store_id=store.store_id, direction="in")
