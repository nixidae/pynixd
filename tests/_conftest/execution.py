"""Fakes of what execution reads, held to the Protocols of `pynixd/execution.py`.

A test passes them with no cast, so the type checker fails a fake that lacks
a member execution reads. nixidae/nixidae#1246.
"""

from __future__ import annotations

import contextlib
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Final, Literal, cast

from nix_daemon_protocol.ids import LOCAL_STORE_ID, StoreId
from nix_daemon_protocol.signature import Signature
from pynixd.builders import RemoteBuild
from pynixd.config import StoreRankingSettings
from pynixd.execution import Executor
from pynixd.provisioning.kubernetes import BuildPodWatch
from pynixd.reach import Reach
from pynixd.serde import (
    BasicDerivation,
    BuildDerivationRequest,
    BuildDerivationResponse,
    BuildMode,
    BuildResult,
    BuildResultStatus,
    DerivationOutput,
    DrvOutput,
    QueryValidPathsRequest,
    QueryValidPathsResponse,
    Realisation,
)
from pynixd.store.build_pods import PodAttempt, PodTimes
from pynixd_store.builder.settings import BuildSettings, NotBuiltHere
from pynixd_store.store_path import StorePath
from tests._conftest.placement import FakeConn as FakeConn, FakeStore

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Awaitable, Callable, Iterable, Mapping

    import anyio
    from anyio.abc import TaskGroup

    from nix_daemon_protocol.context import LogSink
    from nix_daemon_protocol.drv_output import DrvOutput
    from nix_daemon_protocol.logs import LogMessage
    from nix_daemon_protocol.path_info import UnkeyedValidPathInfo
    from nix_daemon_protocol.realisation import Realisation
    from nix_daemon_protocol.valid_path_info import ValidPathInfo
    from nix_daemon_protocol.wire_ops import WireRequest
    from pynixd.build_queue import BuildQueue, QueuedBuild
    from pynixd.connection import ClientConn
    from pynixd.execution import Answers, BuildConn, Builder, Pods, Sandbox, SandboxTarget, Streams, Talks
    from pynixd.serde import SetOptionsRequest
    from pynixd.service import StoreService
    from pynixd.staging import Staged
    from pynixd.store.transfer import CopyTimes
    from pynixd_store.build_stats import BuildObservation, DerivationIdentity
    from pynixd_store.drv_parser import Derivation


class FakeLocal:
    """The local store: it holds *infos*, and answers every closure query with all of them."""

    def __init__(
        self,
        infos: Iterable[ValidPathInfo] = (),
        derivations: Mapping[str, Derivation] | None = None,
        derivers: Mapping[str, set[str]] | None = None,
    ) -> None:
        self.store_id = LOCAL_STORE_ID
        self.infos = list(infos)
        self.derivations = dict(derivations or {})
        self.derivers = dict(derivers or {})
        """By output path, the `.drv` files `queryValidDerivers` answers."""
        self.realisations: dict[DrvOutput, Realisation] = {}

    async def read_derivation(self, drv_store_path: StorePath | str) -> Derivation | None:
        return self.derivations.get(str(drv_store_path))

    async def query_valid_derivers(self, path: StorePath) -> set[StorePath]:
        return {StorePath(path=p) for p in self.derivers.get(str(path), set())}

    async def query_valid_paths(
        self, paths: Iterable[StorePath], *, substitute: bool = False, logs: ClientConn | None = None
    ) -> set[StorePath]:
        del substitute, logs
        held = {info.path for info in self.infos}
        return {path for path in paths if path in held}

    async def query_closure_with_info(self, paths: Iterable[StorePath]) -> list[ValidPathInfo]:
        del paths
        return list(self.infos)

    async def register_drv_output(
        self, realisation: Realisation, drv_path: StorePath, *, check_sigs: bool = True
    ) -> None:
        del drv_path, check_sigs
        known = self.realisations.get(realisation.id)
        before = [] if known is None else known.signatures  # as `registerDrvOutput` merges them
        merged = list(dict.fromkeys([*before, *realisation.signatures]))
        self.realisations[realisation.id] = realisation.model_copy(update={"signatures": merged})

    async def find_realisation(self, key: DrvOutput, drv_path: StorePath, *, by_path: bool) -> Realisation | None:
        del drv_path, by_path
        return self.realisations.get(key)


class FakeRoots:
    """Temporary roots that hold every path, or none when *holds* is false."""

    def __init__(self, *, holds: bool = True) -> None:
        self.holds = holds
        self.paths: list[str] = []
        self.closed = False

    async def add(self, path: str | StorePath) -> bool:
        self.paths.append(str(path))
        return self.holds

    async def close(self) -> None:
        self.closed = True


class FakeEngine:
    def __init__(self, roots: FakeRoots) -> None:
        self.roots = roots

    def temp_roots(self) -> FakeRoots:
        return self.roots


class FakeRecords:
    """Keeps each observation a build records."""

    def __init__(self) -> None:
        self.observations: list[BuildObservation] = []

    async def record_build_observation(self, identity: DerivationIdentity, observation: BuildObservation) -> int | None:
        del identity
        self.observations.append(observation)
        return len(self.observations)


SIGNATURE: Final = Signature("fake:AAAA")
"""What a :class:`FakeSandbox` signs each realisation with."""


@dataclass
class FakeSandbox:
    """A local store pynixd's builder builds into, and that builder (`target` is itself); *build* answers each build."""

    store_id: StoreId = LOCAL_STORE_ID
    build: Callable[[], Awaitable[BuildDerivationResponse]] | None = None
    during: Callable[[Callable[[LogMessage], Awaitable[None]]], Awaitable[None]] | None = None
    """Runs with the build's log sink before `build` answers: a build that prints as it runs."""
    settings: BuildSettings | None = None
    hook_failure: str | None = None
    hook_set: bool = False
    """Whether a post-build hook is configured (`PostBuildHook.configured`)."""
    db: FakeRecords = field(default_factory=FakeRecords)
    roots: FakeRoots = field(default_factory=FakeRoots)
    hooks: list[set[StorePath]] = field(default_factory=list)
    signed: list[set[StorePath]] = field(default_factory=list)
    expected: list[dict[str, UnkeyedValidPathInfo | None]] = field(default_factory=list)
    """The infos that each of :attr:`signed` had to match."""
    cannot_sign: bool = False
    services: list[StoreService | None] = field(default_factory=list)
    """The service each build went with."""

    @property
    def engine(self) -> FakeEngine:
        return FakeEngine(self.roots)

    @property
    def target(self) -> FakeSandbox:
        return self

    async def query_valid_paths(
        self, paths: Iterable[StorePath], *, substitute: bool = False, logs: ClientConn | None = None
    ) -> set[StorePath]:
        del paths, substitute, logs
        return set()

    async def query_closure_with_info(self, paths: Iterable[StorePath]) -> list[ValidPathInfo]:
        del paths
        return []

    async def register_drv_output(
        self, realisation: Realisation, drv_path: StorePath, *, check_sigs: bool = True
    ) -> None:
        del realisation, drv_path, check_sigs

    async def read_derivation(self, drv_store_path: StorePath | str) -> Derivation | None:
        del drv_store_path
        return None

    async def query_valid_derivers(self, path: StorePath) -> set[StorePath]:
        del path
        return set()

    async def find_realisation(self, key: DrvOutput, drv_path: StorePath, *, by_path: bool) -> Realisation | None:
        del key, drv_path, by_path
        return None

    async def local_build_settings(
        self, request: BuildDerivationRequest, options: SetOptionsRequest | None
    ) -> BuildSettings | NotBuiltHere:
        del request, options
        return NotBuiltHere("the test's sandbox builds nothing") if self.settings is None else self.settings

    async def build_here(
        self,
        request: BuildDerivationRequest,
        settings: BuildSettings,
        on_log: Callable[[LogMessage], Awaitable[None]],
        verbosity: int,
        service: StoreService | None,
    ) -> BuildDerivationResponse:
        del request, settings, verbosity
        self.services.append(service)
        if self.build is None:
            raise AssertionError("the sandbox was not asked to build")
        if self.during is not None:
            await self.during(on_log)
        return await self.build()

    async def after(
        self,
        request: BuildDerivationRequest,
        options: SetOptionsRequest | None,
        out_paths: Iterable[StorePath],
        on_log: Callable[[LogMessage], Awaitable[None]],
    ) -> str | None:
        del request, options, on_log
        self.hooks.append(set(out_paths))
        return self.hook_failure

    async def sign_pulled(
        self, out_paths: Iterable[StorePath], /, *, expected: Mapping[str, UnkeyedValidPathInfo | None] | None = None
    ) -> None:
        self.signed.append(set(out_paths))
        self.expected.append(dict(expected or {}))

    async def sign_built(self, realisations: Iterable[Realisation], drv_path: StorePath) -> list[Realisation]:
        del drv_path
        if self.cannot_sign:
            raise OSError("no key file")
        return [each.model_copy(update={"signatures": [SIGNATURE]}) for each in realisations]

    async def configured(self, options: SetOptionsRequest | None) -> bool:
        del options
        return self.hook_set


class FakePods:
    """A pod builder whose pod registers at once and answers *answer*, or whose attempt raises *raises*.

    *during* sends the pod's log messages before it answers.
    """

    def __init__(
        self,
        store_id: StoreId,
        answer: Callable[[WireRequest], Awaitable[Any]] | None = None,
        *,
        raises: Exception | None = None,
        during: Callable[[LogSink], Awaitable[None]] | None = None,
    ) -> None:
        self.store_id = store_id
        self.answer = answer or answering(BuildResultStatus.BUILT)
        self.raises = raises
        self.during = during
        self.pods: list[FakeStore] = []
        self.staged: list[Staged | None] = []

    @contextlib.asynccontextmanager
    async def pod_for(self, build: QueuedBuild, staged: Staged | None = None) -> AsyncIterator[PodAttempt]:
        del build
        self.staged.append(staged)
        if self.raises is not None:
            raise self.raises
        pod = FakeStore(StoreId(f"{self.store_id}/pynixd-build-0"))
        pod.conn.answer = self.answer
        pod.conn.during = self.during
        self.pods.append(pod)
        yield PodAttempt("pynixd-build-0", cast("Any", pod), BuildPodWatch("pynixd"), PodTimes(asked=0.0))


type End = FakeStore | FakeLocal | FakeSandbox


@dataclass(frozen=True)
class Transfer:
    src: End
    dst: End
    paths: frozenset[StorePath]
    substitute: bool
    admit: Callable[[ValidPathInfo], bool] | None = None


class Streamed:
    """Records each transfer and copies nothing; the first *fail_first* raise as a dropped stream."""

    def __init__(self, events: list[str] | None = None, *, fail_first: int = 0, error: Exception | None = None) -> None:
        self.calls: list[Transfer] = []
        self.events = events
        self.fail_first = fail_first
        self.error = error or EOFError("0 bytes read on a total of 1668838416 expected bytes")
        self.before: Callable[[], None] | None = None
        """Runs as each copy starts, to look at what holds then."""

    async def __call__(
        self,
        src: End,
        dst: End,
        paths: Iterable[StorePath],
        cancel_event: anyio.Event | None = None,
        *,
        peer_store_id: str | None = None,
        direction: Literal["in", "out", "through"] | None = None,
        substitute: bool = False,
        admit: Callable[[ValidPathInfo], bool] | None = None,
        times: CopyTimes | None = None,
    ) -> int:
        del cancel_event, peer_store_id, direction, times
        self.calls.append(Transfer(src, dst, frozenset(paths), substitute, admit))
        if self.before is not None:
            self.before()
        if self.events is not None:
            self.events.append("copy")
        if len(self.calls) <= self.fail_first:
            raise self.error
        return 0


class Logs:
    """The build logs `keep_log` writes, by derivation name."""

    def __init__(self, *, fails: bool = False) -> None:
        self.written: list[tuple[str, bytes]] = []
        self.fails = fails

    async def __call__(self, name: str, text: bytes) -> None:
        if self.fails:
            raise OSError("no room for the log")
        self.written.append((name, text))


def _conforms(
    store: FakeStore, local: FakeLocal, conn: FakeConn, streamed: Streamed, sandbox: FakeSandbox, pods: FakePods
) -> tuple[Builder, Talks, Answers, BuildConn, Streams[End], Sandbox[FakeSandbox], SandboxTarget, Pods]:
    """Never called. A fake that lacks a member fails `checks.types` here, and the error names the member."""
    return store, store, local, conn, streamed, sandbox, sandbox, pods


def starts_in(tg: TaskGroup) -> Callable[..., bool]:
    """A `QueuedBuild`'s `start_sender` for a build made outside a queue: its senders run in *tg*."""

    def start(*args: Any) -> bool:
        tg.start_soon(*args)
        return True

    return start


def log_bytes(build: QueuedBuild) -> bytes:
    """Every log message *build* fanned out, as its subscribers receive them."""
    return build.log_bytes()


def sandbox_settings() -> BuildSettings:
    """What pynixd's builder reads from an empty `nix.conf` on this system."""
    return BuildSettings.from_nix_config({}, {"system": "x86_64-linux"})


def request(
    name: str, platform: str = "x86_64-linux", input_srcs: Iterable[str] = (), outputs: Mapping[str, str] | None = None
) -> BuildDerivationRequest:
    return BuildDerivationRequest(
        drv_path=StorePath(path=f"/nix/store/{name:0>32}-{name}.drv"),
        derivation=BasicDerivation(
            platform=platform,
            builder="/bin/sh",
            input_srcs={StorePath(path=p) for p in input_srcs},
            outputs={k: DerivationOutput(path=v) for k, v in (outputs or {}).items()},
        ),
        build_mode=BuildMode.NORMAL,
    )


async def queued(
    queue: BuildQueue,
    name: str = "x",
    *,
    platform: str = "x86_64-linux",
    options: SetOptionsRequest | None = None,
    builders: frozenset[StoreId] | None = None,
    input_srcs: Iterable[str] = (),
    outputs: Mapping[str, str] | None = None,
) -> QueuedBuild:
    """A build in *queue*, as a client's `BuildDerivation` enqueues it."""
    build_id, _ = await queue.enqueue(
        request(name, platform, input_srcs=input_srcs, outputs=outputs), options=options, reach=Reach(builders)
    )
    return queue.by_id[build_id]


class Triggers:
    """Counts the scheduling passes execution asks for."""

    def __init__(self, events: list[str] | None = None) -> None:
        self.count = 0
        self.events = events

    def __call__(self) -> None:
        self.count += 1
        if self.events is not None:
            self.events.append("trigger")


def fake_executor(
    queue: BuildQueue,
    stores: Mapping[StoreId, FakeStore],
    *,
    local: FakeLocal | None = None,
    here: FakeSandbox | None = None,
    sandboxes: Mapping[StoreId, FakeSandbox] | None = None,
    pods: Mapping[StoreId, Pods] | None = None,
    settings: StoreRankingSettings | None = None,
    trigger: Triggers | None = None,
    stream: Streamed | None = None,
    logs: Logs | None = None,
    output_locations: dict[str, StoreId] | None = None,
    silent_build_probe: float = 600.0,
    beat_silence: float = 180.0,
    handshake_timeout: float = 60.0,
    builder_may_come: Callable[[QueuedBuild, set[str]], bool] = lambda _build, _features: False,
) -> Executor[FakeStore, FakeStore, FakeLocal, FakeSandbox]:
    """An executor over fake stores. The local builder is `stores["local"]`, or a fresh one."""
    local = local or FakeLocal()
    streamed = stream or Streamed()
    local_builder = stores.get(LOCAL_STORE_ID) or FakeStore(LOCAL_STORE_ID)
    return Executor(
        queue=queue,
        local=local,
        local_builder=local_builder,
        talks=lambda store: store,
        post_build_hook=here,
        sandbox=lambda store: here if store is local_builder else (sandboxes or {}).get(store.store_id),
        pods=lambda store: (pods or {}).get(store.store_id),
        stores=lambda: stores,
        settings=settings or StoreRankingSettings(),
        trigger=trigger or Triggers(),
        stream=streamed,  # type: ignore[arg-type]  # zuban-bug: a union type argument fails a callable Protocol; mypy accepts the call
        remote=RemoteBuild(
            local=local,
            stream=streamed,  # type: ignore[arg-type]  # zuban-bug: as above
            current=lambda store_id: stores.get(store_id),
            strip_handled_features=lambda _build: None,
            pull_backoff=0.0,
            silent_build_probe=silent_build_probe,
            beat_silence=beat_silence,
            handshake_timeout=handshake_timeout,
            holds=queue.holds,
        ),
        marks=lambda: None,
        records=lambda: None if here is None else here.db,
        signer=lambda: here,
        add_build_log=logs or Logs(),
        output_locations={} if output_locations is None else output_locations,
        builder_may_come=builder_may_come,
    )


def answering(status: BuildResultStatus, *, realised: str | None = None) -> Callable[[WireRequest], Awaitable[Any]]:
    """A builder's answer to `BuildDerivation`: *status*, with *realised* as the output a CA build produced.

    It holds each path that it is asked about.
    """
    built = (
        {}
        if realised is None
        else {
            f"sha256:{'0' * 64}!out": Realisation(id=DrvOutput(f"sha256:{'0' * 64}!out"), out_path=StorePath(realised))
        }
    )

    async def answer(request: WireRequest) -> BuildDerivationResponse | QueryValidPathsResponse:
        if isinstance(request, QueryValidPathsRequest):
            return QueryValidPathsResponse(paths=set(request.paths))
        return BuildDerivationResponse(result=BuildResult(status=int(status), built_outputs=built))

    return answer
