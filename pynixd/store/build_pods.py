"""A store whose every build is a Kubernetes pod of its own, which dials central and ends. nixidae/nixidae#1560, spike.

The scheduler places a build here like on any builder, up to the spec's
slots. The executor creates the pod (`Executor.build_in_pod`), whose Secret
holds a join ticket for this attempt alone (`pod_tokens.py`). The pod
registers at central's reverse acceptor (`pod_build.py`), and central builds
on it as on any reverse builder: the inputs, `BuildDerivation` with its log,
and the outputs, signed (pynixd/docs/design/build-pod-isolation.md).
"""

from __future__ import annotations

import contextlib
import dataclasses
import secrets
import time
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Final

import anyio
import asyncssh
import structlog

from nix_daemon_protocol.build_derivation import BuildDerivationResponse
from nix_daemon_protocol.build_result import BuildMode
from nix_daemon_protocol.derivation_output import OutputKind
from nix_daemon_protocol.ids import StoreId
from nix_daemon_protocol.query_valid_paths import QueryValidPathsRequest, QueryValidPathsResponse
from nix_daemon_protocol.store_dir import DEFAULT_STORE_DIR
from nix_daemon_protocol.store_path import StorePath
from pynixd_store.builder.capabilities import RECURSIVE_FEATURES
from pynixd_store.builder.runner import drv_refusal, planned_invocation

from ..build_grant import BuildGrant
from ..build_job import (
    JOB_NAME,
    KEY_NAME,
    CentralPart,
    Job,
    NestedJob,
    RunnerJob,
    wire_form,
)
from ..build_result import failure, result_succeeded
from ..exceptions import InfrastructureError, StoreRefuses
from ..pod_size import PodSize, size_pod
from ..provisioning.kubernetes import (
    BuildPodOwner,
    BuildPodWatch,
    FarmVolume,
    OwnerPod,
    PodPlacement,
    RunnerFill,
    RunnerPod,
    farm_route,
    first_placeable,
    node_selector,
    pod_tolerations,
    runner_pod,
    template_store_paths,
)
from ..provisioning.provider import ProviderError
from ..provisioning.ticket import JoinTicket
from .scheduled import ProbeState, ScheduledStore

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Awaitable, Callable
    from contextlib import AbstractAsyncContextManager

    from nix_daemon_protocol.build_derivation import BuildDerivationRequest
    from nix_daemon_protocol.set_options import SetOptionsRequest
    from nix_daemon_protocol.wire_ops import WireRequest
    from pynixd_store.drv_parser import Derivation

    from ..build_grant import Grants
    from ..config import BuildPodStoreSpec
    from ..connection import ClientConn, Connection
    from ..provisioning.kubernetes import KubernetesProvider
    from .pod_tokens import PodClaim, PodTokens
    from .reverse import ReverseStore

log = structlog.get_logger(__name__)

_DELETE_SECONDS: Final = 30.0
_SWEEP_RETRY_SECONDS: Final = 10.0
_FIXED_WEIGHT: Final = 0.3
"""How far one pod moves the store's fixed cost: the mean follows a cluster whose load changes."""
_POD_END_SECONDS: Final = 10.0
"""How long a broken pod connection waits for the pod's status, which says whether Kubernetes took the pod."""


FARM_ROOT_NAME: Final = "pynixd-build-inputs"
"""The name of the text path whose closure is a build pod's farm (`BuildPodFarmSpec`)."""


def farm_references(request: BuildDerivationRequest, template_paths: frozenset[str]) -> frozenset[str]:
    """What a build pod's farm must hold: the build's inputs, and every store path its template names."""
    inputs = {str(StorePath(str(path)).with_store_prefix()) for path in request.derivation.input_srcs}
    return frozenset(inputs) | template_paths


RUNNER_ROOT_NAME: Final = "pynixd-runner-inputs"
"""The name of the text path whose references' closure is a runner pod's own store."""


def runner_references(request: BuildDerivationRequest, shell: str | None) -> frozenset[str]:
    """What the runner's store holds the closure of, as Nix's sandbox does: the build's inputs, and the store path
    of its shell (`chroot-derivation-builder.cc:52`, `derivation-building-goal.cc:951`)."""
    inputs = {str(StorePath(str(path)).with_store_prefix()) for path in request.derivation.input_srcs}
    return frozenset(inputs | ({shell} if shell is not None else set()))


def farm_text(references: frozenset[str]) -> str:
    """The farm root's text: its references, one a line, so the same inputs make the same path."""
    return "".join(f"{path}\n" for path in sorted(references))


@dataclass(slots=True)
class PodTimes:
    """When central saw each step of one build pod, on `time.monotonic`'s clock."""

    asked: float
    created: float | None = None
    placed: float | None = None
    registered: float | None = None
    #: When the outputs were in, else when the attempt closed.
    ended: float | None = None

    def parts(self) -> dict[CentralPart, float]:
        """The seconds of each part central saw end."""
        spans = {
            CentralPart.CREATE: (self.asked, self.created),
            CentralPart.PLACE: (self.created, self.placed),
            CentralPart.REGISTER: (self.created, self.registered),
            CentralPart.TOTAL: (self.asked, self.ended),
        }
        return {part: end - start for part, (start, end) in spans.items() if start is not None and end is not None}

    def fixed(self) -> float | None:
        """What the pod cost before it could build: from central's ask to its registration.

        The rest is the generic path's: the ranking prices the copies from their bytes (`transfer_seconds`), and
        the build from its history.
        """
        if self.registered is None:
            return None
        return self.registered - self.asked

    def attributes(self) -> dict[str, float]:
        """The parts central saw and the fixed cost, as attributes of the build's attempt span."""
        seen = {f"pynixd.pod.central.{part}": seconds for part, seconds in self.parts().items()}
        fixed = self.fixed()
        return seen | ({"pynixd.pod.fixed": fixed} if fixed is not None else {})


def runner_refusal(request: BuildDerivationRequest) -> str | None:
    """Why a runner pod cannot build *request*: central writes the runner before the controller runs, so it
    refuses what the controller would. A repair or a check needs the outputs in the pod's store, which a farm
    does not give."""
    if request.build_mode != BuildMode.NORMAL:
        return "the runner container builds no repair or check"
    return drv_refusal(request.derivation)


def plain_pod_refusal(request: BuildDerivationRequest) -> str | None:
    """Why a build pod without a runner cannot build *request*. Only a runner pod keeps the pod's network for a
    fixed-output build (`NETWORK_ANNOTATION`); nixkube's NetworkPolicy gives every other build pod no egress, so
    a fetch there can only fail, and a failed build is not retried elsewhere. nixidae/nixidae#1694."""
    if any(output.kind is OutputKind.CA_FIXED for output in request.derivation.outputs.values()):
        return "a build pod without a runner has no network for a fixed-output build"
    return None


class PodUnplaced(InfrastructureError):
    """No node took the pod in `schedule_seconds`."""


class PodDisrupted(InfrastructureError):
    """Kubernetes took the pod for another, by preemption or eviction: the build goes back, and no store failed."""


def checked_result(request: BuildDerivationRequest, response: BuildDerivationResponse) -> BuildDerivationResponse:
    """The pod's result, or a failure when it realises what the derivation does not have, or too little.

    A pod says which path each output became, and central records that as the
    realisation. The grant let the pod add only the static outputs and
    content-addressed paths, so a floating output's path is one of those; this
    holds the names, and a static output to its own path. A success must name
    each floating output: central's check that the outputs arrived reads the
    paths from here, and with none it checks nothing.
    """
    static = request.derivation.output_paths()
    realised = response.result.realised_outputs()
    if result_succeeded(response.result):
        floating = {name for name in request.derivation.outputs if static.get(name, StorePath("")) == StorePath("")}
        if missing := sorted(name for name in floating if realised.get(name) is None or not realised[name].out_path):
            return response.model_copy(
                update={"result": failure(f"a build pod built, and realised no path for {', '.join(missing)}")}
            )
    for name, realisation in realised.items():
        if name not in request.derivation.outputs:
            return response.model_copy(update={"result": failure(f"a build pod realised {name}, no output of it")})
        known = static.get(name, StorePath(""))
        if realisation.out_path is None or known == StorePath(""):
            continue
        if StorePath(str(realisation.out_path)).with_store_prefix() != known:
            return response.model_copy(
                update={"result": failure(f"a build pod realised {name} as {realisation.out_path}, not {known}")}
            )
    return response


class BuildPodStore(ScheduledStore):
    def __init__(self, spec: BuildPodStoreSpec) -> None:
        super().__init__(spec)
        self.spec = spec
        self.grants: Grants | None = None
        """The context's; `Server` sets it, as the stores exist before the context does."""
        self.central_host_key: str | None = None
        """Central's SSH host key, which a recursive-nix pod pins; `Server` sets it when the SSH listener starts."""
        self.tokens: PodTokens | None = None
        """The reverse acceptor's joiner, which hands each pod's registration to its attempt; `Server` sets it."""
        self.acceptor_key: str | None = None
        """The reverse acceptor's public key, which each pod serves alone: its join ticket names it."""
        self.kubernetes: KubernetesProvider | None = None
        self.owner = BuildPodOwner(store=str(self.store_id), run=secrets.token_hex(4))
        self.template_paths: dict[str, frozenset[str]] = {}
        """By template, the store paths it names, which the farm of its pod holds; `arm` reads them."""
        self.runners: dict[str, RunnerPod | None] = {}
        """By template, its runner container; `arm` reads them."""

    def _learn_fixed(self, times: PodTimes) -> None:
        """Move the store's fixed cost, which the placement adds to each build here, toward this pod's."""
        fixed = times.fixed()
        if fixed is None:
            return
        old = self.setup_seconds
        self.setup_seconds = fixed if old is None else old + _FIXED_WEIGHT * (fixed - old)
        log.info("build_pod_fixed_seconds", store_id=self.store_id, pod=fixed, store=self.setup_seconds)

    async def sweep(self) -> None:
        """Delete the store's pods an earlier process left, once the API server answers.

        Their keys died with that process, so none can report. A server that a hand-over started never sweeps,
        as the old process still drains its builds. Pods of this run carry its own label, so a late sweep
        keeps them.
        """
        if self.kubernetes is None:
            return
        while True:
            try:
                left = await self.kubernetes.delete_left_build_pods(self.owner)
            except ProviderError as error:
                # The API server may come up after central (a cluster that runs central), and says nothing when.
                log.info("build_pods_sweep_waits", store_id=self.store_id, error=str(error))
                await anyio.sleep(_SWEEP_RETRY_SECONDS)
                continue
            if left:
                log.info("build_pods_left_deleted", store_id=self.store_id, pods=left)
            return

    async def arm(
        self,
        grants: Grants,
        host_key: str,
        kubernetes: KubernetesProvider,
        held: Callable[[set[StorePath]], Awaitable[set[StorePath]]],
        owner_pod: OwnerPod | None = None,
    ) -> None:
        """Take what the server has only once it runs: the grants, central's SSH host key, the provider, and
        central's own pod, which owns each build pod.

        A store whose pods take a farm refuses to start here, not at its first build: a template without the
        farm's volume, or a store path a template names that central cannot give a node, fails every build.
        *held* answers which paths central's store holds once it substituted them.
        """
        self.grants = grants
        self.central_host_key = host_key
        self.kubernetes = kubernetes
        self.owner = dataclasses.replace(self.owner, pod=owner_pod)
        templates = {name: kubernetes.build_pod_template(name) for name in self.spec.templates}
        try:
            self.runners = {name: runner_pod(template) for name, template in templates.items()}
        except ValueError as error:
            raise RuntimeError(f"store {self.store_id}: {error}") from error
        if self.spec.farm is None:
            return
        for template in templates.values():
            farm_route(template.pod, self.spec.farm.volume)
        paths = {name: template_store_paths(template) for name, template in templates.items()}
        wanted = frozenset().union(*paths.values())
        # Central fetches what its caches hold, as a node asks central for it next.
        valid = await held({StorePath(path) for path in wanted})
        if missing := sorted(wanted - {str(path.with_store_prefix()) for path in valid}):
            raise RuntimeError(
                f"store {self.store_id}: its templates name {', '.join(missing)}, which a farm needs"
                " and central's store and caches lack"
            )
        self.template_paths = paths

    async def pick_template(self) -> str:
        """The template of the next pod: the first a Ready node can take, by its `nodeSelector` and taints.

        `InfrastructureError` when no node can take any, so the build goes to another store. A pod made anyway
        waits for a node for ever (nixidae/nixidae#1560: sg1's only arm64 nodes are tainted), so one template is
        checked too.
        """
        if self.kubernetes is None:
            raise InfrastructureError(f"{self.store_id}: no Kubernetes settings for build pods")
        placements = []
        for name in self.spec.templates:
            template = self.kubernetes.build_pod_template(name)
            placements.append(PodPlacement(name, node_selector(template), pod_tolerations(template)))
        try:
            nodes = await self.kubernetes.ready_nodes()
        except ProviderError as error:
            raise InfrastructureError(f"{self.store_id}: {error}") from error
        picked = first_placeable(placements, nodes)
        if picked is None:
            raise InfrastructureError(
                f"{self.store_id}: no Ready node takes a pod of {self.spec.templates}: none matches the"
                " nodeSelector and tolerates its taints"
            )
        return picked

    @property
    def daemon_client(self) -> BuildPodStore:
        # What the scheduler places on; `Executor.build_in_pod` takes it before any connection is asked for.
        return self

    async def start(self, sync_paths: bool = True) -> None:
        del sync_paths
        await self.probe()

    async def probe(self) -> None:
        self.probe_state = ProbeState.PROBED
        self._probe_event.set()

    def _holds_nothing(self) -> InfrastructureError:
        # A pod's store lives only as long as its build; central has none to ask.
        return InfrastructureError(f"{self.store_id}: a build pod store holds no paths")

    async def create_conn(self) -> Connection:
        raise self._holds_nothing()

    async def call(
        self,
        request: WireRequest,
        client: ClientConn | None = None,
        suppress_last: bool = False,
        raise_on_error: bool = False,
        skip_probe: bool = False,
    ) -> Any:  # noqa: ANN401 -- the base class's signature
        raise self._holds_nothing()

    async def execute(
        self,
        request: WireRequest,
        client: ClientConn | None = None,
        suppress_last: bool = False,
        skip_probe: bool = False,
    ) -> Any:  # noqa: ANN401 -- the base class's signature
        if isinstance(request, QueryValidPathsRequest):
            return await self.query_valid_paths(request)
        raise self._holds_nothing()

    async def read_derivation(self, drv_store_path: StorePath | str) -> Derivation | None:
        return None

    async def is_valid_path(self, request: Any, client: Any = None, suppress_last: bool = False) -> Any:  # noqa: ANN401 -- the base class's
        raise self._holds_nothing()

    async def query_path_info(self, request: Any, client: Any = None, suppress_last: bool = False) -> Any:  # noqa: ANN401 -- the base class's
        raise self._holds_nothing()

    async def query_path_from_hash_part(self, request: Any, client: Any = None, suppress_last: bool = False) -> Any:  # noqa: ANN401 -- the base class's
        raise self._holds_nothing()

    async def query_valid_paths(self, request: Any, client: Any = None, suppress_last: bool = False) -> Any:  # noqa: ANN401 -- the base class's
        # A copy-in pod starts empty and central sends it every input, so the placement prices the whole
        # closure. A farm pod reads its inputs from the node, which central does not see: its price stays unknown.
        if self.spec.farm is None:
            return QueryValidPathsResponse(paths=set())
        raise self._holds_nothing()

    async def nar_from_path(self, request: Any, client: Any = None, suppress_last: bool = False) -> Any:  # noqa: ANN401 -- the base class's
        raise self._holds_nothing()

    async def answer_handshake(self) -> None:
        # Each pod dials central; there is nothing here to answer.
        return

    def build_conn(self, options: SetOptionsRequest | None = None) -> AbstractAsyncContextManager[Connection]:
        raise InfrastructureError(f"{self.store_id}: a build pod store has no connection")

    def transfer_conn(self, options: SetOptionsRequest | None = None) -> AbstractAsyncContextManager[Connection]:
        raise InfrastructureError(f"{self.store_id}: a build pod store has no connection")

    @contextlib.asynccontextmanager
    async def attempt(
        self,
        request: BuildDerivationRequest,
        farm_root: str | None = None,
        depth: int = 0,
        template: str | None = None,
        runner_root: str | None = None,
        size: PodSize | None = None,
        traceparent: str = "",
    ) -> AsyncIterator[PodAttempt]:
        """A pod for *request*, once it registered at central's reverse acceptor: its `ReverseStore`, which takes
        this build alone and which the scheduler never sees. The pod ends when the attempt does.

        The pod's Secret holds a `JoinTicket` whose token admits one registration, for this attempt alone; a
        `recursive-nix` build also gets a grant on central's SSH listener for its nested builds. *farm_root*,
        with the spec's `farm`, is the path the pod's `/nix` is a farm of: central holds it valid. *depth* is the
        build's in recursive Nix, which picks the pod's PriorityClass. *template* is what `pick_template` gave;
        `None`: the first. *runner_root*, for a runner template, makes the runner's own store
        (`runner_references`). *size* gives the build's cores and the pod's requests. *traceparent* is the build
        attempt's, which nixkube's spans of the pod's volume join.
        """
        if size is None:
            size = size_pod(cores=self.spec.pod_cores, memory_bytes=None, model=None, cores_used=None)
        template = template or self.spec.templates[0]
        runner = self.runners.get(template)
        refused = runner_refusal(request) if runner is not None else plain_pod_refusal(request)
        if refused is not None:
            raise StoreRefuses(f"{self.store_id}: {refused}")
        if runner is not None and self.spec.farm is not None and runner_root is None:
            raise InfrastructureError(f"{self.store_id}: a runner pod's farm needs the runner's own store")
        if self.tokens is None or self.acceptor_key is None or self.kubernetes is None:
            raise InfrastructureError(f"{self.store_id}: no reverse acceptor or no Kubernetes settings for build pods")
        fill: RunnerFill | None = None
        runner_job: RunnerJob | None = None
        if runner is not None:
            runner_job = RunnerJob(build_cores=size.cores, impure_env=self.spec.runner_impure_env)
            drv = request.derivation
            fill = RunnerFill(
                container=runner.container,
                invocation=planned_invocation(
                    StorePath(str(request.drv_path)),
                    drv,
                    store_dir=DEFAULT_STORE_DIR,
                    build_cores=runner_job.build_cores,
                    impure_env=runner_job.impure_env,
                ),
                network=any(o.kind is OutputKind.CA_FIXED for o in drv.outputs.values()),
                launched=runner.launched,
            )
        name = f"pynixd-build-{StorePath(str(request.drv_path)).hash_part()[:12]}-{secrets.token_hex(3)}"
        nested: NestedJob | None = None
        secret: dict[str, str] = {}
        public: str | None = None
        if RECURSIVE_FEATURES & request.derivation.required_system_features:
            if self.grants is None or self.central_host_key is None:
                raise InfrastructureError(f"{self.store_id}: a recursive-nix build pod needs central's SSH listener")
            key = asyncssh.generate_private_key("ssh-ed25519")
            public = key.export_public_key().decode()
            # A floating output has no path yet: the grant takes it as a content-addressed path.
            paths = request.derivation.output_paths()
            outputs = frozenset(str(path) for path in paths.values() if path != StorePath(""))
            self.grants.grant(
                public, BuildGrant(drv_path=str(request.drv_path), outputs=outputs, request=await wire_form(request))
            )
            nested = NestedJob(
                central_host=self.spec.central_host,
                central_port=self.spec.central_port,
                central_host_key=self.central_host_key,
            )
            secret[KEY_NAME] = key.export_private_key().decode()
        farm = (
            FarmVolume(
                volume=self.spec.farm.volume,
                root=farm_root,
                systems=frozenset(self.spec.systems or ()),
                runner_root=runner_root,
                runner_paths=runner_references(request, runner.shell) if runner is not None else frozenset(),
            )
            if self.spec.farm is not None and farm_root is not None
            else None
        )
        priority = self.spec.priority_class(depth)
        times = PodTimes(asked=time.monotonic())
        watch = BuildPodWatch(self.spec.container)
        try:
            with self.tokens.expect(StoreId(f"{self.store_id}/{name}")) as (token, claim):
                ticket = JoinTicket(
                    token=token,
                    acceptor_host=self.spec.central_host,
                    acceptor_port=self.spec.reverse_port,
                    controller_key=self.acceptor_key,
                )
                job = Job(ticket=ticket, runner=runner_job, build_cores=size.cores, nested=nested)
                secret[JOB_NAME] = job.model_dump_json()
                with self.kubernetes.watching(name, watch):
                    await self.kubernetes.start_build_pod(
                        template,
                        name,
                        self.owner,
                        secret,
                        farm,
                        priority_class=priority,
                        runner=fill,
                        size=size,
                        traceparent=traceparent,
                    )
                    times.created = time.monotonic()
                    log.info(
                        "build_pod_started",
                        pod=name,
                        drv=str(request.drv_path),
                        depth=depth,
                        priority_class=priority,
                        template=template,
                        cores=size.cores,
                        cpu_millis=size.cpu_millis,
                        memory_bytes=size.memory_bytes,
                        cpu_source=size.cpu_source,
                        memory_source=size.memory_source,
                        recursive=nested is not None,
                    )
                    store = await self._registered(name, watch, claim, times)
                    try:
                        # The store's loops (keepalive, health) live in its `async with`, which closes it too.
                        async with store:
                            yield PodAttempt(name, store, watch, times)
                    except Exception as error:
                        if isinstance(error, PodDisrupted):
                            raise
                        # The connection breaks before the pod's status says why.
                        with anyio.move_on_after(_POD_END_SECONDS):
                            await watch.ended.wait()
                        end = watch.end
                        if end is not None and end.disrupted:
                            raise PodDisrupted(f"build pod {name}: {end.cause}") from error
                        raise
                    finally:
                        if times.ended is None:
                            times.ended = time.monotonic()
            self._learn_fixed(times)
        except ProviderError as error:
            raise InfrastructureError(str(error)) from error
        finally:
            if public is not None and self.grants is not None:
                self.grants.revoke(public)
            # A pod left behind ends at its template's `activeDeadlineSeconds`.
            with (
                anyio.CancelScope(shield=True),
                anyio.move_on_after(_DELETE_SECONDS),
                contextlib.suppress(ProviderError),
            ):
                await self.kubernetes.terminate(name)

    async def _registered(self, name: str, watch: BuildPodWatch, claim: PodClaim, times: PodTimes) -> ReverseStore:
        """The pod's store once it registered; `PodUnplaced`, `PodDisrupted` or `InfrastructureError` for a pod that
        no node took, that ended, or that did not register in `register_seconds` from its placement."""
        with anyio.move_on_after(self.spec.schedule_seconds):
            await watch.placed.wait()
            times.placed = time.monotonic()
        watch.unplaced(self.spec.schedule_seconds)
        async with anyio.create_task_group() as tg:

            async def ended() -> None:
                await watch.ended.wait()
                tg.cancel_scope.cancel()

            tg.start_soon(ended)
            with anyio.move_on_after(self.spec.register_seconds):
                await claim.arrived.wait()
            tg.cancel_scope.cancel()
        if claim.store is not None:
            times.registered = time.monotonic()
            return claim.store
        end = watch.end
        if watch.never_placed and end is not None:
            raise PodUnplaced(f"build pod {name}: {end.cause}")
        if end is not None:
            fault = PodDisrupted if end.disrupted else InfrastructureError
            raise fault(f"build pod {name}: {end.cause} with exit {end.exit_code} before it registered")
        raise InfrastructureError(f"build pod {name}: no registration in {self.spec.register_seconds:g} s")


@dataclass(frozen=True, slots=True)
class PodAttempt:
    """A registered build pod: central builds on *store* as on any reverse builder."""

    name: str
    store: ReverseStore
    watch: BuildPodWatch
    times: PodTimes

    def disrupted(self) -> bool:
        """Kubernetes took the pod for another: a failure on its store is no failure of the build or the store."""
        end = self.watch.end
        return end is not None and end.disrupted
