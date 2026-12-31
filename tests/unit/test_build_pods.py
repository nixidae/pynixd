"""A build pod store comes from its spec, and refuses what it cannot answer. nixidae/nixidae#1560, spike."""

from __future__ import annotations

import contextlib
import os
import re
from pathlib import Path
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, Final, cast

import pytest

from nix_daemon_protocol.build_derivation import BuildDerivationRequest, BuildDerivationResponse
from nix_daemon_protocol.build_result import BuildMode, BuildResult, BuildResultStatus
from nix_daemon_protocol.derivation_output import DerivationOutput
from nix_daemon_protocol.is_valid_path import IsValidPathRequest
from nix_daemon_protocol.store_path import StorePath
from nix_daemon_protocol.unkeyed_realisation import UnkeyedRealisation
from pynixd.build_job import CENTRAL_SECONDS, CentralPart, read_seconds, seconds_line
from pynixd.build_queue import BuildQueue
from pynixd.builders import PodBuilder
from pynixd.config import (
    BuildPodFarmSpec,
    BuildPodStoreSpec,
    KubernetesSettings,
    KubernetesTemplateSettings,
    ProvisioningSettings,
    PynixdSettings,
    StoreRankingSettings,
    StoreSpec,
)
from pynixd.exceptions import InfrastructureError
from pynixd.placement import store_setup_seconds
from pynixd.pod_build import _own_home
from pynixd.pod_size import size_pod
from pynixd.provisioning.kubernetes import (
    BUILD_STORE_LABEL,
    RUNNER_STORE_ATTRIBUTE,
    SAFE_TO_EVICT,
    STORE_VOLUME_ANNOTATION,
    TRACEPARENT_ANNOTATION,
    TRACEPARENT_ATTRIBUTE,
    BuildPodEnd,
    BuildPodOwner,
    BuildPodWatch,
    FarmRoute,
    FarmVolume,
    KubernetesProvider,
    OwnerPod,
    PodPlacement,
    ReadyNode,
    RunnerFill,
    build_pod_manifest,
    build_store_label,
    farm_route,
    first_placeable,
    pod_end,
    quantity_bytes,
    ready_node,
    runner_pod,
    template_store_paths,
    tolerates,
    why_none,
)
from pynixd.serde import BasicDerivation
from pynixd.staging import Staged
from pynixd.store.build_pod_parts import (
    FARM_ROOT_NAME,
    checked_result,
    farm_references,
    farm_text,
    runner_references,
)
from pynixd.store.build_pods import (
    BuildPodStore,
    PodAttempt,
    PodTimes,
)
from pynixd.store.scheduled import ProbeState
from pynixd_store.builder.runner import LAUNCHER_ANNOTATION, SANDBOX_ANNOTATION, SHELL_ANNOTATION, invocation
from pynixd_store.memory_model import MemoryModel
from tests._conftest.execution import queued

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Iterable

OUT = "/nix/store/00000000000000000000000000000004-x"
REALISED = "/nix/store/00000000000000000000000000000005-x"


def _realising(outputs: dict[str, DerivationOutput], realised: dict[str, str]) -> BuildDerivationResponse:
    request = BuildDerivationRequest(
        drv_path=StorePath("/nix/store/00000000000000000000000000000003-x.drv"),
        derivation=BasicDerivation(outputs=outputs, platform="x86_64-linux", builder="/bin/sh"),
        build_mode=BuildMode.NORMAL,
    )
    result = BuildResult(
        status=BuildResultStatus.BUILT,
        built_outputs_by_name={name: UnkeyedRealisation(out_path=StorePath(path)) for name, path in realised.items()},
    )
    return checked_result(request, BuildDerivationResponse(result=result))


def test_central_takes_a_pods_realisation_of_its_own_outputs_alone() -> None:
    floating = {"out": DerivationOutput(path="", method="r:sha256")}

    assert _realising(floating, {"out": REALISED}).result.status == BuildResultStatus.BUILT
    assert _realising({"out": DerivationOutput(path=OUT)}, {"out": OUT}).result.status == BuildResultStatus.BUILT
    assert "realised no path for out" in _realising(floating, {}).result.error_msg
    assert "realised no path for out" in _realising(floating, {"dev": REALISED}).result.error_msg
    floating_two = {**floating, "dev": DerivationOutput(path="", method="r:sha256")}
    assert (
        "no output of it"
        in _realising(floating_two, {"out": REALISED, "dev": REALISED, "doc": REALISED}).result.error_msg
    )
    assert f"not {OUT}" in _realising({"out": DerivationOutput(path=OUT)}, {"out": REALISED}).result.error_msg


OWNER = BuildPodOwner(store="pods", run="r0")
RUNS = "/nix/store/00000000000000000000000000000006-pynixd"
INPUT = "/nix/store/00000000000000000000000000000007-busybox"
FARM_TEMPLATE = KubernetesTemplateSettings(
    pod={
        "spec": {
            "containers": [{"name": "pynixd", "command": [f"{RUNS}/bin/pynixd", "build-one"]}],
            "volumes": [{"name": "nix", "csi": {"driver": "nixkube", "readOnly": True}}],
        }
    }
)


def test_a_farm_holds_the_inputs_and_what_the_template_runs() -> None:
    request = BuildDerivationRequest(
        drv_path=StorePath("/nix/store/00000000000000000000000000000003-x.drv"),
        derivation=BasicDerivation(input_srcs={StorePath(INPUT)}, platform="x86_64-linux", builder="/bin/sh"),
        build_mode=BuildMode.NORMAL,
    )
    template_paths = template_store_paths(FARM_TEMPLATE)

    assert template_paths == {RUNS}
    references = farm_references(request, template_paths)
    assert references == {RUNS, INPUT}
    # The same inputs give the same text, so the same path.
    assert farm_text(references) == f"{RUNS}\n{INPUT}\n".encode() == farm_text(frozenset(reversed(sorted(references))))


def test_a_farm_pod_asks_nixkube_for_the_builds_path_on_each_system() -> None:
    root = "/nix/store/00000000000000000000000000000008-pynixd-build-inputs"
    farm = FarmVolume(volume="nix", root=root, systems=frozenset({"x86_64-linux", "i686-linux"}))

    pod = build_pod_manifest(FARM_TEMPLATE, "pynixd-build-x", OWNER, farm)

    (volume,) = (v for v in pod["spec"]["volumes"] if v["name"] == "nix")
    assert volume["csi"]["volumeAttributes"] == {"x86_64-linux": root, "i686-linux": root, "presentation": "farm"}
    assert "volumeAttributes" not in FARM_TEMPLATE.pod["spec"]["volumes"][0]["csi"]
    with pytest.raises(ValueError, match="no CSI volume 'store'"):
        build_pod_manifest(
            FARM_TEMPLATE, "pynixd-build-x", OWNER, FarmVolume(volume="store", root=root, systems=farm.systems)
        )


NRI_TEMPLATE = KubernetesTemplateSettings(
    pod={
        "metadata": {"annotations": {STORE_VOLUME_ANNOTATION: "store"}},
        "spec": {
            "containers": [{"name": "pynixd", "command": [f"{RUNS}/bin/pynixd", "build-one"]}],
            "volumes": [{"name": "store", "emptyDir": {}}],
        },
    }
)


# The API server's rule for an annotation key: an optional DNS prefix, a slash, then the name part. It refused
# `nixkube/pod@x86_64-linux` on a live cluster: `@` is in no name part.
ANNOTATION_KEY: Final = re.compile(r"([a-z0-9]([-a-z0-9.]*[a-z0-9])?/)?[A-Za-z0-9]([-A-Za-z0-9_.]*[A-Za-z0-9])?")


def test_an_nri_store_pod_names_the_builds_path_to_the_plugin() -> None:
    """nixkube's NRI plugin reads `nixkube/pod`. Not per system as the CSI attributes: the API server refuses
    `@` in a key, and the template's `kubernetes.io/arch` selector already fixes the node's system."""
    root = "/nix/store/00000000000000000000000000000008-pynixd-build-inputs"
    farm = FarmVolume(volume="nix", root=root, systems=frozenset({"x86_64-linux", "i686-linux"}))

    pod = build_pod_manifest(NRI_TEMPLATE, "pynixd-build-x", OWNER, farm)

    annotations = pod["metadata"]["annotations"]
    assert annotations["nixkube/pod"] == root
    assert all(ANNOTATION_KEY.fullmatch(key) for key in annotations), sorted(annotations)
    assert annotations[STORE_VOLUME_ANNOTATION] == "store"
    assert not any("csi" in volume for volume in pod["spec"]["volumes"])
    assert "nixkube/pod" not in NRI_TEMPLATE.pod["metadata"]["annotations"]
    runner = "/nix/store/0000000000000000000000000000000a-pynixd-runner-inputs"
    with pytest.raises(ValueError, match="needs the runner and its paths"):
        build_pod_manifest(
            NRI_TEMPLATE,
            "pynixd-build-x",
            OWNER,
            FarmVolume(volume="nix", root=root, systems=farm.systems, runner_root=runner),
        )


NRI_RUNNER_TEMPLATE = KubernetesTemplateSettings(
    pod={
        "metadata": {
            "annotations": {
                STORE_VOLUME_ANNOTATION: "store",
                SANDBOX_ANNOTATION: "runner",
                SHELL_ANNOTATION: f"{INPUT}/bin/busybox",
                LAUNCHER_ANNOTATION: "/nix/store/0000000000000000000000000000000b-pynixd-launcher/bin/pynixd-launcher",
            }
        },
        "spec": {
            "containers": [
                {"name": "pynixd", "command": [f"{RUNS}/bin/pynixd", "build-one"]},
                {"name": "runner"},
            ],
            "volumes": [{"name": "store", "emptyDir": {}}],
        },
    }
)


def test_an_nri_runner_pod_gets_a_store_of_its_inputs_and_runs_through_the_launcher() -> None:
    """The runner's own store holds the closure of its inputs and shell alone, named to nixkube directly: no root
    of central's. Its command is the launcher's, which runs the builder with the log on the controller's FIFO."""
    root = "/nix/store/00000000000000000000000000000008-pynixd-build-inputs"
    runner_root = "/nix/store/0000000000000000000000000000000a-pynixd-runner-inputs"
    shell = "/nix/store/00000000000000000000000000000009-busybox"
    pod_runner = runner_pod(NRI_RUNNER_TEMPLATE)
    assert pod_runner is not None
    assert pod_runner.launched
    fill = RunnerFill(
        container="runner",
        invocation=invocation(f"{INPUT}/bin/sh", ["-c", "echo $out"], {"out": "/nix/store/x"}),
        network=False,
        launched=pod_runner.launched,
    )
    farm = FarmVolume(
        volume="nix",
        root=root,
        systems=frozenset({"x86_64-linux"}),
        runner_root=runner_root,
        runner_paths=frozenset({INPUT, shell}),
    )

    pod = build_pod_manifest(NRI_RUNNER_TEMPLATE, "pynixd-build-x", OWNER, farm, runner=fill)

    annotations = pod["metadata"]["annotations"]
    assert annotations["nixkube/pod"] == root
    assert annotations["nixkube.nixidae.org/store.runner"] == f"{INPUT} {shell}"
    assert all(ANNOTATION_KEY.fullmatch(key) for key in annotations), sorted(annotations)
    (built,) = (c for c in pod["spec"]["containers"] if c["name"] == "runner")
    assert built["command"] == ["/bin/launcher", "/.launch", "--", f"{INPUT}/bin/sh"]
    assert built["args"] == ["-c", "echo $$out"]


def test_a_launcher_needs_the_nri_store_route() -> None:
    annotations = dict(NRI_RUNNER_TEMPLATE.pod["metadata"]["annotations"])
    del annotations[STORE_VOLUME_ANNOTATION]
    template = KubernetesTemplateSettings(pod={**NRI_RUNNER_TEMPLATE.pod, "metadata": {"annotations": annotations}})

    with pytest.raises(ValueError, match="needs nixkube's NRI store route"):
        runner_pod(template)


def test_a_template_gives_its_farm_by_csi_or_by_nri_or_is_refused() -> None:
    assert farm_route(FARM_TEMPLATE.pod, "nix") is FarmRoute.CSI
    assert farm_route(NRI_TEMPLATE.pod, "nix") is FarmRoute.NRI
    with pytest.raises(ValueError, match="no CSI volume 'store'"):
        farm_route(FARM_TEMPLATE.pod, "store")
    # The annotation names an emptyDir of the pod, or the plugin has nowhere to put the store.
    broken = {"metadata": NRI_TEMPLATE.pod["metadata"], "spec": {"volumes": []}}
    with pytest.raises(ValueError, match="no emptyDir 'store'"):
        farm_route(broken, "nix")


def test_a_runner_s_store_holds_the_inputs_and_the_shell_alone() -> None:
    """As Nix's sandbox: the input closure, and the closure of the `sandbox-paths` shell; not the template's paths."""
    request = BuildDerivationRequest(
        drv_path=StorePath("/nix/store/00000000000000000000000000000003-x.drv"),
        derivation=BasicDerivation(input_srcs={StorePath(INPUT)}, platform="x86_64-linux", builder="/bin/sh"),
        build_mode=BuildMode.NORMAL,
    )
    shell = "/nix/store/00000000000000000000000000000009-busybox"

    assert runner_references(request, shell) == {INPUT, shell}
    assert runner_references(request, None) == {INPUT}


def test_a_build_pod_carries_its_attempt_s_traceparent_to_nixkube() -> None:
    root = "/nix/store/00000000000000000000000000000008-pynixd-build-inputs"
    farm = FarmVolume(volume="nix", root=root, systems=frozenset({"x86_64-linux"}))
    traceparent = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"

    pod = build_pod_manifest(FARM_TEMPLATE, "pynixd-build-x", OWNER, farm, traceparent=traceparent)
    untraced = build_pod_manifest(FARM_TEMPLATE, "pynixd-build-y", OWNER, farm)

    (volume,) = (v for v in pod["spec"]["volumes"] if v["name"] == "nix")
    assert volume["csi"]["volumeAttributes"][TRACEPARENT_ATTRIBUTE] == traceparent
    assert pod["metadata"]["annotations"][TRACEPARENT_ANNOTATION] == traceparent
    (bare,) = (v for v in untraced["spec"]["volumes"] if v["name"] == "nix")
    assert TRACEPARENT_ATTRIBUTE not in bare["csi"]["volumeAttributes"]


def test_a_runner_pod_names_its_own_store_beside_the_farm() -> None:
    root = "/nix/store/00000000000000000000000000000008-pynixd-build-inputs"
    runner = "/nix/store/0000000000000000000000000000000a-pynixd-runner-inputs"
    farm = FarmVolume(volume="nix", root=root, systems=frozenset({"x86_64-linux"}), runner_root=runner)

    pod = build_pod_manifest(FARM_TEMPLATE, "pynixd-build-x", OWNER, farm)

    (volume,) = (v for v in pod["spec"]["volumes"] if v["name"] == "nix")
    assert volume["csi"]["volumeAttributes"][RUNNER_STORE_ATTRIBUTE] == runner


def test_a_build_pod_says_what_each_part_of_its_fixed_cost_took() -> None:
    times = PodTimes(asked=100.0, created=100.1, placed=100.6, registered=103.0, ended=107.5)
    line = seconds_line(CENTRAL_SECONDS, times.parts())

    assert times.parts() == pytest.approx(
        {CentralPart.CREATE: 0.1, CentralPart.PLACE: 0.5, CentralPart.REGISTER: 2.9, CentralPart.TOTAL: 7.5}
    )
    assert read_seconds(CENTRAL_SECONDS, line) == pytest.approx(
        {"create": 0.1, "place": 0.5, "register": 2.9, "total": 7.5}
    )
    # The cost before the pod could build is what the placement adds for the store; the copies and the build
    # are priced as on any builder.
    assert times.fixed() == pytest.approx(3.0)
    attributes = times.attributes()
    assert attributes["pynixd.pod.central.place"] == pytest.approx(0.5)
    assert attributes["pynixd.pod.fixed"] == pytest.approx(3.0)
    assert PodTimes(asked=0.0, ended=1.0).fixed() is None


def test_build_pod_makes_a_home_the_pod_names(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A pod whose store is `/` names its home, and Nix takes it only when this user owns it."""
    home = tmp_path / "build" / "home"
    monkeypatch.setenv("HOME", str(home))
    settings = PynixdSettings.model_validate(
        {"stores": {"local": {"type": "local-socket", "store_path": "/", "managed": True}}}
    )
    _own_home(settings)
    assert home.is_dir()
    assert home.stat().st_uid == os.geteuid()
    assert os.environ["HOME"] == str(home)


def _pod_builder() -> PodBuilder:
    store = BuildPodStoreSpec(templates=["buildpod"], central_host="10.0.0.1").to_store("pods")
    return PodBuilder(store, store, None)


def test_a_pod_builder_learns_its_fixed_cost() -> None:
    builder = _pod_builder()

    assert builder.setup_seconds is None
    builder.learn_fixed(PodTimes(asked=0.0, registered=5.0))
    assert builder.setup_seconds == 5.0
    builder.learn_fixed(PodTimes(asked=0.0, registered=15.0))
    assert builder.setup_seconds == pytest.approx(8.0)


def test_a_pod_that_never_registered_teaches_nothing() -> None:
    builder = _pod_builder()

    builder.learn_fixed(PodTimes(asked=0.0, ended=30.0))

    assert builder.setup_seconds is None


def test_the_ranking_takes_the_fixed_cost_a_builder_learned() -> None:
    """Until a pod registers the builder has no figure, and the ranking takes `remote_setup_seconds`."""
    builder = _pod_builder()
    ranking = StoreRankingSettings(remote_setup_seconds=1.0)

    assert store_setup_seconds(builder, ranking) == 1.0
    builder.learn_fixed(PodTimes(asked=0.0, registered=5.0))
    assert store_setup_seconds(builder, ranking) == 5.0


async def _nothing(*_: object) -> None: ...


class TestPodFor:
    """`PodBuilder.pod_for`: the pod of one build, from the size to the end of its attempt."""

    @staticmethod
    def _builder(monkeypatch: pytest.MonkeyPatch, asked: list[dict[str, Any]]) -> PodBuilder:
        builder = _pod_builder()

        async def pick_template() -> str:
            return "picked"

        @contextlib.asynccontextmanager
        async def attempt(request: BuildDerivationRequest, *args: Any, **kwargs: Any) -> AsyncIterator[PodAttempt]:
            asked.append({"request": request, "args": args, **kwargs})
            pod = cast("Any", object())
            yield PodAttempt("pynixd-build-0", pod, BuildPodWatch("pynixd"), PodTimes(asked=0.0, registered=2.0))

        monkeypatch.setattr(builder.pods, "pick_template", pick_template)
        monkeypatch.setattr(builder.pods, "attempt", attempt)
        return builder

    @pytest.mark.anyio
    async def test_asks_the_picked_template_for_a_pod_sized_for_the_build(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        asked: list[dict[str, Any]] = []
        builder = self._builder(monkeypatch, asked)
        build = await queued(BuildQueue())

        async with builder.pod_for(build):
            pass

        [one] = asked
        assert one["request"] is build.request
        farm_root, depth, template = one["args"]
        assert (farm_root, depth, template) == (None, build.depth, "picked")
        assert one["size"].cores == build.cores_cap
        assert one["runner_root"] is None

    @pytest.mark.anyio
    async def test_a_deferred_input_is_imported_before_the_farm_refers_to_it(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The farm root is a path whose references are the inputs, and a store refuses a reference it lacks."""
        clang = "/nix/store/11111111111111111111111111111111-clang"
        valid: set[str] = set()

        class Local:
            engine = SimpleNamespace(temp_roots=lambda: SimpleNamespace(add=_nothing, close=_nothing))

            async def add_text_to_store(self, name: str, _text: bytes, references: Iterable[str]) -> str:
                if lacking := set(references) - valid:
                    raise InfrastructureError(f"path {lacking} is not valid")
                return f"/nix/store/{'0' * 32}-{name}"

        class Imports(Staged):
            async def into_local(self, paths: Iterable[StorePath], target: object = None) -> set[StorePath]:
                assert target is None
                valid.update(str(p) for p in paths)
                return set()

        asked: list[dict[str, Any]] = []
        builder = self._builder(monkeypatch, asked)
        monkeypatch.setattr(builder, "farm", Local())
        monkeypatch.setattr(builder.pods.spec, "farm", object())
        builder.pods.template_paths["picked"] = frozenset()
        build = await queued(BuildQueue(), input_srcs=[clang])

        async with builder.pod_for(build, Imports("x.drv", cast("Any", None), {}, None)):
            pass

        [one] = asked
        assert one["args"][0] == f"/nix/store/{'0' * 32}-{FARM_ROOT_NAME}"

    @pytest.mark.anyio
    async def test_learns_the_fixed_cost_once_the_attempt_ends(self, monkeypatch: pytest.MonkeyPatch) -> None:
        builder = self._builder(monkeypatch, [])

        async with builder.pod_for(await queued(BuildQueue())):
            assert builder.setup_seconds is None

        assert builder.setup_seconds == 2.0

    @pytest.mark.anyio
    async def test_learns_nothing_from_an_attempt_that_failed(self, monkeypatch: pytest.MonkeyPatch) -> None:
        builder = self._builder(monkeypatch, [])

        with pytest.raises(InfrastructureError):
            async with builder.pod_for(await queued(BuildQueue())):
                raise InfrastructureError("the pod's connection broke")

        assert builder.setup_seconds is None


def test_a_build_pod_takes_the_priority_class_of_its_depth() -> None:
    """A nested build's pod goes one class higher than the pod it is nested in (nixidae/nixidae#1576)."""
    spec = BuildPodStoreSpec(
        templates=["buildpod"], central_host="10.0.0.1", priority_classes=["pynixd-build", "pynixd-build-nested"]
    )
    template = KubernetesTemplateSettings(
        pod={"spec": {"priorityClassName": "pynixd-build", "containers": [{"name": "pynixd"}]}}
    )

    assert [spec.priority_class(depth) for depth in (0, 1, 5)] == [
        "pynixd-build",
        "pynixd-build-nested",
        "pynixd-build-nested",
    ]
    assert BuildPodStoreSpec(templates=["buildpod"], central_host="10.0.0.1").priority_class(3) is None
    pod = build_pod_manifest(template, "pynixd-build-x", OWNER, priority_class="pynixd-build-nested")
    assert pod["spec"]["priorityClassName"] == "pynixd-build-nested"
    assert build_pod_manifest(template, "pynixd-build-x", OWNER)["spec"]["priorityClassName"] == "pynixd-build"


def test_a_build_pod_names_its_store_in_a_label() -> None:
    owner = BuildPodOwner(store="buildpods-farm", run="r1")
    pod = build_pod_manifest(FARM_TEMPLATE, "pynixd-build-x", owner)

    assert pod["metadata"]["labels"][BUILD_STORE_LABEL] == "buildpods-farm"
    # The sweep takes the store's pods of every other run, and a pod with no run label.
    assert owner.others() == (
        "app.kubernetes.io/managed-by=pynixd,pynixd.nixidae.org/build=true,"
        "pynixd.nixidae.org/build-store=buildpods-farm,pynixd.nixidae.org/build-run!=r1"
    )
    assert pod["metadata"]["labels"]["pynixd.nixidae.org/build-run"] == "r1"
    # A label value holds 63 characters of [A-Za-z0-9._-], starting and ending alphanumeric.
    assert build_store_label("pods/x") == build_store_label("pods/x") != build_store_label("pods/y")
    assert build_store_label("-pods").isalnum()
    assert len(build_store_label("p" * 64)) <= 63


def test_central_s_pod_owns_each_build_pod() -> None:
    central = OwnerPod(name="pynixd-0", uid="5f0c")
    template = KubernetesTemplateSettings(
        pod={**FARM_TEMPLATE.pod, "metadata": {"ownerReferences": [{"kind": "Pod", "name": "kept", "uid": "1"}]}}
    )

    owned = build_pod_manifest(template, "pynixd-build-x", BuildPodOwner(store="pods", run="r0", pod=central))

    assert owned["metadata"]["ownerReferences"] == [
        {"kind": "Pod", "name": "kept", "uid": "1", "controller": False},
        {"apiVersion": "v1", "kind": "Pod", "name": "pynixd-0", "uid": "5f0c", "controller": True},
    ]
    assert "ownerReferences" not in build_pod_manifest(FARM_TEMPLATE, "pynixd-build-x", OWNER)["metadata"]


def test_an_autoscaler_may_evict_a_build_pod_unless_its_template_says_no() -> None:
    kept = KubernetesTemplateSettings(pod={**FARM_TEMPLATE.pod, "metadata": {"annotations": {SAFE_TO_EVICT: "false"}}})

    said = [build_pod_manifest(one, "pynixd-build-x", OWNER)["metadata"] for one in (FARM_TEMPLATE, kept)]
    assert [metadata["annotations"][SAFE_TO_EVICT] for metadata in said] == ["true", "false"]


def test_central_s_pod_is_in_the_build_pods_namespace() -> None:
    kubernetes = ProvisioningSettings(kubernetes=KubernetesSettings(namespace="builds", templates={}))
    pods: dict[str, StoreSpec] = {"pods": BuildPodStoreSpec(templates=["buildpod"], central_host="10.0.0.1")}
    PynixdSettings(provisioning=kubernetes, stores=pods, pod_name="pynixd-0", pod_uid="5f0c", pod_namespace="builds")
    with pytest.raises(ValueError, match="counts as absent"):
        PynixdSettings(
            provisioning=kubernetes, stores=pods, pod_name="pynixd-0", pod_uid="5f0c", pod_namespace="nixkube"
        )
    # Without a build pod store nothing names the pod: reverse-builder pools may live in another namespace.
    PynixdSettings(provisioning=kubernetes, pod_name="pynixd-0", pod_uid="5f0c", pod_namespace="nixkube")
    with pytest.raises(ValueError, match="set all three"):
        PynixdSettings(provisioning=kubernetes, pod_name="pynixd-0")


def test_a_pod_says_why_it_ended() -> None:
    preempted = {
        "status": {
            "phase": "Running",
            "conditions": [{"type": "DisruptionTarget", "status": "True", "reason": "PreemptionByScheduler"}],
        }
    }
    late = {"status": {"phase": "Failed", "reason": "DeadlineExceeded"}}
    running = {"status": {"phase": "Running", "conditions": [{"type": "Ready", "status": "True"}]}}

    assert pod_end(preempted) == "PreemptionByScheduler"
    assert pod_end(late) == "DeadlineExceeded"
    assert pod_end(running) is None
    assert pod_end({}) is None


def _pod(state: dict[str, object], **status: object) -> dict[str, object]:
    return {"status": {"phase": "Running", "containerStatuses": [{"name": "pynixd", "state": state}], **status}}


@pytest.mark.anyio
async def test_one_watch_says_when_to_read_the_log_and_how_the_pod_ended() -> None:
    watch = BuildPodWatch("pynixd")
    watch.saw(_pod({"waiting": {"reason": "ContainerCreating"}}))
    assert not watch.settled.is_set()

    watch.saw(_pod({"running": {}}))
    assert watch.ran and watch.settled.is_set() and not watch.ended.is_set()
    watch.saw(_pod({"terminated": {"exitCode": 0, "message": "result"}}))

    assert watch.end == BuildPodEnd(exit_code=0, message="result", cause="exited")


@pytest.mark.anyio
async def test_a_kill_in_the_sandbox_container_reads_as_out_of_memory() -> None:
    """The container that builds dies whole, and the one that pynixd watches lives on."""
    watch = BuildPodWatch("pynixd")
    watch.saw(
        {
            "status": {
                "containerStatuses": [
                    {"name": "pynixd", "state": {"running": {}}},
                    {"name": "sandbox", "state": {"terminated": {"exitCode": 137, "reason": "OOMKilled"}}},
                ]
            }
        }
    )

    assert await watch.killed_for_memory()


@pytest.mark.parametrize(
    ("quantity", "expected"), [("1Gi", 1 << 30), ("512Mi", 512 << 20), ("1.5G", 1_500_000_000), ("1024", 1024)]
)
def test_a_memory_quantity(quantity: str, expected: int) -> None:
    assert quantity_bytes(quantity) == expected


@pytest.mark.anyio
async def test_a_watch_keeps_why_a_pod_went_after_it_is_gone() -> None:
    preempted = BuildPodWatch("pynixd")
    preempted.cause = "PreemptionByScheduler"
    preempted.gone()
    never = BuildPodWatch("pynixd")
    never.saw({"status": {"phase": "Failed", "reason": "DeadlineExceeded"}})
    deleted = BuildPodWatch("pynixd")
    deleted.gone()

    assert preempted.end is not None and preempted.end.disrupted
    assert never.end is not None and never.end.cause == "DeadlineExceeded" and not never.ran
    assert never.settled.is_set()
    assert deleted.end is not None and deleted.end.cause == "deleted" and not deleted.end.disrupted


@pytest.mark.anyio
async def test_the_spec_makes_a_store_that_holds_nothing() -> None:
    store = BuildPodStoreSpec(templates=["buildpod"], central_host="10.0.0.1", systems={"x86_64-linux"}).to_store(
        "pods"
    )

    assert isinstance(store, BuildPodStore)
    # The scheduler places only on a store with a daemon client.
    assert store.daemon_client is store
    await store.start()
    assert store.probe_attempt.state == ProbeState.PROBED
    with pytest.raises(InfrastructureError, match="holds no paths"):
        await store.op_is_valid_path(
            IsValidPathRequest(path=StorePath("/nix/store/00000000000000000000000000000001-x"))
        )


@pytest.mark.anyio
async def test_a_copy_in_pod_holds_no_input_and_a_farm_pod_does_not_say() -> None:
    """The placement prices the first at its whole input closure, and the price of the second is unknown."""
    inputs = {StorePath(INPUT), StorePath(RUNS)}
    copy_in = BuildPodStoreSpec(templates=["buildpod"], central_host="10.0.0.1", systems={"x86_64-linux"})
    farm = copy_in.model_copy(update={"farm": BuildPodFarmSpec(volume="nix")})

    assert await copy_in.to_store("pods").query_valid_paths(inputs) == set()
    # Central cannot see what a farm pod's node holds.
    with pytest.raises(InfrastructureError):
        await farm.to_store("farm").query_valid_paths(inputs)


GPU_TAINT: Final = {"key": "sg1.ch.se.eu.org/gpu", "effect": "NoSchedule"}


def _node(
    labels: dict[str, str], *, ready: str = "True", cordoned: bool = False, taints: list[dict[str, str]] | None = None
) -> dict[str, Any]:
    return {
        "metadata": {"labels": labels},
        "spec": {"unschedulable": cordoned, "taints": taints or []},
        "status": {"conditions": [{"type": "Ready", "status": ready}]},
    }


def test_only_a_ready_uncordoned_node_takes_a_build_pod() -> None:
    assert ready_node(_node({"a": "1"})) == ReadyNode({"a": "1"})
    assert ready_node(_node({"a": "1"}, ready="False")) is None
    assert ready_node(_node({"a": "1"}, cordoned=True)) is None
    assert ready_node({"metadata": {}}) is None


def test_a_node_keeps_only_the_taints_that_repel_a_pod() -> None:
    steer = {"key": "spot", "effect": "PreferNoSchedule"}
    drain = {"key": "drain", "effect": "NoExecute"}

    assert ready_node(_node({}, taints=[GPU_TAINT, steer, drain])) == ReadyNode({}, (GPU_TAINT, drain))


@pytest.mark.parametrize(
    ("toleration", "expected"),
    [
        ({"key": "sg1.ch.se.eu.org/gpu", "operator": "Exists", "effect": "NoSchedule"}, True),
        ({"key": "sg1.ch.se.eu.org/gpu", "operator": "Exists"}, True),
        ({"operator": "Exists"}, True),
        ({"key": "sg1.ch.se.eu.org/gpu", "operator": "Exists", "effect": "NoExecute"}, False),
        ({"key": "other", "operator": "Exists"}, False),
        ({"key": "sg1.ch.se.eu.org/gpu", "value": ""}, True),
        ({"key": "sg1.ch.se.eu.org/gpu", "operator": "Equal", "value": "a100"}, False),
        # Equal needs a key: Kubernetes refuses one without.
        ({"operator": "Equal"}, False),
    ],
)
def test_a_toleration_matches_a_taint_as_kubernetes_does(toleration: dict[str, str], expected: bool) -> None:
    assert tolerates(toleration, GPU_TAINT) is expected


def test_a_pod_takes_the_first_template_a_node_can_take() -> None:
    sandbox = PodPlacement("sandbox", {"nixkube/userns": "true", "kubernetes.io/arch": "amd64"})
    bare = PodPlacement("bare", {"nixkube/userns": "false"})
    amd64_bare = ReadyNode({"nixkube/userns": "false", "kubernetes.io/arch": "amd64"})
    amd64_userns = ReadyNode({"nixkube/userns": "true", "kubernetes.io/arch": "amd64"})

    assert first_placeable([sandbox, bare], [amd64_bare, amd64_userns]) == "sandbox"
    assert first_placeable([sandbox, bare], [amd64_bare]) == "bare"
    # Every label of the selector counts, not one.
    assert first_placeable([sandbox], [ReadyNode({"nixkube/userns": "true", "kubernetes.io/arch": "arm64"})]) is None
    assert first_placeable([sandbox, bare], []) is None
    assert first_placeable([PodPlacement("any", {})], [ReadyNode({})]) == "any"


def test_a_pod_lands_on_a_tainted_node_only_with_a_toleration() -> None:
    gx10 = ReadyNode({"kubernetes.io/arch": "arm64"}, (GPU_TAINT,))
    plain = PodPlacement("arm", {"kubernetes.io/arch": "arm64"})
    tolerating = PodPlacement("arm", {"kubernetes.io/arch": "arm64"}, [{"key": GPU_TAINT["key"], "operator": "Exists"}])

    assert first_placeable([plain], [gx10]) is None
    assert first_placeable([tolerating], [gx10]) == "arm"


class _Nodes(KubernetesProvider):
    def __init__(self, settings: KubernetesSettings, nodes: list[ReadyNode]) -> None:
        super().__init__(settings)
        self.nodes = nodes
        self.listed = 0

    async def ready_nodes(self) -> list[ReadyNode]:
        self.listed += 1
        return self.nodes


def _selecting(selector: dict[str, str]) -> KubernetesTemplateSettings:
    return KubernetesTemplateSettings(pod={"spec": {"nodeSelector": selector, "containers": []}})


@pytest.mark.anyio
async def test_a_store_picks_each_pod_s_template_from_the_ready_nodes() -> None:
    settings = KubernetesSettings(
        templates={"sandbox": _selecting({"nixkube/userns": "true"}), "bare": _selecting({"nixkube/userns": "false"})}
    )
    store = BuildPodStoreSpec(templates=["sandbox", "bare"], central_host="10.0.0.1").to_store("pods")
    kubernetes = _Nodes(settings, [ReadyNode({"nixkube/userns": "false"})])
    store.kubernetes = kubernetes

    assert await store.pick_template() == "bare"
    kubernetes.nodes = [ReadyNode({"nixkube/userns": "false"}), ReadyNode({"nixkube/userns": "true"})]
    assert await store.pick_template() == "sandbox"
    kubernetes.nodes = [ReadyNode({})]
    with pytest.raises(InfrastructureError, match="no Ready node"):
        await store.pick_template()


def test_a_node_says_why_it_takes_no_build_pod() -> None:
    """The reason was on the node alone, and the client read that none matches the nodeSelector."""
    refuses = _node({"nixkube/userns": "false"})
    refuses["metadata"]["annotations"] = {"nixkube/userns-error": "unshare: No space left on device"}
    node = ready_node(refuses)
    assert node is not None
    sandbox = PodPlacement("sandbox", {"nixkube/userns": "true"})
    assert why_none([sandbox], [node, node]) == (
        "none has the label nixkube/userns=true (nixkube/userns: unshare: No space left on device)"
    )
    assert why_none([sandbox], [ReadyNode({})]) == "none has the label nixkube/userns=true"
    assert why_none([sandbox], []) == "no node is Ready and takes new pods"
    tainted = ReadyNode({"nixkube/userns": "true"}, (GPU_TAINT,))
    assert why_none([sandbox], [tainted]) == "none matches the nodeSelector and tolerates its taints"


@pytest.mark.anyio
async def test_one_template_is_refused_when_no_node_takes_its_pod() -> None:
    """A pod made anyway waits for ever: sg1's only arm64 nodes are tainted, and build pods did not tolerate it."""
    settings = KubernetesSettings(templates={"arm": _selecting({"kubernetes.io/arch": "arm64"})})
    one = BuildPodStoreSpec(templates=["arm"], central_host="10.0.0.1").to_store("one")
    kubernetes = _Nodes(settings, [ReadyNode({"kubernetes.io/arch": "arm64"}, (GPU_TAINT,))])
    one.kubernetes = kubernetes

    with pytest.raises(InfrastructureError, match="no Ready node"):
        await one.pick_template()
    kubernetes.nodes = [ReadyNode({"kubernetes.io/arch": "arm64"})]
    assert await one.pick_template() == "arm"


@pytest.mark.anyio
async def test_a_pod_no_node_took_ends_with_the_scheduler_s_reason() -> None:
    watch = BuildPodWatch("pynixd")
    pending = {
        "status": {
            "phase": "Pending",
            "conditions": [
                {
                    "type": "PodScheduled",
                    "status": "False",
                    "reason": "Unschedulable",
                    "message": "0/3 nodes are available: 1 node(s) had untolerated taint",
                }
            ],
        }
    }
    watch.saw(pending)
    watch.unplaced(1800)

    assert watch.ended.is_set() and not watch.ran and watch.never_placed
    assert watch.end is not None and not watch.end.disrupted
    assert watch.end.cause == "no node took it in 1800 s (0/3 nodes are available: 1 node(s) had untolerated taint)"


def test_a_sibling_pod_s_sandbox_container_takes_the_requests() -> None:
    """The build runs in the sandbox container, so its cgroup's weight is the request's; the request replaces
    the template's, which the scheduler would otherwise sum with it."""
    template = KubernetesTemplateSettings(
        pod={
            "spec": {
                "containers": [
                    {"name": "pynixd", "resources": {"requests": {"cpu": "100m"}}},
                    {"name": "sandbox", "resources": {"requests": {"cpu": "1", "memory": "1Gi"}}},
                ]
            }
        },
        container="pynixd",
        build_container="sandbox",
    )
    sized = size_pod(cores=8, memory_bytes=None, model=MemoryModel(2**30, 2**29), cores_used=3.04)

    pod = build_pod_manifest(template, "pynixd-build-x", OWNER, size=sized)

    pynixd, sandbox = pod["spec"]["containers"]
    assert sandbox["resources"]["requests"] == {"cpu": "3100m", "memory": str(5 * 2**30)}
    assert pynixd["resources"]["requests"] == {"cpu": "100m"}
    unknown = size_pod(cores=8, memory_bytes=None, model=None, cores_used=None)
    kept = build_pod_manifest(template, "pynixd-build-x", OWNER, size=unknown)
    assert kept["spec"]["containers"][1]["resources"]["requests"] == {"cpu": "1", "memory": "1Gi"}
    missing = KubernetesTemplateSettings(pod=template.pod, container="pynixd", build_container="builder")
    with pytest.raises(ValueError, match="no build container 'builder'"):
        build_pod_manifest(missing, "pynixd-build-x", OWNER, size=sized)


@pytest.mark.anyio
async def test_a_placed_pod_is_not_ended_for_waiting() -> None:
    watch = BuildPodWatch("pynixd")
    watch.saw({"spec": {"nodeName": "n1"}, "status": {"phase": "Pending"}})
    watch.unplaced(1800)

    assert watch.placed.is_set() and not watch.ended.is_set()
