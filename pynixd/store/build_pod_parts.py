"""The parts of build pods that need no Kubernetes client: the farm's inputs, and what a pod's answer means.

:mod:`execution` and :mod:`builders` read these on every daemon. :mod:`build_pods` loads
:mod:`kr8s` and :mod:`asyncssh`, so a daemon that runs no build pod imports them from
here only.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Final

from nix_daemon_protocol.store_path import StorePath

from ..build_result import failure, result_succeeded
from ..exceptions import InfrastructureError

if TYPE_CHECKING:
    from nix_daemon_protocol.build_derivation import BuildDerivationRequest, BuildDerivationResponse


FARM_ROOT_NAME: Final = "pynixd-build-inputs"
"""The name of the text path whose closure is a build pod's farm (:class:`BuildPodFarmSpec`)."""


def farm_references(request: BuildDerivationRequest, template_paths: frozenset[str]) -> frozenset[str]:
    """What a build pod's farm must hold: the build's inputs, and every store path its template names."""
    inputs = {str(StorePath(str(path)).with_store_prefix()) for path in request.derivation.input_srcs}
    return frozenset(inputs) | template_paths


RUNNER_ROOT_NAME: Final = "pynixd-runner-inputs"
"""The name of the text path whose references' closure is a runner pod's own store."""


def runner_references(request: BuildDerivationRequest, shell: str | None) -> frozenset[str]:
    """What the runner's store holds the closure of, as Nix's sandbox does: the build's inputs, and the store path
    of its shell (``chroot-derivation-builder.cc:52``, ``derivation-building-goal.cc:951``)."""
    inputs = {str(StorePath(str(path)).with_store_prefix()) for path in request.derivation.input_srcs}
    return frozenset(inputs | ({shell} if shell is not None else set()))


def farm_text(references: frozenset[str]) -> bytes:
    """The farm root's text: its references, one a line, so the same inputs make the same path."""
    return "".join(f"{path}\n" for path in sorted(references)).encode()


class PodUnplaced(InfrastructureError):
    """No node took the pod in :attr:`schedule_seconds`."""


class NoNodeNow(InfrastructureError):
    """A node fits the pod, and each that does takes no pods now: no pod was made, and no store failed."""


class PodDisrupted(InfrastructureError):
    """Kubernetes took the pod for another, by preemption or eviction: the build goes back, and no store failed."""


class PodOutOfMemory(InfrastructureError):
    """The kernel ended the build at its pod's memory limit."""

    def __init__(self, pod: str, limit_bytes: int, most_bytes: int | None) -> None:
        super().__init__(f"build pod {pod}: out of memory at its limit of {limit_bytes >> 20} MiB")
        self.limit_bytes = limit_bytes
        self.most_bytes = most_bytes
        """The largest pod the store makes; ``None``: no bound."""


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
