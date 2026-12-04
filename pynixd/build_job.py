"""What central gives a build pod. nixidae/nixidae#1560, spike.

Central writes a `Job` into the pod's Secret: the join ticket the pod registers
with at central's reverse acceptor, and the runner's settings. A `recursive-nix`
build also gets an SSH key that central granted the derivation, for its nested
builds (`build_grant.py`). The build, its log and its result then travel as on
any reverse builder (pynixd/docs/design/build-pod-isolation.md).
"""

from __future__ import annotations

import base64
from enum import StrEnum
from typing import TYPE_CHECKING, Final

from pydantic import BaseModel, ConfigDict

from nix_daemon_protocol.build_derivation import BuildDerivationRequest
from nix_daemon_protocol.constants import PROTOCOL_VERSION

from .provisioning.ticket import JoinTicket
from .serde.context import ReadContext, WriteContext
from .wire import BytesReader, BytesWriter

if TYPE_CHECKING:
    from collections.abc import Mapping

    from nix_daemon_protocol.wire_message import WireModel

JOB_NAME: Final = "job.json"
KEY_NAME: Final = "key"
JOB_FEATURES: Final = frozenset[str]()
"""The protocol features the job and its result use: none. Central writes them and the pod reads them, or the other
way, with no handshake between the two to agree on one."""


class RunnerJob(BaseModel):
    """The settings central computed the runner container's invocation with: the controller builds with them, so
    its invocation is the same (`pynixd_store.builder.runner.planned_invocation`)."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    build_cores: int
    impure_env: dict[str, str] = {}


class NestedJob(BaseModel):
    """Central's SSH listener, for a `recursive-nix` build's nested builds: the Secret's `KEY_NAME` is the key
    central granted this derivation (`build_grant.py`)."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    central_host: str
    central_port: int
    central_host_key: str
    """Central's SSH host key, an OpenSSH public key line: the pod accepts no other."""


class Job(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    ticket: JoinTicket
    """Admits the pod's one registration at central's reverse acceptor, for this attempt alone."""
    runner: RunnerJob | None = None
    build_cores: int | None = None
    """The build's `NIX_BUILD_CORES`, which central sized the pod's requests for; `None`: the pod's own."""
    nested: NestedJob | None = None
    """Set for a `recursive-nix` build alone."""


async def wire_form(model: WireModel) -> bytes:
    """*model* in the job's wire form: the derivation need not be valid in central's store, so it travels whole."""
    writer = BytesWriter("job")
    await model.to_writer(WriteContext(writer=writer, version=PROTOCOL_VERSION, features=JOB_FEATURES))
    return writer.get_bytes()


async def encode(model: WireModel) -> str:
    return base64.b64encode(await wire_form(model)).decode()


async def decode_request(data: bytes) -> BuildDerivationRequest:
    reader = BytesReader(data, "job")
    # A request's wire form starts with its op code, which `from_reader` does not read.
    if (op := await reader.read_uint64()) != BuildDerivationRequest.op:
        raise ValueError(f"the job holds operation {op}, not BuildDerivation")
    return await BuildDerivationRequest.from_reader(
        ReadContext(reader=reader, version=PROTOCOL_VERSION, features=JOB_FEATURES)
    )


class CentralPart(StrEnum):
    """A part of a build pod's fixed cost, as central sees it."""

    CREATE = "create"
    """The pod and its Secret, until the API server took both."""
    PLACE = "place"
    """From the API server's answer until the watch saw a node take the pod. `START` holds it."""
    REGISTER = "register"
    """From the API server's answer until the pod registered at the reverse acceptor: scheduling, the volumes,
    the image, the container start and pynixd's start."""
    TOTAL = "total"


CENTRAL_SECONDS: Final = "pynixd: build pod seconds:"


def seconds_line[Part: StrEnum](prefix: str, parts: Mapping[Part, float]) -> str:
    """One log line of each part's seconds, which `read_seconds` reads back."""
    return " ".join([prefix, *(f"{part.value}={seconds:.3f}" for part, seconds in parts.items())])


def read_seconds(prefix: str, line: str) -> dict[str, float] | None:
    """The parts of a `seconds_line` with *prefix*, or `None` for any other line."""
    if not line.startswith(prefix):
        return None
    return {name: float(seconds) for name, _, seconds in (word.partition("=") for word in line[len(prefix) :].split())}
