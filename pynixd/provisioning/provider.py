"""What a provisioner asks of a cloud. nixidae/nixidae#1198.

A provider starts, lists and ends machines; it knows nothing of builds.
Every machine carries the tags it was launched with, so a provisioner that
restarts finds its machines by tag, even one whose launch it never saw
answered.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import StrEnum
from typing import TYPE_CHECKING, Protocol

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

OWNER_TAG = "pynixd-owner"
"""The pynixd whose machines these are: a restart finds its own by it."""
INSTANCE_TAG = "pynixd-instance"
POOL_TAG = "pynixd-pool"


class MachineState(StrEnum):
    PENDING = "pending"
    RUNNING = "running"
    ENDED = "ended"
    """Terminated, or failed to start: it costs nothing and builds nothing."""


@dataclass(frozen=True, slots=True)
class Machine:
    provider_id: str
    state: MachineState
    tags: Mapping[str, str] = field(default_factory=dict)
    notice: float | None = None
    """When an interruption ends it, in seconds since the epoch."""
    free_when_interrupted: bool = False
    """The provider takes less, or nothing, for a machine that it ends itself: with a notice, leave the end to it."""
    end_notice: str | None = None
    """What a launch answers: where the machine itself finds its notice (:attr:`Lease.end_notice
    <pynixd.provisioning.ticket.Lease.end_notice>`)."""
    error: str | None = None
    billed: bool = False
    """Ended for builds, and still costing: a stopped EC2 instance keeps its root volume until it is terminated."""

    @property
    def gone(self) -> bool:
        """Whether nothing is left to terminate."""
        return self.state is MachineState.ENDED and not self.billed


class ProviderError(RuntimeError):
    """The provider failed a call; the provisioner tries again later."""


class NoCapacity(ProviderError):
    """The provider has no machine of this kind to give now."""


class StillHeld(NoCapacity):
    """The last machine has not let go yet of what this one needs, such as its store volume."""


class NotFound(ProviderError):
    """The provider knows no such machine or template."""


class Provider(Protocol):
    name: str
    """Recorded with each instance, so a row names who to ask about it."""

    async def launch(self, template: str, tags: Mapping[str, str], user_data: str) -> Machine:
        """Start one machine of *template*; :exc:`NoCapacity` when none is free."""
        ...

    async def terminate(self, provider_id: str) -> None:
        """End *provider_id*; ending one already ended is no error."""
        ...

    async def machines(self, tags: Mapping[str, str]) -> list[Machine]:
        """Every machine that carries all of *tags*, ended ones included."""
        ...

    async def converge(self, machines: Sequence[Machine]) -> float | None:
        """Bring *machines*, as :meth:`machines` listed them, to what their launch asked for after the launch call.

        Answer the seconds until it should be asked again, or ``None`` when nothing waits. An EC2 store volume
        attaches here, once its instance runs and its last instance let it go.
        """
        ...

    async def close(self) -> None: ...
