"""Which paths of a copy cross as a delta, and how (``docs/design/delta-transfer.md``, step 4).

A copy sends a path as a delta when one side is a store pynixd manages with ``auto-optimise-store`` and the other is a
pynixd that names the delta ops for it. Every other pair, Nix's daemons among them, gets the NAR route alone.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Final, Literal

from ..delta import failing_as_delta
from ..write_router import WriteClient
from .daemon import DaemonStore
from .daemon_delta import pull_delta
from .daemon_writes import DaemonWrites
from .engine_store import delta_sink, delta_source

if TYPE_CHECKING:
    from nix_daemon_protocol.valid_path_info import ValidPathInfo

    from ..delta import DeltaSent
    from ..write_router import EngineWrites
    from .base import Store
    from .engine_store import EngineStore

DELTA_MIN_NAR_SIZE: Final = 64 << 20
"""The smallest NAR a copy sends as a delta. Below it, one exchange of two round trips costs more than the files it
saves; ``AddMultipleToStore`` carries many small paths in one stream."""


@dataclass(frozen=True, slots=True)
class _Push:
    source: EngineStore
    peer: DaemonStore

    async def send(self, info: ValidPathInfo) -> DeltaSent:
        with failing_as_delta(f"the manifest of '{info.path}' in {self.source.store_id}"):
            outgoing = await self.source.engine.outgoing(info.path)
        return await DaemonWrites(self.peer).push_delta(info, outgoing, dont_check_sigs=True)


@dataclass(frozen=True, slots=True)
class _Pull:
    peer: DaemonStore
    sink: EngineWrites

    async def send(self, info: ValidPathInfo) -> DeltaSent:
        # No root: the NAR route's add roots nothing for a copy either.
        return await pull_delta(self.peer, info, self.sink, dont_check_sigs=True, client=WriteClient())


@dataclass(frozen=True, slots=True)
class DeltaRoute:
    """How a copy from one store to another sends a path as a delta."""

    way: _Push | _Pull
    min_nar_size: int

    @property
    def direction(self) -> Literal["push", "pull"]:
        return "push" if isinstance(self.way, _Push) else "pull"

    def takes(self, info: ValidPathInfo) -> bool:
        """Whether *info*'s path goes by delta: a NAR of at least :attr:`min_nar_size`."""
        return info.info.nar_size >= self.min_nar_size

    async def send(self, info: ValidPathInfo) -> DeltaSent:
        """Add *info*'s path to the destination as a delta. Answers what crossed.

        Raises :class:`~pynixd.delta.DeltaError` for every failure of the exchange: the caller sends the NAR.
        """
        return await self.way.send(info)


def delta_route(src: Store, dst: Store, *, min_nar_size: int = DELTA_MIN_NAR_SIZE) -> DeltaRoute | None:
    """The delta route of a copy from *src* to *dst*, or ``None`` when the copy has the NAR route alone.

    A peer names the ops in its handshake, so a :class:`DaemonStore` that has not connected yet has no delta route.
    """
    if (source := delta_source(src)) is not None and isinstance(dst, DaemonStore) and dst.takes_deltas:
        return DeltaRoute(_Push(source, dst), min_nar_size)
    if isinstance(src, DaemonStore) and src.gives_deltas and (sink := delta_sink(dst)) is not None:
        return DeltaRoute(_Pull(src, sink), min_nar_size)
    return None
