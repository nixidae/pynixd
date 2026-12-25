"""An annotation on each node that takes no pods: how many builds still run on the builders there.

Whoever restarts or removes the node reads it. No annotation on such a node means that nobody has counted yet, and
``0`` that the node is free (``docs/design/node-drain.md``). It goes once the node takes pods again.
"""

from __future__ import annotations

import contextlib
from typing import TYPE_CHECKING, Final, Protocol

import anyio
import structlog

from .provider import ProviderError

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping

    from nix_daemon_protocol.ids import StoreId

    from .kubernetes import KubernetesProvider, NodeCache

log = structlog.get_logger(__name__)

RETRY_SECONDS: Final = 5.0


class OnNode(Protocol):
    """What :func:`wanted` reads of a builder."""

    @property
    def store_id(self) -> StoreId: ...
    @property
    def node_name(self) -> str | None: ...
    @property
    def node_wait(self) -> str | None: ...


def wanted(cache: NodeCache, builders: Iterable[OnNode], running: Mapping[StoreId, int]) -> dict[str, str]:
    """The annotation of each node that has one: a node that takes no pods, or that a builder on it gets no builds for."""
    counts = {name: 0 for name, node in cache.nodes.items() if node.now is None}
    on_nodes = [(builder.node_name, builder) for builder in builders]
    for name, builder in on_nodes:
        if name in cache.nodes and builder.node_wait is not None:
            counts.setdefault(name, 0)
    for name, builder in on_nodes:
        if name in counts:
            counts[name] += running.get(builder.store_id, 0)
    return {name: str(count) for name, count in counts.items()}


class NodeBuilds:
    """Keeps the annotation true: :meth:`wake` after each change, and :meth:`run` writes what differs."""

    def __init__(self, provider: KubernetesProvider, annotation: str) -> None:
        self._provider = provider
        self._annotation = annotation
        self._woken = anyio.Event()
        self._sent: dict[str, str | None] = {}
        """What this process wrote last on each node. The watch gives it back later."""

    def wake(self) -> None:
        self._woken.set()

    def changes(self, wants: Mapping[str, str]) -> dict[str, str | None]:
        """What to write on each node; ``None`` takes the annotation away, also one that an earlier process left."""
        cache = self._provider.node_cache
        self._sent = {name: value for name, value in self._sent.items() if name in cache.nodes}
        has = {**{name: cache.annotated.get(name) for name in cache.nodes}, **self._sent}
        return {name: wants.get(name) for name in cache.nodes if has[name] != wants.get(name)}

    async def write(self, changes: Mapping[str, str | None]) -> None:
        for name, value in changes.items():
            await self._provider.annotate_node(name, self._annotation, value)
            self._sent[name] = value
            log.info("node_builds_noted", node=name, builds=value)

    async def run(self, read: Wants) -> None:
        """Write what *read* wants, after each :meth:`wake`, until cancelled."""
        while True:
            await self._woken.wait()
            self._woken = anyio.Event()
            try:
                await self.write(self.changes(read()))
            except ProviderError as error:
                log.warning("node_builds_not_noted", error=str(error))
                with contextlib.suppress(TimeoutError), anyio.fail_after(RETRY_SECONDS):
                    await self._woken.wait()
                self.wake()


class Wants(Protocol):
    def __call__(self) -> Mapping[str, str]: ...
