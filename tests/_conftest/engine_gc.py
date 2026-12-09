"""A fake local store that collects on its engine, as every store that collects by policy does (`Collector._delete`)."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from nix_daemon_protocol.store_path import StorePath


@dataclass
class Collected:
    """What the engine's CollectGarbage answers: the paths it deleted and the bytes it freed."""

    paths_deleted: set[StorePath]
    bytes_freed: int


class CollectsOnEngine:
    """The fake is its own engine store, router and engine; `collect_dead` deletes, in path order."""

    @property
    def engine_store(self) -> Any:  # noqa: ANN401 -- the fake stands in for an EngineStore
        return self

    @property
    def router(self) -> Any:  # noqa: ANN401 -- the fake stands in for a WriteRouter
        return self

    @property
    def engine(self) -> Any:  # noqa: ANN401 -- the fake stands in for a StoreEngine
        return self

    async def collect_garbage(self, request: Any, **_kwargs: Any) -> Collected:  # noqa: ANN401 -- a CollectGarbageRequest
        deleted, freed = await self.collect_dead(sorted(str(path) for path in request.gc_paths.paths))
        return Collected({StorePath(path) for path in deleted}, freed)

    async def collect_dead(self, paths: list[str]) -> tuple[list[str], int]:
        """Delete *paths*: the paths deleted, and the bytes freed."""
        raise NotImplementedError
