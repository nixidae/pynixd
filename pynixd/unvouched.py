"""The paths in the local store that pynixd does not answer for: the rows :data:`~pynixd_store.held_by_tables.UNVOUCHED`.

A cold tier and the signature of a realisation read them. ``docs/design/build-terms.md``, "Outputs".
"""

from __future__ import annotations

import time
from typing import TYPE_CHECKING, Protocol

from pynixd_store.held_by_tables import UNVOUCHED
from pynixd_store.store_path import StorePath

from .serde import BuildDerivationRequest, BuildMode

if TYPE_CHECKING:
    from collections.abc import Collection, Iterable

    from pynixd_store.local_store_db import LocalStoreDB


class _Recorded(Protocol):
    """A local store; its database opens when it starts, and a daemon's store has none."""

    @property
    def db(self) -> LocalStoreDB | None: ...


class _Valid(Protocol):
    async def query_valid_paths(self, paths: Iterable[StorePath], /) -> set[StorePath]: ...


def named_outputs(request: BuildDerivationRequest) -> set[StorePath]:
    """The outputs of *request* whose paths are known before the build."""
    return {path for path in request.derivation.output_paths().values() if path != StorePath("")}


class UnvouchedPaths:
    def __init__(self, store: _Recorded) -> None:
        self._store = store

    async def among(self, paths: Collection[StorePath]) -> set[StorePath]:
        if (db := self._store.db) is None or not paths:
            return set()
        held = await db.held_by.held({UNVOUCHED}, [str(path) for path in paths])
        return {path for path in paths if str(path) in held}

    async def add(self, paths: Collection[StorePath]) -> None:
        if (db := self._store.db) is not None:
            await db.held_by.record(UNVOUCHED, [str(path) for path in paths], int(time.time()))

    async def add_what_it_makes(self, request: BuildDerivationRequest, store: _Valid) -> None:
        """Record the outputs that *request* makes in *store*. Before the build: whoever finds an output finds its row.

        One that is there stays as it is, also in a check. Only a repair makes it again.
        """
        paths = named_outputs(request)
        await self.add(
            paths if request.build_mode == BuildMode.REPAIR else paths - await store.query_valid_paths(paths)
        )

    async def forget(self, paths: Collection[StorePath]) -> None:
        if (db := self._store.db) is not None:
            await db.held_by.forget(UNVOUCHED, [str(path) for path in paths])
