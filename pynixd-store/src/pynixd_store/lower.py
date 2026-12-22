"""A read-only store under an engine store: an overlay's lower store, or a build pod's nixkube farm.

Nix's ``LocalOverlayStore`` holds its ``lowerStore`` the same way. The engine consults the lower store at four
points: validity (a miss copies the lower closure up), files, delete, and realisations.

The two kinds differ:

- an overlay's lower store is a plain local store the overlay opens read-only. The mount shows both layers,
  so the files of every path are under the store directory;
- a farm is immutable and holds its own database (nixidae/nixidae#1560). No OverlayFS merges it with the pod's
  store, as OverlayFS follows no submount and a farm is one bind mount per path
  (``nixkube/pkgs/nixkube/src/nri/farm.py``). The farm cannot change, so :meth:`~Lower.open` reads its path names once, and
  the names say where each path's files are.
"""

from __future__ import annotations

import enum
from typing import TYPE_CHECKING

from nix_daemon_protocol.store_path import StorePath

from .database import DatabaseError
from .local_store_db import LocalStoreDB

if TYPE_CHECKING:
    from pathlib import Path

    from .engine import StoreEngine
    from .store_layout import StoreLayout

# Any derivation name: `open` asks only whether the table answers.
_PROBE_DRV = "00000000000000000000000000000000-probe.drv"


class LowerKind(enum.Enum):
    OVERLAY = enum.auto()
    FARM = enum.auto()


class LowerPathNeedsSync(Exception):
    """The lower store holds the path, and the engine may not copy its info up.

    Nix answers such a query and writes the upper database in the same call.
    An engine that only reads the store makes no such write, and gives no
    such answer.
    """


def _name(path: StorePath | str) -> str:
    return path.name if isinstance(path, StorePath) else StorePath(path=str(path)).name


class Lower:
    """A read-only engine under a store, and what of it the upper store reads."""

    def __init__(
        self,
        engine: StoreEngine,
        kind: LowerKind,
    ) -> None:
        #: The lower store's own engine. It never writes.
        self.engine = engine
        self.kind = kind
        #: The farm's path names (:attr:`LowerKind.FARM`); an overlay's lower store has none to read.
        self.names: frozenset[str] = frozenset()
        #: The keyings (``by_path``) whose realisation table the lower store holds. An overlay's holds both.
        self.realisations: frozenset[bool] = frozenset({True, False}) if kind is LowerKind.OVERLAY else frozenset()

    @property
    def layout(self) -> StoreLayout:
        return self.engine.layout

    @property
    def writes(self) -> bool:
        return self.engine.writes

    @property
    def db(self) -> LocalStoreDB:
        return self.engine.db

    @db.setter
    def db(self, db: LocalStoreDB) -> None:
        self.engine.db = db

    @property
    def makes_store(self) -> bool:
        """Whether the upper store makes the lower store when it opens with no daemon (``local-overlay-store.cc:50``)."""
        return self.kind is LowerKind.OVERLAY

    async def open(self) -> bool:
        """Open the lower database; False when it does not open. A farm's names and tables are read here."""
        # A farm's layout says immutable: the open reads no `-wal` and takes no lock.
        self.db = await LocalStoreDB.open(self.layout, read_only=self.kind is LowerKind.OVERLAY)
        if not self.db.active:
            return False
        if self.kind is LowerKind.FARM:
            await self.load()
        return True

    async def load(self) -> None:
        """Read the farm's path names, and which realisation tables it holds. Its database is open.

        Nix makes a table only with ``ca-derivations`` on, and 2.34 keys it by hash (``Realisations``) where
        2.35 keys it by path (``BuildTraceV3``). Measured: a farm the node's 2.35 filled held only the
        second, and a pod's 2.34 asked the first.
        """
        self.names = frozenset(path.name for path in await self.engine.query_all_valid_paths())
        held: set[bool] = set()
        for by_path in (True, False):
            try:
                await self.engine.query_realisation(_PROBE_DRV, "out", by_path=by_path)
            except DatabaseError:
                continue
            held.add(by_path)
        self.realisations = frozenset(held)

    async def close(self) -> None:
        await self.db.close()

    def holds_files_of(self, path: StorePath | str) -> bool:
        """Whether *path*'s files are in the lower directory and not under the upper store directory."""
        return self.holds_name(_name(path))

    def holds_name(self, base_name: str) -> bool:
        """:meth:`holds_files_of` of a base name of the store directory."""
        return self.kind is LowerKind.FARM and base_name in self.names

    def files_of(self, path: StorePath | str) -> Path:
        return self.layout.real_path(path)
