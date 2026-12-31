"""A local store as a substituter: the :class:`LocalStore` that a path, ``local://<root>`` or ``local?root=`` opens.

NIX-DEVIATION (#27): Nix opens such a store as it opens its own. It takes the big lock in ``db/`` and migrates an
old schema (``local-store.cc:232``, ``:255``), so a substituter it only reads from changes. pynixd opens the database
read-only (:meth:`LocalStoreDB.open`) and dumps each NAR from the files, so the store stays as it was. A database that
needs a migration does not open, and the daemon answers for the substituter. Reverse it if such stores are common.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from pynixd_store.content import dump_tree
from pynixd_store.engine import StoreEngine
from pynixd_store.local_store_db import DatabaseError, LocalStoreDB

from .. import metrics
from ..exceptions import BackendError, CacheFault
from ..serde import Realisation, StorePath
from .abilities import LocalFSStore
from .wire_adapter import NativeStore

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Iterable, Mapping
    from pathlib import Path

    from nix_daemon_protocol.valid_path_info import ValidPathInfo
    from pynixd_store.db_slots import DatabaseSlots
    from pynixd_store.drv_parser import Derivation

    from ..config import LocalStoreSubstituterSpec
    from ..serde import DrvOutput


async def _no_settings() -> Mapping[str, Any]:
    """The engine reads no setting: it only answers queries."""
    return {}


def _nothing_cached(_path: StorePath) -> None:
    """The store never changes under this engine, so nothing above it is stale."""


class LocalStoreSubstituter(NativeStore, LocalFSStore):
    """A local store at a chroot root that pynixd reads and never changes."""

    def __init__(self, spec: LocalStoreSubstituterSpec) -> None:
        super().__init__(spec)
        self.root = spec.store_path
        self.layout = spec.layout()
        self.engine = StoreEngine(
            self.layout, writes=False, read_config=_no_settings, on_change=_nothing_cached, name=str(self.store_id)
        )

    def human_readable_uri(self) -> str:
        return f"local?root={self.root}"

    async def start(self, sync_paths: bool = True) -> None:
        if self._started:
            return
        db = await LocalStoreDB.open(self.layout, read_only=True)
        if not db.active:
            raise BackendError(f"pynixd: store {self.store_id} has no database that pynixd can read")
        self.engine.db = db
        metrics.STORE_DATABASES.register(self.store_id, db)
        self._started = True

    @property
    def database_queues(self) -> dict[str, DatabaseSlots]:
        return self.engine.db.queues

    async def close(self) -> None:
        await self.engine.db.close()
        self._started = False

    async def read_derivation(self, drv_store_path: StorePath | str) -> Derivation | None:
        return await self.engine.read_derivation(str(drv_store_path))

    async def is_valid_path(self, path: StorePath) -> bool:
        return await self.engine.is_valid_path(str(path))

    async def query_path_info(self, path: StorePath) -> ValidPathInfo | None:
        return await self.engine.query_path_info(str(path))

    async def query_path_from_hash_part(self, hash_part: str) -> StorePath | None:
        found = await self.engine.query_path_from_hash_part(hash_part)
        return None if found is None else StorePath(path=str(found))

    async def query_valid_paths(self, paths: Iterable[StorePath], *, substitute: bool = False) -> set[StorePath]:
        """The valid ones of *paths*. The store substitutes nothing, so *substitute* changes nothing."""
        del substitute
        return await self.engine.query_valid_paths(str(path) for path in paths)

    def files_of(self, path: StorePath) -> Path:
        """The store never changes under pynixd, so a path its database holds is its files."""
        return self.layout.real_store_dir / path.name

    def read_nar(self, path: StorePath, nar_size: int) -> AsyncGenerator[bytes]:
        """The NAR of *path*, dumped from the store's files (``Store::narFromPath``, ``store-api.cc:334``)."""
        del nar_size
        return dump_tree(self.files_of(path))

    async def find_realisation(self, key: DrvOutput, drv_path: StorePath, *, by_path: bool) -> Realisation | None:
        """The store's build trace, keyed as pynixd's own Nix keys it: that Nix is the one that would open this store."""
        try:
            found = await self.engine.query_realisation(
                drv_path.name if by_path else key.drv_hash, key.output_name, by_path=by_path
            )
        except DatabaseError as ex:
            raise CacheFault(f"store {self.store_id}: cannot read its realisations") from ex
        if found is None:
            return None
        out_path, signatures = found
        return Realisation(id=key, out_path=out_path, signatures=signatures)
