"""The store pynixd serves for a `local` spec that reads a database (`docs/design/store-architecture.md`, step 9)."""

from __future__ import annotations

from typing import TYPE_CHECKING

from .bucket_store import BucketStore
from .local_db import DiskDBStore, LocalDBStore
from .local_engine_store import LocalEngineStore

if TYPE_CHECKING:
    from ..config import LocalSocketStoreSpec

type ServedLocalStore = LocalDBStore | BucketStore | LocalEngineStore
"""What `local_store_for` builds."""


def local_store_for(spec: LocalSocketStoreSpec) -> ServedLocalStore:
    """pynixd's own store for *spec*: a `BucketStore` for a `bucket`, a `LocalEngineStore` for a disk with no
    daemon, else a `DiskDBStore`, a `LocalDBStore` that routes each operation to the engine or the daemon."""
    if spec.bucket is not None:
        return BucketStore(spec)
    if not spec.mode.has_daemon:
        return LocalEngineStore(spec)
    return DiskDBStore(spec)
