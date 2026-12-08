"""The store pynixd serves for a `local` spec that reads a database (`docs/design/store-architecture.md`, step 9)."""

from __future__ import annotations

from typing import TYPE_CHECKING

from .bucket_store import BucketStore
from .local_db import LocalDBStore

if TYPE_CHECKING:
    from ..config import LocalSocketStoreSpec

type ServedLocalStore = LocalDBStore | BucketStore
"""What `local_store_for` builds."""


def local_store_for(spec: LocalSocketStoreSpec) -> ServedLocalStore:
    """pynixd's own store for *spec*: a `BucketStore` for a `bucket`, else a `LocalDBStore`."""
    if spec.bucket is not None:
        return BucketStore(spec)
    return LocalDBStore(spec)
