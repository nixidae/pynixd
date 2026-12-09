"""The store pynixd serves for a `local` spec that reads a database (`docs/design/store-architecture.md`, step 9)."""

from __future__ import annotations

from typing import TYPE_CHECKING

from .bucket_store import BucketStore
from .local_engine_store import LocalEngineStore
from .routed_store import RoutedStore

if TYPE_CHECKING:
    from ..config import LocalSocketStoreSpec

type ServedLocalStore = RoutedStore | BucketStore | LocalEngineStore
"""What `local_store_for` builds."""


def local_store_for(spec: LocalSocketStoreSpec) -> ServedLocalStore:
    """pynixd's own store for *spec*: a `BucketStore` for a `bucket`, else a `LocalEngineStore`.

    A spec whose mode has a daemon is a relay (`LocalStore`), which reads no database: `spec.to_store` builds it.
    """
    if spec.mode.has_daemon:
        raise ValueError(
            f"store {spec.store_id}: pynixd serves no database beside a Nix daemon; a relay is a LocalStore"
        )
    if spec.bucket is not None:
        return BucketStore(spec)
    return LocalEngineStore(spec)
