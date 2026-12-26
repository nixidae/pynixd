"""BucketStore: pynixd's store whose NARs and narinfos are in a bucket, served as its engine store.

``docs/design/store-architecture.md``, step 9a. A bucket store holds no file on this machine and runs no daemon, so no
route leads to a daemon, and the store has nothing to route: the engine store answers every operation itself.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, final

from pynixd_store.bucket_gc import BucketMeter, BucketPlanner

from .abilities import LogStore, NarHashIndex, PolicyGcStore, SignatureStore, VerifyStore
from .engine_store import EngineStore
from .sandbox_builder import PostBuildHook
from .wire_methods import WireIndex, WireWrites

if TYPE_CHECKING:
    from ..config import LocalSocketStoreSpec


@final
class BucketStore(
    EngineStore,
    WireWrites,
    WireIndex,
    PolicyGcStore,
    SignatureStore,
    NarHashIndex,
    LogStore,
    VerifyStore,
):
    """A bucket store (nixidae/nixidae#1845): no optimise and no builds here. Build logs go to the bucket, and
    verify checks its objects against the database.
    """

    def __init__(self, spec: LocalSocketStoreSpec) -> None:
        if spec.bucket is None:
            raise TypeError(f"store {spec.store_id} names no bucket: `local_store_for` builds its store")
        super().__init__(spec)
        if self.bucket is None:
            raise RuntimeError(f"store {spec.store_id} opened no bucket")
        self.bucket_capacity: int | None = spec.bucket_capacity
        self.meter = BucketMeter(self.bucket)
        #: Nix's post-build hook, after a build into this store on another one.
        self.post_build_hook: PostBuildHook = PostBuildHook(self, spec)

    def garbage_planner(self) -> BucketPlanner:
        return BucketPlanner(
            self.layout, self.db, capacity=self.bucket_capacity, meter=self.meter, asked=self.engine.asked
        )
