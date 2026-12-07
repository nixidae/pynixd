"""BucketStore: pynixd's store whose NARs and narinfos are in a bucket, served as its engine store.

`docs/design/store-architecture.md`, step 9a. A bucket store holds no file on this machine and runs no daemon, so no
route leads to a daemon, and the store has nothing to route: the engine store answers every operation itself.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, final

from ..op_routes import routes_for
from .abilities import LogStore, NarHashIndex, PolicyGcStore, SignatureStore, VerifyStore
from .engine_store import EngineStore
from .local_db import LocalDBStore
from .sandbox_builder import PostBuildHook
from .wire_methods import WireBuilds, WireIndex, WireWrites

if TYPE_CHECKING:
    from ..config import LocalSocketStoreSpec


@final
class BucketStore(
    EngineStore,
    WireWrites,
    WireIndex,
    WireBuilds,
    PolicyGcStore,
    SignatureStore,
    NarHashIndex,
    LogStore,
    VerifyStore,
):
    """A bucket store (nixidae/nixidae#1845): no optimise and no builds here. Build logs go to the bucket, and
    verify checks its objects against the database.

    `WireBuilds` is a stage, as on `LocalDBStore`: the goals send EnsurePath and QueryMissing through `execute`,
    and the host refuses them, until `DaemonSubstitution` takes them (step 9c).
    """

    def __init__(self, spec: LocalSocketStoreSpec) -> None:
        if spec.bucket is None:
            raise TypeError(f"store {spec.store_id} names no bucket: `local_store_for` builds its store")
        mode = spec.mode
        super().__init__(
            spec,
            routes_for(EngineStore.OWNED, spec.op_routes, has_daemon=mode.has_daemon, pynixd_writes=mode.pynixd_writes),
        )
        #: Nix's post-build hook, after a build into this store on another one.
        self.post_build_hook: PostBuildHook = PostBuildHook(self, spec)


def local_store_for(spec: LocalSocketStoreSpec) -> LocalDBStore | BucketStore:
    """pynixd's own store for *spec*: a `BucketStore` for a `bucket`, else a `LocalDBStore`."""
    if spec.bucket is not None:
        return BucketStore(spec)
    return LocalDBStore(spec)
