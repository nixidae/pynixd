"""LocalEngineStore: pynixd's store whose paths are files on this machine and that runs no daemon.

``docs/design/store-architecture.md``, step 9b. With no daemon every route is pynixd's, so the store has nothing to
route: the engine store answers every operation itself, and its sandbox builds into it.
"""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING, final

import anyio

from pynixd_store.builder.settings import enforcement_error
from pynixd_store.builder.site import NO_OWN_PROC, fresh_proc_here

from .abilities import (
    LocalBuildStore,
    LogStore,
    NarHashIndex,
    OptimiseStore,
    PolicyGcStore,
    SignatureStore,
    VerifyStore,
)
from .engine_store import EngineStore
from .sandbox_builder import PostBuildHook, SandboxBuilder
from .wire_methods import WireIndex, WireWrites

if TYPE_CHECKING:
    from ..config import LocalSocketStoreSpec
    from ..serde import StorePath


@final
class LocalEngineStore(
    EngineStore,
    WireWrites,
    WireIndex,
    PolicyGcStore,
    SignatureStore,
    NarHashIndex,
    LogStore,
    VerifyStore,
    OptimiseStore,
    LocalBuildStore,
):
    """A disk store with no daemon: a chroot, an overlay, a lower store, or ``/``.

    A read-only one declares the same: it refuses at its first write, as Nix's ``local?read-only=true`` does
    (``test_nixft_read_only_store.py`` holds the text).
    """

    def __init__(self, spec: LocalSocketStoreSpec) -> None:
        if spec.bucket is not None:
            raise TypeError(f"store {spec.store_id} keeps its paths in a bucket: `local_store_for` builds its store")
        super().__init__(spec)
        #: Nix's post-build hook, after a build into this store here or elsewhere.
        self.post_build_hook: PostBuildHook = PostBuildHook(self, spec)
        self.sandbox_builder: SandboxBuilder = SandboxBuilder(self, spec, self.post_build_hook)

    async def start(self, sync_paths: bool = True) -> None:
        """Open the store, unless Nix's settings for it contradict ``enforce_sandbox``: nix.conf and ``NIX_CONFIG``
        count too, which the spec does not show. Nor where ``require_own_proc`` would refuse every build."""
        if self.enforce_sandbox and (error := enforcement_error(await self.engine.nix_config())):
            raise ValueError(f"store {self.store_id}: {error}")
        if self.sandbox_builder.require_own_proc:
            async with anyio.TemporaryDirectory(prefix="pynixd-proc-") as scratch:
                if not await fresh_proc_here(Path(scratch)):
                    raise ValueError(f"store {self.store_id}: {NO_OWN_PROC}")
        await super().start(sync_paths=sync_paths)

    def files_of(self, path: StorePath) -> Path:
        return self.engine.files_of(path)
