"""The `containerfile` derivation plugin: a container engine in the sandbox builds a Containerfile.

nixidae/nixidae#1944. The derivation's builder runs the engine (buildah, BuildKit, ...) as root of a `uid-range`
build: the engine's own containers get the slot's 65536 ids. The derivation names the engine; this plugin knows
none of them. It gives what Nix's sandbox refuses an input-addressed build:

- the network, so the engine pulls base images and a `RUN` step fetches what it fetches;
- no syscall filter, so a layer that holds a setuid file unpacks (Debian's and Ubuntu's do);
- a cache directory that outlives the build, where the engine keeps its layers.

The output's path names the derivation, not the content: a build again gives other bytes. The cost is in
`docs/design/containerfile.md`.

The cache is one directory per `auto-allocate-uids` slot. A file there belongs to the ids of the slot that
wrote it, and another slot's build would see them unmapped. A slot builds one derivation at a time, so the
engine's cache needs no lock of its own. The allocator takes the lowest free slot, so builds one after another
share slot 0's cache.
"""

from __future__ import annotations

import contextlib
import os
import stat
from dataclasses import dataclass
from types import MappingProxyType
from typing import TYPE_CHECKING, Final

import anyio.to_thread

from ..hintfmt import magenta
from . import users as build_users
from .plugin import SandboxAdditions, SandboxBind, SandboxShape

if TYPE_CHECKING:
    from collections.abc import AsyncIterator
    from pathlib import Path

    from nix_daemon_protocol.basic_derivation import BasicDerivation

    from .plugin import PluginBuild

FEATURE: Final = "containerfile"
CACHE_IN_SANDBOX: Final = "/containerfile-cache"
"""At the top: the helper makes each directory above a bind as host root, which the build does not own, and an
engine writes under `/var`. A `uid-range` build owns `/` and may mount over `/var`."""
CACHE_VARIABLE: Final = "PYNIXD_CONTAINERFILE_CACHE"
"""Where the builder finds the cache. Unset: the builder keeps its layers in its build directory."""

SHAPE: Final = SandboxShape(network=True, filter_syscalls=False)


@dataclass(frozen=True, slots=True)
class ContainerfilePlugin:
    cache_root: Path
    """Holds `uid-<first uid of the slot>` for each slot that built."""

    @property
    def name(self) -> str:
        return FEATURE

    @property
    def feature(self) -> str:
        return FEATURE

    def refusal(self, build: PluginBuild) -> str | None:
        if "uid-range" not in build.drv.required_system_features:
            return (
                f"the feature '{magenta(FEATURE)}' needs '{magenta('uid-range')}' too: the engine is root over the "
                "ids of its containers"
            )
        if not build.on_host:
            return f"the feature '{magenta(FEATURE)}' builds only in pynixd's sandbox on the host, not in a VM or pod"
        if build.user is None or build.user.count < build_users.IDS_PER_BUILD:
            return f"the feature '{magenta(FEATURE)}' needs a build user of {build_users.IDS_PER_BUILD} ids"
        return None

    def shape(self, drv: BasicDerivation) -> SandboxShape:
        del drv
        return SHAPE

    @contextlib.asynccontextmanager
    async def prepare(self, build: PluginBuild) -> AsyncIterator[SandboxAdditions]:
        user = build.user
        if user is None:
            raise ValueError("a containerfile build runs as a build user; refusal() says so first")
        cache = await anyio.to_thread.run_sync(slot_cache, self.cache_root, user)
        yield SandboxAdditions(
            binds=(SandboxBind(CACHE_IN_SANDBOX, cache),),
            env=MappingProxyType({CACHE_VARIABLE: CACHE_IN_SANDBOX}),
        )


def slot_cache(cache_root: Path, user: build_users.BuildUser) -> Path:
    """The cache of *user*'s slot, made on first use: the slot's root owns it, and nobody else reads it.

    Each directory above it must not be writable by others: a build user could otherwise replace it with a link
    to a path of its choice, which the next build binds writable.
    """
    cache_root.mkdir(mode=0o700, parents=True, exist_ok=True)
    build_users.check_not_world_writable(cache_root)
    cache = cache_root / f"uid-{user.uid}"
    # Exists already: the slot built before. The check below holds either way.
    with contextlib.suppress(FileExistsError):
        cache.mkdir(mode=0o700)
        os.chown(cache, user.uid, user.gid)
    st = cache.lstat()
    if not stat.S_ISDIR(st.st_mode) or (st.st_uid, st.st_gid) != (user.uid, user.gid):
        raise RuntimeError(f"the containerfile cache {cache} is not a directory of the slot's root, uid {user.uid}")
    return cache
