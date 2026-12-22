"""The ``containerfile`` derivation plugin: a container engine in the sandbox builds a Containerfile.

nixidae/nixidae#1944. The derivation's builder runs the engine (buildah, BuildKit, ...) as root of a ``uid-range``
build: the engine's own containers get the slot's 65536 ids. The derivation names the engine; this plugin knows
none of them. It gives what Nix's sandbox refuses an input-addressed build:

- the network, so the engine pulls base images and a ``RUN`` step fetches what it fetches;
- no syscall filter, so a layer that holds a setuid file unpacks (Debian's and Ubuntu's do);
- a cache directory that outlives the build, where the engine keeps its layers.

The output's path names the derivation, not the content: a build again gives other bytes. The cost is in
``docs/design/containerfile.md``.

The cache is one directory per ``auto-allocate-uids`` slot. A file there belongs to the ids of the slot that
wrote it, and another slot's build would see them unmapped. A slot builds one derivation at a time, so the
engine's cache needs no lock against another build. The allocator takes the lowest free slot, so builds one
after another share slot 0's cache.

The collector deletes a slot's cache whole (nixidae/nixidae#1946). ``uid-<uid>.lock`` beside the cache keeps it
from a build: a build holds the lock while it runs, and the collector takes it only to rename the cache away.
The lock's modification time is when a build last ended. It is outside the bind, where the build cannot set it.
"""

from __future__ import annotations

import contextlib
import errno
import fcntl
import os
import re
import secrets
import shutil
import stat
from dataclasses import dataclass
from pathlib import Path
from types import MappingProxyType
from typing import TYPE_CHECKING, Final

import anyio
import anyio.to_thread

from ..hintfmt import magenta
from . import users as build_users
from .plugin import CONTAINERFILE_FEATURE, Reclaimable, SandboxAdditions, SandboxBind, SandboxShape

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

    from nix_daemon_protocol.basic_derivation import BasicDerivation

    from .plugin import PluginBuild

FEATURE: Final = CONTAINERFILE_FEATURE
CACHE_IN_SANDBOX: Final = "/containerfile-cache"
"""At the top: the helper makes each directory above a bind as host root, which the build does not own, and an
engine writes under ``/var``. A ``uid-range`` build owns ``/`` and may mount over ``/var``."""
CACHE_VARIABLE: Final = "PYNIXD_CONTAINERFILE_CACHE"
"""Where the builder finds the cache. Unset: the builder keeps its layers in its build directory."""
CACHE_MAX_VARIABLE: Final = "PYNIXD_CONTAINERFILE_CACHE_MAX_BYTES"
"""The most an engine's cache keeps after a build. Unset: the engine's own default."""

SHAPE: Final = SandboxShape(network=True, filter_syscalls=False)

_SLOT: Final = re.compile(r"uid-[0-9]+")
_DELETING: Final = ".deleting-"
"""A cache renamed away to be deleted. One that a crash left behind goes at the next pass."""
_TEARDOWN_SECONDS: Final = 10


@dataclass(frozen=True, slots=True)
class ContainerfilePlugin:
    cache_root: Path
    """Holds ``uid-<first uid of the slot>`` and its ``.lock`` for each slot that built."""
    cache_max_bytes: int | None = None
    """What the builder prunes each engine's cache to after a build, or ``None`` for the engine's own default."""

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
        lock, cache = await anyio.to_thread.run_sync(open_slot, self.cache_root, user)
        env = {CACHE_VARIABLE: CACHE_IN_SANDBOX}
        if self.cache_max_bytes is not None:
            env[CACHE_MAX_VARIABLE] = str(self.cache_max_bytes)
        try:
            yield SandboxAdditions(binds=(SandboxBind(CACHE_IN_SANDBOX, cache),), env=MappingProxyType(env))
        finally:
            # Shielded: a cancelled build still marks the cache used and frees the lock.
            with anyio.CancelScope(shield=True), anyio.move_on_after(_TEARDOWN_SECONDS):
                await anyio.to_thread.run_sync(close_slot, lock)

    async def reclaimable(self) -> list[Reclaimable]:
        return await anyio.to_thread.run_sync(slot_caches, self.cache_root)

    async def reclaim(self, piece: Reclaimable, need: int | None) -> int | None:
        del need  # A slot's cache goes whole: the engines index their layers, and a part would corrupt them.
        return await anyio.to_thread.run_sync(delete_slot, self.cache_root, piece.name)


def open_slot(cache_root: Path, user: build_users.BuildUser) -> tuple[int, Path]:
    """The lock of *user*'s slot, held, and the slot's cache, made on first use. Blocks while the collector
    renames the cache away, which takes no longer than a ``rename``."""
    _make_root(cache_root)
    lock = _open_lock(cache_root, f"uid-{user.uid}")
    try:
        fcntl.flock(lock, fcntl.LOCK_EX)
        return lock, slot_cache(cache_root, user)
    except BaseException:
        os.close(lock)
        raise


def close_slot(lock: int) -> None:
    """Mark the slot's cache used now, and free its lock."""
    try:
        os.utime(lock)
    finally:
        os.close(lock)


def slot_cache(cache_root: Path, user: build_users.BuildUser) -> Path:
    """The cache of *user*'s slot, made on first use: the slot's root owns it, and nobody else reads it.

    Each directory above it must not be writable by others: a build user could otherwise replace it with a link
    to a path of its choice, which the next build binds writable.
    """
    _make_root(cache_root)
    cache = cache_root / f"uid-{user.uid}"
    # Exists already: the slot built before. The check below holds either way.
    with contextlib.suppress(FileExistsError):
        cache.mkdir(mode=0o700)
        os.chown(cache, user.uid, user.gid)
    st = cache.lstat()
    if not stat.S_ISDIR(st.st_mode) or (st.st_uid, st.st_gid) != (user.uid, user.gid):
        raise RuntimeError(f"the containerfile cache {cache} is not a directory of the slot's root, uid {user.uid}")
    return cache


def slot_caches(cache_root: Path) -> list[Reclaimable]:
    """Each slot's cache under *cache_root*, and each cache a crash left half deleted. Blocks."""
    try:
        entries = list(os.scandir(cache_root))
    except FileNotFoundError:
        return []
    pieces: list[Reclaimable] = []
    for entry in entries:
        if not entry.is_dir(follow_symlinks=False):
            continue
        st = entry.stat(follow_symlinks=False)
        if entry.name.startswith(_DELETING):
            pieces.append(Reclaimable(entry.name, st.st_mtime, st.st_dev, garbage=True))
        elif _SLOT.fullmatch(entry.name):
            try:
                used = (cache_root / f"{entry.name}.lock").lstat().st_mtime
            except FileNotFoundError:
                used = st.st_mtime
            pieces.append(Reclaimable(entry.name, used, st.st_dev))
    return pieces


def delete_slot(cache_root: Path, name: str) -> int | None:
    """Delete the cache *name*, and answer the bytes it held; ``None`` while a build holds its lock. Blocks."""
    if name.startswith(_DELETING):
        return _remove(cache_root / name)
    if not _SLOT.fullmatch(name):
        raise ValueError(f"{name!r} names no slot's cache")
    lock = _open_lock(cache_root, name)
    try:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as e:
            if e.errno != errno.EWOULDBLOCK:
                raise
            return None
        doomed = cache_root / f"{_DELETING}{name}-{secrets.token_hex(4)}"
        try:
            (cache_root / name).rename(doomed)
        except FileNotFoundError:
            return 0
    finally:
        # The lock file stays: a build that waits on it holds its inode, and a new file would be a second lock.
        os.close(lock)
    return _remove(doomed)


def _make_root(cache_root: Path) -> None:
    cache_root.mkdir(mode=0o700, parents=True, exist_ok=True)
    build_users.check_not_world_writable(cache_root)


def _open_lock(cache_root: Path, name: str) -> int:
    return os.open(cache_root / f"{name}.lock", os.O_RDWR | os.O_CREAT | os.O_CLOEXEC | os.O_NOFOLLOW, 0o600)


def _remove(tree: Path) -> int:
    """Delete *tree* and answer the bytes its blocks held. It is the build's tree: never follow a link in it."""
    inodes: dict[tuple[int, int], int] = {}
    for root, dirs, files in os.walk(tree, followlinks=False):
        for path in (root, *(os.path.join(root, name) for name in (*dirs, *files))):
            with contextlib.suppress(FileNotFoundError):
                st = os.lstat(path)
                # A hard link's blocks count once.
                inodes[st.st_dev, st.st_ino] = st.st_blocks * 512
    shutil.rmtree(tree)
    return sum(inodes.values())
