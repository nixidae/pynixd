"""The `impure-cache` derivation plugin: a named directory that outlives the build, one build at a time.

An experiment, described in `docs/design/impure-cache.md`. A derivation that requires the feature names a cache with `impureCacheKey`. The plugin binds
`<cache_root>/<key>/tree` at `/build/impure-cache` (`IN_SANDBOX`), writable, and holds `<key>.lock` for the whole build, so builds of one
key queue and builds of different keys run side by side.

Files in the tree belong to root on disk. The bind is an idmapped mount that shows them as the build user's, so
any build user may set their mtimes, as git, ninja, siso and cargo do. Without it each build user sees the last
one's files unmapped, and a chown of a Chromium tree takes minutes. The mount is `nosuid,nodev`.

With a :class:`~pynixd_store.builder.tree_bucket.TreeBucket`, the plugin fills the tree from a bucket before the build and saves it there after one that
passed (``docs/design/cache-in-a-bucket.md``). The lock then lasts until the save ends. Such a key can have several trees, each with a name,
a directory ``<key>@<name>`` and a lock of its own (``docs/design/named-trees.md``).

The output's path names the derivation, not the cache: what a build writes depends on what the last build left.
The tree needs a file system with idmapped mounts: ext4, xfs, btrfs, tmpfs. NFS (EFS, FSx) has none.
"""

from __future__ import annotations

import contextlib
import errno
import fcntl
import os
import re
import secrets
import shutil
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Final

import anyio
import anyio.to_thread

from ..threads import own_thread
from .clone_mount import MOUNTS, Held, Owner, mount_clone, unmount
from .env import SANDBOX_BUILD_DIR
from .plugin import (
    IMPURE_CACHE_FEATURE,
    SHARED_TREE,
    TREE_NAME,
    PluginError,
    Reclaimable,
    SandboxAdditions,
    SandboxBind,
    SandboxShape,
)
from .tree_bucket import DELETING, filling_directory, forget_mark, tree_directory

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

    from nix_daemon_protocol.basic_derivation import BasicDerivation

    from .plugin import Lasting, PluginBuild
    from .tree_bucket import TreeBucket

FEATURE: Final = IMPURE_CACHE_FEATURE
KEY_ATTRIBUTE: Final = "impureCacheKey"
IN_SANDBOX: Final = f"{SANDBOX_BUILD_DIR}/impure-cache"
"""Inside the build directory, not at the root: nixpkgs' cc and ld wrappers refuse an absolute path outside the
store, `/tmp` and `$NIX_BUILD_TOP` (`NIX_ENFORCE_PURITY`), and a build in the tree links by absolute path, as
rustc does. The bind mounts after the build directory's own, so it lands on top of it."""
VARIABLE: Final = "PYNIXD_IMPURE_CACHE"
_KEY: Final = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,63}")
_DIRECTORY: Final = re.compile(rf"{_KEY.pattern}(?:@{TREE_NAME})?")
"""The directory of a key, ``abc``, or of a named tree of it, ``abc@phone``. Not ``abc@``, and not what starts with a dot."""
_TEARDOWN_SECONDS: Final = 30


def key_refusal(drv: BasicDerivation) -> str | None:
    """Why *drv* names no usable cache, or `None`. Pure."""
    key = drv.env.get(KEY_ATTRIBUTE)
    if key is None:
        return f"the feature '{FEATURE}' needs the attribute '{KEY_ATTRIBUTE}', the cache's name"
    if not _KEY.fullmatch(key):
        return f"'{KEY_ATTRIBUTE}' must match {_KEY.pattern}, not {key!r}"
    return None


@dataclass(frozen=True, slots=True)
class ImpureCachePlugin:
    cache_root: Path
    trees: TreeBucket | None = None
    """Where the trees are kept when no machine runs. ``None``: only on this machine."""

    @property
    def name(self) -> str:
        return FEATURE

    @property
    def feature(self) -> str:
        return FEATURE

    def refusal(self, build: PluginBuild) -> str | None:
        if not build.on_host:
            return f"the feature '{FEATURE}' builds only in pynixd's sandbox on the host, not in a VM or pod"
        if self.trees is None and build.tree != SHARED_TREE:
            return f"a rule gives the build {build.tree.words()}, and '{FEATURE}' has no bucket on this machine"
        return key_refusal(build.drv)

    def shape(self, drv: BasicDerivation) -> SandboxShape:
        del drv
        return SandboxShape()

    @contextlib.asynccontextmanager
    async def prepare(self, build: PluginBuild) -> AsyncIterator[SandboxAdditions]:
        key = build.drv.env[KEY_ATTRIBUTE]
        directory = tree_directory(key, build.tree.to)
        async with contextlib.AsyncExitStack() as own:
            if self.trees is None:
                await own.enter_async_context(self._locked(key))
                # A build without the bucket changes the tree, so the mark says too little when the bucket comes back.
                await anyio.to_thread.run_sync(forget_mark, self.cache_root / key, limiter=own_thread())
            elif (lasting := build.lasting) is None:
                raise PluginError("a tree in a bucket needs a build that says how it ended")
            else:
                await lasting.enter_async_context(self._kept(self.trees, key, build, lasting))
            tree = self.cache_root / directory / "tree"
            mount = await anyio.to_thread.run_sync(_mount_tree, self.cache_root, tree, build, limiter=own_thread())
            try:
                yield SandboxAdditions(binds=(SandboxBind(IN_SANDBOX, mount),), env={VARIABLE: IN_SANDBOX})
            finally:
                with anyio.CancelScope(shield=True), anyio.move_on_after(_TEARDOWN_SECONDS):
                    await anyio.to_thread.run_sync(unmount, mount, limiter=own_thread())

    @contextlib.asynccontextmanager
    async def _kept(self, trees: TreeBucket, key: str, build: PluginBuild, lasting: Lasting) -> AsyncIterator[None]:
        """The tree of *build*, with its lock, from its restore to its save."""
        async with self._locked(tree_directory(key, build.tree.to)):
            async with trees.restored(self.cache_root, key, build):
                yield
            if lasting.passed:
                await trees.save(self.cache_root, key, build)

    @contextlib.asynccontextmanager
    async def _locked(self, directory: str) -> AsyncIterator[None]:
        lock = KeyLock(self.cache_root, directory)
        try:
            # A thread, so a build waiting on another of its key blocks no event loop. The other one can take hours, so
            # a cancel leaves the thread behind, and `KeyLock` frees what it gets then.
            await anyio.to_thread.run_sync(lock.open_key, abandon_on_cancel=True, limiter=own_thread())
            yield
        finally:
            with anyio.CancelScope(shield=True), anyio.move_on_after(_TEARDOWN_SECONDS):
                await anyio.to_thread.run_sync(lock.close, limiter=own_thread())

    async def reclaimable(self) -> list[Reclaimable]:
        return await anyio.to_thread.run_sync(caches, self.cache_root)

    async def reclaim(self, piece: Reclaimable, need: int | None) -> int | None:
        del need  # A build tree goes whole: half of one is a tree ninja cannot trust.
        return await anyio.to_thread.run_sync(delete_cache, self.cache_root, piece.name)


class KeyLock(Held[int]):
    """The lock of one build on its cache. :meth:`close` also ends a wait that nobody waits for any more."""

    def __init__(self, cache_root: Path, directory: str) -> None:
        super().__init__(close_key)
        self.cache_root = cache_root
        self.directory = directory

    def open_key(self) -> None:
        """Blocks until no other build has the directory. Call it from a worker thread."""
        self.keep(open_key(self.cache_root, self.directory))


def _mount_tree(cache_root: Path, tree: Path, build: PluginBuild) -> Path:
    source = os.open(tree, os.O_PATH | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC)
    try:
        return mount_clone(cache_root, source, build.drv_path.name, owner=Owner.all_of(build.user))
    finally:
        os.close(source)


def open_key(cache_root: Path, directory: str) -> int:
    """The lock of *directory*, which is a key or :func:`~pynixd_store.builder.tree_bucket.tree_directory`, held.
    Blocks until no other build has it."""
    cache_root.mkdir(mode=0o700, parents=True, exist_ok=True)
    lock = os.open(cache_root / f"{directory}.lock", os.O_RDWR | os.O_CREAT | os.O_CLOEXEC | os.O_NOFOLLOW, 0o600)
    try:
        fcntl.flock(lock, fcntl.LOCK_EX)
    except BaseException:
        os.close(lock)
        raise
    (cache_root / directory / "tree").mkdir(mode=0o755, parents=True, exist_ok=True)
    return lock


def close_key(lock: int) -> None:
    """Mark the cache used now, and free its lock."""
    try:
        os.utime(lock)
    finally:
        os.close(lock)


def caches(cache_root: Path) -> list[Reclaimable]:
    try:
        entries = list(os.scandir(cache_root))
    except FileNotFoundError:
        return []
    pieces: list[Reclaimable] = []
    for entry in entries:
        if not entry.is_dir(follow_symlinks=False) or entry.name == MOUNTS:
            continue
        try:
            st = entry.stat(follow_symlinks=False)
        except FileNotFoundError:  # a build of another key deletes what is left over
            continue
        if entry.name.startswith(DELETING) or filling_directory(entry.name) is not None:
            pieces.append(Reclaimable(entry.name, st.st_mtime, st.st_dev, garbage=True))
        elif _DIRECTORY.fullmatch(entry.name):
            try:
                used = (cache_root / f"{entry.name}.lock").lstat().st_mtime
            except FileNotFoundError:
                used = st.st_mtime
            pieces.append(Reclaimable(entry.name, used, st.st_dev))
    return pieces


def delete_cache(cache_root: Path, name: str) -> int | None:
    """Delete the cache *name*; `None` while a build holds it."""
    if name.startswith(DELETING):
        return _remove(cache_root / name)
    # A tree that nobody finished goes too, unless the build that fills it runs.
    directory = filling_directory(name) or name
    if not _DIRECTORY.fullmatch(directory):
        raise ValueError(f"{name!r} names no cache")
    lock = os.open(cache_root / f"{directory}.lock", os.O_RDWR | os.O_CREAT | os.O_CLOEXEC | os.O_NOFOLLOW, 0o600)
    try:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as e:
            if e.errno != errno.EWOULDBLOCK:
                raise
            return None
        doomed = cache_root / f"{DELETING}{directory}-{secrets.token_hex(4)}"
        try:
            (cache_root / name).rename(doomed)
        except FileNotFoundError:
            return 0
    finally:
        os.close(lock)
    return _remove(doomed)


def _remove(tree: Path) -> int:
    inodes: dict[tuple[int, int], int] = {}
    for root, dirs, files in os.walk(tree, followlinks=False):
        for path in (root, *(os.path.join(root, name) for name in (*dirs, *files))):
            with contextlib.suppress(FileNotFoundError):
                st = os.lstat(path)
                inodes[st.st_dev, st.st_ino] = st.st_blocks * 512
    shutil.rmtree(tree)
    return sum(inodes.values())
