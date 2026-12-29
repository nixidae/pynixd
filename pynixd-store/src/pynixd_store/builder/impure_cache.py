"""The `impure-cache` derivation plugin: a named directory that outlives the build, one build at a time.

An experiment, described in `docs/design/impure-cache.md`. A derivation that requires the feature names a cache with `impureCacheKey`. The plugin binds
`<cache_root>/<key>/tree` at `/build/impure-cache` (`IN_SANDBOX`), writable, and holds `<key>.lock` for the whole build, so builds of one
key queue and builds of different keys run side by side.

Files in the tree belong to root on disk. The bind is an idmapped mount that shows them as the build user's, so
any build user may set their mtimes, as git, ninja, siso and cargo do. Without it each build user sees the last
one's files unmapped, and a chown of a Chromium tree takes minutes. The mount is `nosuid,nodev`.

The output's path names the derivation, not the cache: what a build writes depends on what the last build left.
The tree needs a file system with idmapped mounts: ext4, xfs, btrfs, tmpfs. NFS (EFS, FSx) has none.
"""

from __future__ import annotations

import contextlib
import ctypes
import errno
import fcntl
import os
import re
import secrets
import shutil
import threading
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Final

import anyio
import anyio.to_thread

from .env import SANDBOX_BUILD_DIR
from .plugin import IMPURE_CACHE_FEATURE, Reclaimable, SandboxAdditions, SandboxBind, SandboxShape

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

    from nix_daemon_protocol.basic_derivation import BasicDerivation

    from .plugin import PluginBuild
    from .users import BuildUser

FEATURE: Final = IMPURE_CACHE_FEATURE
KEY_ATTRIBUTE: Final = "impureCacheKey"
IN_SANDBOX: Final = f"{SANDBOX_BUILD_DIR}/impure-cache"
"""Inside the build directory, not at the root: nixpkgs' cc and ld wrappers refuse an absolute path outside the
store, `/tmp` and `$NIX_BUILD_TOP` (`NIX_ENFORCE_PURITY`), and a build in the tree links by absolute path, as
rustc does. The bind mounts after the build directory's own, so it lands on top of it."""
VARIABLE: Final = "PYNIXD_IMPURE_CACHE"
_KEY: Final = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,63}")
_DELETING: Final = ".deleting-"
_MOUNTS: Final = ".mounts"
_TEARDOWN_SECONDS: Final = 30

_SYS_OPEN_TREE: Final = 428
_SYS_MOVE_MOUNT: Final = 429
_SYS_MOUNT_SETATTR: Final = 442
_OPEN_TREE_CLONE: Final = 1
_OPEN_TREE_CLOEXEC: Final = 0o2000000
_AT_FDCWD: Final = -100
_AT_EMPTY_PATH: Final = 0x1000
_AT_RECURSIVE: Final = 0x8000
_MOVE_MOUNT_F_EMPTY_PATH: Final = 0x4
_MOUNT_ATTR_NOSUID: Final = 0x2
_MOUNT_ATTR_NODEV: Final = 0x4
_MOUNT_ATTR_IDMAP: Final = 0x00100000
_MNT_DETACH: Final = 2

_libc = ctypes.CDLL(None, use_errno=True)


class _MountAttr(ctypes.Structure):
    _fields_ = (
        ("attr_set", ctypes.c_uint64),
        ("attr_clr", ctypes.c_uint64),
        ("propagation", ctypes.c_uint64),
        ("userns_fd", ctypes.c_uint64),
    )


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

    @property
    def name(self) -> str:
        return FEATURE

    @property
    def feature(self) -> str:
        return FEATURE

    def refusal(self, build: PluginBuild) -> str | None:
        if not build.on_host:
            return f"the feature '{FEATURE}' builds only in pynixd's sandbox on the host, not in a VM or pod"
        return key_refusal(build.drv)

    def shape(self, drv: BasicDerivation) -> SandboxShape:
        del drv
        return SandboxShape()

    @contextlib.asynccontextmanager
    async def prepare(self, build: PluginBuild) -> AsyncIterator[SandboxAdditions]:
        key = build.drv.env[KEY_ATTRIBUTE]
        lock = KeyLock(self.cache_root, key)
        mount: Path | None = None
        try:
            # A thread, so a build waiting on another of its key blocks no event loop. The other one can take hours, so
            # a cancel leaves the thread behind, and `KeyLock` frees what it gets then.
            await anyio.to_thread.run_sync(lock.open_key, abandon_on_cancel=True)
            tree = self.cache_root / key / "tree"
            mount = await anyio.to_thread.run_sync(mount_for, self.cache_root, tree, build.user, build.drv_path.name)
            yield SandboxAdditions(binds=(SandboxBind(IN_SANDBOX, mount),), env={VARIABLE: IN_SANDBOX})
        finally:
            with anyio.CancelScope(shield=True), anyio.move_on_after(_TEARDOWN_SECONDS):
                if mount is not None:
                    await anyio.to_thread.run_sync(unmount, mount)
                await anyio.to_thread.run_sync(lock.close)

    async def reclaimable(self) -> list[Reclaimable]:
        return await anyio.to_thread.run_sync(caches, self.cache_root)

    async def reclaim(self, piece: Reclaimable, need: int | None) -> int | None:
        del need  # A build tree goes whole: half of one is a tree ninja cannot trust.
        return await anyio.to_thread.run_sync(delete_cache, self.cache_root, piece.name)


@dataclass(slots=True)
class KeyLock:
    """The lock of one build on its cache. :meth:`close` also ends a wait that nobody waits for any more."""

    cache_root: Path
    key: str
    _gate: threading.Lock = field(default_factory=threading.Lock, init=False)
    _held: int | None = field(default=None, init=False)
    _closed: bool = field(default=False, init=False)

    def open_key(self) -> None:
        """Blocks until no other build of the key runs. Call it from a worker thread."""
        lock = open_key(self.cache_root, self.key)
        with self._gate:
            if not self._closed:
                self._held = lock
                return
        os.close(lock)

    def close(self) -> None:
        with self._gate:
            self._closed = True
            held, self._held = self._held, None
        if held is not None:
            close_key(held)


def open_key(cache_root: Path, key: str) -> int:
    """The lock of *key*, held. Blocks until no other build of *key* runs."""
    cache_root.mkdir(mode=0o700, parents=True, exist_ok=True)
    lock = os.open(cache_root / f"{key}.lock", os.O_RDWR | os.O_CREAT | os.O_CLOEXEC | os.O_NOFOLLOW, 0o600)
    try:
        fcntl.flock(lock, fcntl.LOCK_EX)
    except BaseException:
        os.close(lock)
        raise
    (cache_root / key / "tree").mkdir(mode=0o755, parents=True, exist_ok=True)
    return lock


def close_key(lock: int) -> None:
    """Mark the cache used now, and free its lock."""
    try:
        os.utime(lock)
    finally:
        os.close(lock)


def mount_for(cache_root: Path, tree: Path, user: BuildUser | None, build: str) -> Path:
    """*tree*, mounted where the sandbox binds it from: idmapped to *user*, or a plain bind without build users."""
    mounts = cache_root / _MOUNTS
    mounts.mkdir(mode=0o700, exist_ok=True)
    target = mounts / f"{build}-{secrets.token_hex(4)}"
    target.mkdir(mode=0o700)
    detached = _check(
        _libc.syscall(
            _SYS_OPEN_TREE,
            _AT_FDCWD,
            os.fsencode(tree),
            _OPEN_TREE_CLONE | _OPEN_TREE_CLOEXEC | _AT_RECURSIVE,
        ),
        "open_tree",
    )
    try:
        attrs = _MOUNT_ATTR_NOSUID | _MOUNT_ATTR_NODEV
        userns = -1
        if user is not None:
            # Disk ids 0.. show as the build's ids: one for a build user, 65536 for a `uid-range` slot.
            userns = _userns(0, user.uid, user.count)
            attrs |= _MOUNT_ATTR_IDMAP
        try:
            attr = _MountAttr(attrs, 0, 0, max(userns, 0))
            _check(
                _libc.syscall(
                    _SYS_MOUNT_SETATTR,
                    detached,
                    b"",
                    _AT_EMPTY_PATH | _AT_RECURSIVE,
                    ctypes.byref(attr),
                    ctypes.sizeof(attr),
                ),
                "mount_setattr",
            )
        finally:
            if userns >= 0:
                os.close(userns)
        _check(
            _libc.syscall(_SYS_MOVE_MOUNT, detached, b"", _AT_FDCWD, os.fsencode(target), _MOVE_MOUNT_F_EMPTY_PATH),
            "move_mount",
        )
    except BaseException:
        os.rmdir(target)
        raise
    finally:
        os.close(detached)
    return target


def unmount(target: Path) -> None:
    _check(_libc.umount2(os.fsencode(target), _MNT_DETACH), f"unmounting {target}")
    os.rmdir(target)


def _userns(inside: int, outside: int, count: int) -> int:
    """An fd of a user namespace mapping *count* ids from *inside* to *outside*. `mount_setattr` reads the mapping
    as disk id (inside) to shown id (outside)."""
    ready_r, ready_w = os.pipe()
    go_r, go_w = os.pipe()
    pid = os.fork()
    if pid == 0:
        try:
            os.close(ready_r)
            os.close(go_w)
            os.unshare(os.CLONE_NEWUSER)
            os.write(ready_w, b"x")
            os.read(go_r, 1)
        finally:
            os._exit(0)
    os.close(ready_w)
    os.close(go_r)
    try:
        if os.read(ready_r, 1) != b"x":
            raise OSError("the id-map process died before its unshare")
        for name in ("uid_map", "gid_map"):
            Path(f"/proc/{pid}/{name}").write_text(f"{inside} {outside} {count}\n")
        return os.open(f"/proc/{pid}/ns/user", os.O_RDONLY | os.O_CLOEXEC)
    finally:
        os.close(ready_r)
        os.write(go_w, b"x")
        os.close(go_w)
        os.waitpid(pid, 0)


def _check(rc: int, what: str) -> int:
    if rc < 0:
        e = ctypes.get_errno()
        raise OSError(e, f"{what}: {os.strerror(e)}")
    return rc


def caches(cache_root: Path) -> list[Reclaimable]:
    try:
        entries = list(os.scandir(cache_root))
    except FileNotFoundError:
        return []
    pieces: list[Reclaimable] = []
    for entry in entries:
        if not entry.is_dir(follow_symlinks=False) or entry.name == _MOUNTS:
            continue
        st = entry.stat(follow_symlinks=False)
        if entry.name.startswith(_DELETING):
            pieces.append(Reclaimable(entry.name, st.st_mtime, st.st_dev, garbage=True))
        elif _KEY.fullmatch(entry.name):
            try:
                used = (cache_root / f"{entry.name}.lock").lstat().st_mtime
            except FileNotFoundError:
                used = st.st_mtime
            pieces.append(Reclaimable(entry.name, used, st.st_dev))
    return pieces


def delete_cache(cache_root: Path, name: str) -> int | None:
    """Delete the cache *name*; `None` while a build holds it."""
    if name.startswith(_DELETING):
        return _remove(cache_root / name)
    if not _KEY.fullmatch(name):
        raise ValueError(f"{name!r} names no cache")
    lock = os.open(cache_root / f"{name}.lock", os.O_RDWR | os.O_CREAT | os.O_CLOEXEC | os.O_NOFOLLOW, 0o600)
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
