"""A host directory as a mount of its own, which the sandbox binds: a clone with its own flags, and with its own owners.

The clone is ``nosuid,nodev``. With a build user it is an idmapped mount that shows root's files as the build user's, so any build
user may change them. A file system without idmapped mounts (NFS: EFS, FSx) fails there; ext4, xfs, btrfs and tmpfs have them.
"""

from __future__ import annotations

import contextlib
import ctypes
import os
import secrets
import threading
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Final

import anyio

if TYPE_CHECKING:
    from collections.abc import Callable

    from .users import BuildUser

MOUNTS: Final = ".mounts"
"""The directory, below a plugin's own, that holds the clones of the builds that run."""

_SYS_OPEN_TREE: Final = 428
_SYS_MOVE_MOUNT: Final = 429
_SYS_MOUNT_SETATTR: Final = 442
_OPEN_TREE_CLONE: Final = 1
_OPEN_TREE_CLOEXEC: Final = 0o2000000
_AT_FDCWD: Final = -100
_AT_EMPTY_PATH: Final = 0x1000
_AT_RECURSIVE: Final = 0x8000
_MOVE_MOUNT_F_EMPTY_PATH: Final = 0x4
_MOUNT_ATTR_RDONLY: Final = 0x1
_MOUNT_ATTR_NOSUID: Final = 0x2
_MOUNT_ATTR_NODEV: Final = 0x4
_MOUNT_ATTR_IDMAP: Final = 0x00100000
_MS_PRIVATE: Final = 1 << 18
_MNT_DETACH: Final = 2

_libc = ctypes.CDLL(None, use_errno=True)


class _MountAttr(ctypes.Structure):
    _fields_ = (
        ("attr_set", ctypes.c_uint64),
        ("attr_clr", ctypes.c_uint64),
        ("propagation", ctypes.c_uint64),
        ("userns_fd", ctypes.c_uint64),
    )


def own_thread() -> anyio.CapacityLimiter:
    """A place for one call of a plugin in a worker thread, beside the shared pool.

    The pool can be full of builds that wait, for the lock that the one that wants to end holds too. A deadline counts the wait for a
    place, so a clone would stay for ever and a lock with it.
    """
    return anyio.CapacityLimiter(1)


class Held[T]:
    """What a worker thread gets for one build. A cancel leaves the thread behind, and what it gets later goes back at once."""

    def __init__(self, free: Callable[[T], None]) -> None:
        self._free = free
        self._gate = threading.Lock()
        self._held: list[T] = []
        self._closed = False

    def keep(self, got: T) -> None:
        with self._gate:
            if not self._closed:
                self._held.append(got)
                return
        self._free(got)

    def close(self) -> None:
        """Give each one back, the last one first. One that fails keeps no other."""
        with self._gate:
            self._closed = True
            held, self._held = self._held, []
        errors: list[Exception] = []
        for got in reversed(held):
            try:
                self._free(got)
            except Exception as e:
                errors.append(e)
        if errors:
            raise errors[0]


@dataclass(frozen=True, slots=True)
class Owner:
    """Whose files those of root on the disk are in the clone. With *count*, also those of the ids after root's."""

    uid: int
    gid: int
    count: int = 1

    @classmethod
    def all_of(cls, user: BuildUser | None) -> Owner | None:
        """Each id of the build has one on the disk: 65536 for a ``uid-range`` build."""
        return None if user is None else cls(user.uid, user.gid, user.count)

    @classmethod
    def root_as(cls, user: BuildUser | None) -> Owner | None:
        """The build has root's files, and those of nobody else on the disk."""
        return None if user is None else cls(user.uid, user.gid)


def mount_clone(plugin_dir: Path, source: int, build: str, *, owner: Owner | None, read_only: bool = False) -> Path:
    """The directory that the descriptor *source* names, with all that is mounted below it, as a mount below *plugin_dir*.

    ``None`` for *owner* leaves the owners as they are.
    """
    mounts = plugin_dir / MOUNTS
    mounts.mkdir(mode=0o700, parents=True, exist_ok=True)
    _sweep(mounts)
    target = mounts / f"{os.getpid()}-{build}-{secrets.token_hex(4)}"
    target.mkdir(mode=0o700)
    try:
        detached = _check(
            _libc.syscall(
                _SYS_OPEN_TREE, source, b"", _OPEN_TREE_CLONE | _OPEN_TREE_CLOEXEC | _AT_RECURSIVE | _AT_EMPTY_PATH
            ),
            "open_tree",
        )
        try:
            _set_attributes(detached, owner, read_only=read_only)
            _check(
                _libc.syscall(_SYS_MOVE_MOUNT, detached, b"", _AT_FDCWD, os.fsencode(target), _MOVE_MOUNT_F_EMPTY_PATH),
                "move_mount",
            )
        finally:
            os.close(detached)
    except BaseException:
        os.rmdir(target)
        raise
    return target


def unmount(target: Path) -> None:
    _check(_libc.umount2(os.fsencode(target), _MNT_DETACH), f"unmounting {target}")
    os.rmdir(target)


def _sweep(mounts: Path) -> None:
    """Take away what a pynixd that was killed left: a clone keeps the file system of its source busy. One that runs beside
    this one, as a predecessor does, keeps its own."""
    for left in mounts.iterdir():
        pid = left.name.partition("-")[0]
        if not pid.isdecimal() or int(pid) == os.getpid():
            continue
        try:
            os.kill(int(pid), 0)
        except ProcessLookupError:
            with contextlib.suppress(OSError):  # another build of this pynixd takes it away at the same moment
                unmount(left)
        except PermissionError:
            continue


def _set_attributes(detached: int, owner: Owner | None, *, read_only: bool) -> None:
    attrs = _MOUNT_ATTR_NOSUID | _MOUNT_ATTR_NODEV | (_MOUNT_ATTR_RDONLY if read_only else 0)
    userns = -1
    if owner is not None:
        userns = _userns(owner)
        attrs |= _MOUNT_ATTR_IDMAP
    try:
        # A clone is a peer of its source, and systemd makes `/` shared. Without this, taking the clone away also unmounts what the
        # host has mounted below the source.
        attr = _MountAttr(attrs, 0, _MS_PRIVATE, max(userns, 0))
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


def _userns(owner: Owner) -> int:
    """An fd of a user namespace that maps the ids from 0 to those of *owner*. `mount_setattr` reads the mapping
    as disk id (inside) to shown id (outside).

    The group is a number of its own: the users of a build group share one. A process whose group has no mapping changes files and
    makes none (``EOVERFLOW``).
    """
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
        for name, first in (("uid_map", owner.uid), ("gid_map", owner.gid)):
            Path(f"/proc/{pid}/{name}").write_text(f"0 {first} {owner.count}\n")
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
