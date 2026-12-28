"""Build users (``unix/user-lock.cc``): ``SimpleUserLock``, one member of ``build-users-group`` per build, or
``AutoUserLock``, one slot of ``auto-allocate-uids`` per build.

A lock is ``flock`` on ``<state>/userpool/<uid>`` or ``<state>/userpool2/slot-<n>``, the file Nix's own lock takes,
so a ``nix-daemon`` beside pynixd never picks the same user.

NIX-DEVIATION (#27): Nix ends every process of the uid before a build (``prepareUser``, ``unix-derivation-builder.cc:262``).
The uid does not say whose they are: a second pool on the machine, such as a container's, gives the same uid to a build
of its own, and Nix ends that build with signal 9 (nixidae/nixidae#2387). On Linux pynixd passes over a user that has a
process. The cost: what a dead pynixd left keeps its user until it ends. To reverse this, one lock for each uid of the
machine, which every program on it takes.
"""

from __future__ import annotations

import errno
import fcntl
import grp
import os
import pwd
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Iterable

DEFAULT_STATE_DIR = Path("/nix/var/nix")
LINUX = sys.platform == "linux"
IDS_PER_BUILD = 1 << 16
"""``maxIdsPerBuild`` on Linux (``local-settings.hh:131``): the ids of one ``auto-allocate-uids`` slot."""


class BuildUserError(Exception):
    """A ``build-users-group`` Nix refuses, in Nix's words."""


class BuildUsersBusyError(BuildUserError):
    """No build of this pool holds a user, and every user has processes: no lock tells when one is free."""

    def __init__(self, uids: list[int]) -> None:
        super().__init__(
            f"every free build user has processes of another program: uid {', '.join(map(str, uids[:8]))}"
            f"{', ...' if len(uids) > 8 else ''}"
        )


@dataclass
class BuildUser:
    uid: int
    gid: int
    fd: int
    groups: tuple[int, ...] = ()
    """The user's supplementary groups but *gid*, such as ``kvm``: an unsandboxed builder keeps them (``setUser``)."""
    count: int = 1
    """``getUIDCount``: the ids from *uid* on that the build owns, 65536 for a ``uid-range`` build."""

    @property
    def last_uid(self) -> int:
        return self.uid + self.count - 1

    def release(self) -> None:
        os.close(self.fd)


def use_build_users(group: str, auto_allocate_uids: bool) -> bool:
    """``useBuildUsers`` (``user-lock.cc:237``): off Linux, ``auto-allocate-uids`` alone takes no build user (``:242``)."""
    return bool(group or (auto_allocate_uids and LINUX)) and os.geteuid() == 0


def pool_dir(state_dir: Path, relocated: bool, *, auto: bool = False) -> Path:
    """``settings.nixStateDir / "userpool"``, or ``"userpool2"`` with *auto*: the process's state directory, not a
    chroot store's.

    ``nix daemon --store <root>`` reads no ``NIX_STATE_DIR`` for the root (nixidae/nixidae#210), so every chroot
    store on a host shares one pool. A relocated store's daemon gets its ``NIX_STATE_DIR``.
    """
    base = state_dir if relocated else Path(os.environ.get("NIX_STATE_DIR", DEFAULT_STATE_DIR))
    return base / ("userpool2" if auto else "userpool")


def has_processes(uid: int) -> bool:
    """Whether a process of this PID namespace, or of one below it, has the real uid *uid*. A zombie counts.

    It needs no right, reads no ``/proc``, and takes 1 us when none has. ``False`` off Linux, where pynixd ends them.
    """
    if not LINUX:
        return False
    try:
        os.getpriority(os.PRIO_USER, uid)
    except ProcessLookupError:
        return False
    return True


def _lock(fd: int, *, look: bool) -> bool:
    """Lock the user of *fd*, or close *fd* and answer ``False`` when a build holds it.

    To *look* takes a shared lock: with an exclusive one, two builds that wait for users with processes of others take
    each other for a build that holds one, and neither ever reaches the limit of its wait.
    """
    try:
        fcntl.flock(fd, (fcntl.LOCK_SH if look else fcntl.LOCK_EX) | fcntl.LOCK_NB)
    except OSError as e:
        os.close(fd)
        if e.errno != errno.EWOULDBLOCK:
            raise
        return False
    return True


def acquire(pool: Path, group: str) -> BuildUser | None:
    """A free member of *group*, locked, or ``None`` when builds hold each one that is left. It passes over one that has
    processes (:exc:`BuildUsersBusyError` when nothing else is left).

    Blocking: it reads the group and user databases.
    """
    try:
        entry = grp.getgrnam(group)
    except KeyError:
        raise BuildUserError(f"the group '{group}' specified in 'build-users-group' does not exist") from None
    if not entry.gr_mem:
        raise BuildUserError(f"the build users group '{group}' has no members")
    pool.mkdir(parents=True, exist_ok=True)
    busy, held = [], False
    for name in entry.gr_mem:
        try:
            user = pwd.getpwnam(name)
        except KeyError:
            raise BuildUserError(f"the user '{name}' in the group '{group}' does not exist") from None
        uid = user.pw_uid
        fd = os.open(pool / str(uid), os.O_RDWR | os.O_CREAT | os.O_CLOEXEC, 0o600)
        looks = has_processes(uid)
        if not _lock(fd, look=looks):
            held = True
            continue
        if uid in (os.getuid(), os.geteuid()):
            os.close(fd)
            raise BuildUserError(f"the Nix user should not be a member of '{group}'")
        # A look holds a shared lock, which is no user's: it never gives one out.
        if looks or has_processes(uid):
            os.close(fd)
            busy.append(uid)
            continue
        # `SimpleUserLock::acquire` (`user-lock.cc:117`): Linux only; elsewhere the builder keeps no other group.
        groups = tuple(g for g in os.getgrouplist(name, user.pw_gid) if g != entry.gr_gid) if LINUX else ()
        return BuildUser(uid, entry.gr_gid, fd, groups)
    if busy and not held:
        raise BuildUsersBusyError(busy)
    return None


def acquire_auto(
    pool: Path, group: str, *, start_id: int, id_count: int, user_namespace: bool, ids: int = 1
) -> BuildUser | None:
    """``AutoUserLock::acquire`` (``user-lock.cc:165``): a free slot of ``userpool2``, locked, or ``None``, as
    :func:`acquire`. Of a slot, only the first uid is asked for processes. A slot's uid has no account; in a user
    namespace its gid is the uid too. The build owns *ids* of the slot's ids: 65536 with ``uid-range``, else 1
    (``linux-derivation-builder.cc:444``).

    Blocking: it reads the user and group databases.
    """
    pool.mkdir(parents=True, exist_ok=True)
    busy, held = [], False
    for slot in range(id_count // IDS_PER_BUILD):
        uid = start_id + slot * IDS_PER_BUILD
        fd = os.open(pool / f"slot-{slot}", os.O_RDWR | os.O_CREAT | os.O_CLOEXEC, 0o600)
        looks = has_processes(uid)
        if not _lock(fd, look=looks):
            held = True
            continue
        try:
            name = pwd.getpwuid(uid).pw_name
        except KeyError:
            pass
        else:
            os.close(fd)
            raise BuildUserError(f"auto-allocated UID {uid} clashes with existing user account '{name}'")
        # A look holds a shared lock, which is no user's: it never gives one out.
        if looks or has_processes(uid):
            os.close(fd)
            busy.append(uid)
            continue
        if user_namespace:
            return BuildUser(uid, uid, fd, count=ids)
        try:
            gid = grp.getgrnam(group).gr_gid
        except KeyError:
            os.close(fd)
            raise BuildUserError(f"the group '{group}' specified in 'build-users-group' does not exist") from None
        return BuildUser(uid, gid, fd, count=ids)
    if busy and not held:
        raise BuildUsersBusyError(busy)
    return None


def chown_to(user: BuildUser | None, path: Path) -> None:
    """``chownToBuilder``: nothing without a build user. The path itself, never what a link there names."""
    if user is not None:
        os.chown(path, user.uid, user.gid, follow_symlinks=False)


def chown_each(user: BuildUser | None, paths: Iterable[Path]) -> None:
    for path in paths:
        chown_to(user, path)


def check_not_world_writable(path: Path) -> None:
    """``checkNotWorldWritable`` (``derivation-builder.cc:356``): a build user must not share its parents."""
    for at in (path, *path.parents):
        # `lstat`: a symlink is mode 0777, so it fails too.
        if at.lstat().st_mode & 0o002:
            raise BuildUserError(f'Path "{at}" is world-writable or a symlink. That\'s not allowed for security.')
