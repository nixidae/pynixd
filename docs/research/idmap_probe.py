#!/usr/bin/env agent-python
"""Probe: an idmapped bind shows a cache owned by OWNER as owned by BUILDER, writable, with settable mtimes.

Run as root, or under `unshare --user --map-root-user --mount` with a tmpfs as the cache's file system.
"""

from __future__ import annotations

import ctypes
import os
import sys
import tempfile
from pathlib import Path
from typing import Final

libc = ctypes.CDLL(None, use_errno=True)

SYS_OPEN_TREE: Final = 428
SYS_MOVE_MOUNT: Final = 429
SYS_MOUNT_SETATTR: Final = 442
OPEN_TREE_CLONE: Final = 1
OPEN_TREE_CLOEXEC: Final = 0o2000000
AT_RECURSIVE: Final = 0x8000
AT_EMPTY_PATH: Final = 0x1000
MOVE_MOUNT_F_EMPTY_PATH: Final = 0x4
MOUNT_ATTR_IDMAP: Final = 0x00100000


class MountAttr(ctypes.Structure):
    _fields_ = [
        ("attr_set", ctypes.c_uint64),
        ("attr_clr", ctypes.c_uint64),
        ("propagation", ctypes.c_uint64),
        ("userns_fd", ctypes.c_uint64),
    ]


def check(rc: int, what: str) -> int:
    if rc < 0:
        e = ctypes.get_errno()
        raise OSError(e, f"{what}: {os.strerror(e)}")
    return rc


def userns_fd(inside: int, outside: int) -> int:
    """A user namespace mapping *inside* to *outside*, held by an fd; its child exits at once."""
    r, w = os.pipe()
    ready_r, ready_w = os.pipe()
    pid = os.fork()
    if pid == 0:
        os.close(w)
        os.unshare(os.CLONE_NEWUSER)
        os.write(ready_w, b"x")
        os.read(r, 1)
        os._exit(0)
    os.close(r)
    os.close(ready_w)
    os.read(ready_r, 1)
    os.close(ready_r)
    Path(f"/proc/{pid}/uid_map").write_text(f"{inside} {outside} 1\n")
    Path(f"/proc/{pid}/setgroups").write_text("deny\n")
    Path(f"/proc/{pid}/gid_map").write_text(f"{inside} {outside} 1\n")
    fd = os.open(f"/proc/{pid}/ns/user", os.O_RDONLY | os.O_CLOEXEC)
    os.write(w, b"x")
    os.close(w)
    os.waitpid(pid, 0)
    return fd


def idmapped_bind(source: Path, target: Path, owner: int, builder: int) -> None:
    """Mount *source* at *target* so that files *owner* holds on disk belong to *builder* there."""
    tree = check(
        libc.syscall(SYS_OPEN_TREE, -100, os.fsencode(source), OPEN_TREE_CLONE | OPEN_TREE_CLOEXEC | AT_RECURSIVE),
        "open_tree",
    )
    # `make_vfsuid`: the namespace's inside is the id on disk, its outside the id the mount shows.
    ns = userns_fd(owner, builder)
    attr = MountAttr(MOUNT_ATTR_IDMAP, 0, 0, ns)
    check(
        libc.syscall(
            SYS_MOUNT_SETATTR, tree, b"", AT_EMPTY_PATH | AT_RECURSIVE, ctypes.byref(attr), ctypes.sizeof(attr)
        ),
        "mount_setattr",
    )
    check(libc.syscall(SYS_MOVE_MOUNT, tree, b"", -100, os.fsencode(target), MOVE_MOUNT_F_EMPTY_PATH), "move_mount")
    os.close(ns)
    os.close(tree)


def main() -> None:
    owner, builder = 0, 1000
    base = Path(sys.argv[1]) if len(sys.argv) > 1 else Path(tempfile.mkdtemp())
    if not os.path.ismount(base):
        libc.mount(b"tmpfs", os.fsencode(base), b"tmpfs", 0, b"mode=0755")
    cache, view = base / "cache", base / "view"
    cache.mkdir()
    view.mkdir()
    (cache / "old.o").write_text("from an earlier build\n")
    os.utime(cache / "old.o", (1_000_000, 1_000_000))
    idmapped_bind(cache, view, owner, builder)
    print("view owner:", (view / "old.o").stat().st_uid, "(want", builder, ")")
    pid = os.fork()
    if pid == 0:
        os.setgid(builder)
        os.setuid(builder)
        (view / "new.o").write_text("written by the builder\n")
        os.utime(view / "old.o", (2_000_000, 2_000_000))
        os._exit(0)
    _, status = os.waitpid(pid, 0)
    print("builder exit:", os.waitstatus_to_exitcode(status))
    print("on disk new.o owner:", (cache / "new.o").stat().st_uid, "(want", owner, ")")
    print("on disk old.o mtime:", int((cache / "old.o").stat().st_mtime), "(want 2000000)")
    sandbox_path(base, view, builder)


def sandbox_path(base: Path, view: Path, builder: int) -> None:
    """pynixd's child: a new user namespace mapping sandbox uid 1000 to *builder*, then `MS_BIND | MS_REC` of the
    idmapped view, then writes as uid 1000."""
    rebound = base / "sandbox-build"
    rebound.mkdir()
    ready_r, ready_w = os.pipe()
    go_r, go_w = os.pipe()
    pid = os.fork()
    if pid == 0:
        os.close(ready_r)
        os.close(go_w)
        os.unshare(os.CLONE_NEWUSER | os.CLONE_NEWNS)
        os.write(ready_w, b"x")
        os.read(go_r, 1)
        os.setgid(1000)
        os.setuid(1000)
        # MS_BIND | MS_REC, as `_bind` in child.py.
        check(libc.mount(os.fsencode(view), os.fsencode(rebound), None, 4096 | 16384, None), "bind")
        (rebound / "sandboxed.o").write_text("from the sandbox\n")
        os.utime(rebound / "old.o", (3_000_000, 3_000_000))
        print("in sandbox, old.o owner:", (rebound / "old.o").stat().st_uid, "(want 1000)", flush=True)
        os._exit(0)
    os.close(ready_w)
    os.close(go_r)
    os.read(ready_r, 1)
    Path(f"/proc/{pid}/uid_map").write_text(f"1000 {builder} 1\n")
    Path(f"/proc/{pid}/setgroups").write_text("deny\n")
    Path(f"/proc/{pid}/gid_map").write_text(f"1000 {builder} 1\n")
    os.write(go_w, b"x")
    _, status = os.waitpid(pid, 0)
    print("sandbox exit:", os.waitstatus_to_exitcode(status))
    cache = base / "cache"
    print("on disk sandboxed.o owner:", (cache / "sandboxed.o").stat().st_uid, "(want 0)")
    print("on disk old.o mtime:", int((cache / "old.o").stat().st_mtime), "(want 3000000)")


if __name__ == "__main__":
    main()
