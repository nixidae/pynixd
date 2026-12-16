"""What a container engine needs of Nix's sandbox, set up by the builder as root of its `uid-range` namespace.

Measured on Nix 2.36 and pynixd, 2026-12-16 (nixidae/nixidae#1944):

- `/run` belongs to no id of the build's namespace, so `mkdir /run/lock` failed with EACCES (buildah).
- The sandbox's `/dev` mounts came from a more privileged namespace and are locked: buildah's `RUN` failed with
  `remounting /dev in mount namespace read-only: operation not permitted`. A tmpfs this namespace mounts is its
  own, so the engine may remount it; the device files are bound into it.
- runc found `no cgroup mount found in mountinfo`: the sandbox has no `/sys/fs/cgroup`. The build's cgroup
  namespace makes its own cgroup the root of a fresh `cgroup2` mount.
- pynixd's sandbox has no `/run` at all: `mount tmpfs on /run: No such file or directory`.
"""

from __future__ import annotations

import ctypes
import ctypes.util
import os
from pathlib import Path
from typing import Final

MS_NOSUID: Final = 0x2
MS_NODEV: Final = 0x4
MS_NOEXEC: Final = 0x8
MS_BIND: Final = 0x1000
MS_MOVE: Final = 0x2000
MS_REC: Final = 0x4000

DEVICES: Final = ("null", "zero", "full", "random", "urandom", "tty")
"""The device files Nix's sandbox gives a build (`linux-derivation-builder.cc`), bound into the fresh `/dev`."""

_libc = ctypes.CDLL(ctypes.util.find_library("c"), use_errno=True)


class SandboxError(RuntimeError):
    """The sandbox does not let the builder set up what a container engine needs."""


def _c(value: str | None) -> bytes | None:
    return None if value is None else os.fsencode(value)


def mount(source: str | None, target: Path, fstype: str | None, flags: int, data: str | None = None) -> None:
    if _libc.mount(_c(source), _c(str(target)), _c(fstype), flags, _c(data)) != 0:
        errno = ctypes.get_errno()
        raise SandboxError(f"mount {fstype or source} on {target}: {os.strerror(errno)}")


def check_root() -> None:
    if os.getuid() != 0:
        raise SandboxError(
            "the engine runs as root of the build's namespace: the derivation needs the 'uid-range' feature"
        )


def fresh_run(run: Path = Path("/run")) -> None:
    """pynixd's sandbox has no `/run`; Nix's has one where `sandbox-paths` binds under it. A `uid-range` build
    owns its root, so it may make one."""
    run.mkdir(exist_ok=True)
    mount("tmpfs", run, "tmpfs", MS_NOSUID | MS_NODEV, "mode=0755")


def fresh_var(var: Path = Path("/var")) -> None:
    """A tmpfs `/var`: engines write their defaults there (buildah's `/var/cache/containers`), and pynixd's helper
    makes the directories above a bind as host root, which the build does not own (`mkdir /var/cache/containers:
    permission denied`, measured)."""
    var.mkdir(exist_ok=True)
    mount("tmpfs", var, "tmpfs", MS_NOSUID | MS_NODEV, "mode=0755")


def fresh_dev(dev: Path = Path("/dev"), staging: Path = Path("/run/.pynixd-dev")) -> None:
    """A tmpfs `/dev` of this namespace, with the sandbox's devices bound in. Needs a writable *staging* first."""
    staging.mkdir()
    mount("tmpfs", staging, "tmpfs", MS_NOSUID | MS_NOEXEC, "mode=0755")
    for name in DEVICES:
        if (dev / name).exists():
            (staging / name).touch()
            mount(str(dev / name), staging / name, None, MS_BIND)
    for name, target in (("fd", "/proc/self/fd"), ("stdin", "/proc/self/fd/0"), ("stdout", "/proc/self/fd/1")):
        (staging / name).symlink_to(target)
    (staging / "stderr").symlink_to("/proc/self/fd/2")
    for name in ("pts", "shm"):
        if (dev / name).is_dir():
            (staging / name).mkdir()
            mount(str(dev / name), staging / name, None, MS_BIND | MS_REC)
    (staging / "ptmx").symlink_to("pts/ptmx")
    mount(str(staging), dev, None, MS_MOVE)


def cgroup(at: Path = Path("/sys/fs/cgroup")) -> None:
    """A fresh `cgroup2` at *at*, whose root is the build's cgroup, mounted over whatever is there.

    With the host's network, pynixd binds the host's `/sys`, and its cgroup mount shows the host's whole tree
    with paths that the build's cgroup namespace does not name. The kernel refuses a mount on top of a mount of
    the same superblock (EBUSY, `do_add_mount`), so a tmpfs goes between the two.
    """
    if not at.is_dir():
        raise SandboxError(f"the sandbox has no {at}: the build gets no cgroup of its own")
    if at.is_mount():
        mount("tmpfs", at, "tmpfs", MS_NOSUID | MS_NODEV | MS_NOEXEC, "mode=0755")
    mount("cgroup2", at, "cgroup2", MS_NOSUID | MS_NODEV | MS_NOEXEC)


def prepare() -> None:
    """Set up `/run`, `/var`, `/dev` and the cgroup for the engine, in that order: `/dev` is staged under `/run`."""
    check_root()
    fresh_run()
    fresh_var()
    fresh_dev()
    cgroup()
