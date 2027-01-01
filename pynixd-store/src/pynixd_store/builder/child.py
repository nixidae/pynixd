"""The sandbox helper: ``python -m pynixd_store.builder.child SPEC STATUS_FD``.

pynixd never forks itself (``builder.md``), so this process does what Nix's
``ChrootLinuxDerivationBuilder::startChild`` (``linux/build/linux-derivation-builder.cc:506``)
and ``enterChroot`` (``:684``) do, then ``execve``\\ s the builder. It reads its whole job
from *SPEC*, a JSON :class:`ChildSpec`; pynixd has prepared the chroot root already.

A setup error is written to *STATUS_FD*, which is close-on-exec: a clean exec
closes it empty. The exit status of this process is the builder's: a code, or
the same signal.

With a third argument, *CONTROL_FD*, the helper serves :func:`_add_path` on that socket while the builder runs.

Unprivileged, the helper maps its own uid and gid to the sandbox ids, as Nix does without build users. As
root with a build user, a process the helper forks writes the maps (:func:`_start_mapper`), and the helper sets up the
sandbox as host root until it becomes the sandbox uid, as Nix's child does.

Without the chroot (:attr:`ChildSpec.chroot`), the helper does what ``LinuxDerivationBuilder`` does: no namespace, and
the builder runs as the build user itself. No PID namespace ends what the builder leaves, so the helper kills
the build user's processes after the builder too (``killSandbox``, ``unix/build/derivation-builder.cc:156``).
Without a build user it ends the builder's process group (:func:`_end_group`).
"""

from __future__ import annotations

import contextlib
import ctypes
import errno
import fcntl
import functools
import json
import os
import platform
import resource
import signal
import socket
import stat
import struct
import sys
import time
from dataclasses import replace
from pathlib import Path

import anyio
from anyio.abc import SocketStream
from anyio.streams.buffered import BufferedByteReceiveStream

from ..hintfmt import magenta, show_error
from ..limits import bump_file_limit, set_soft_stack
from . import buildenv, cgroup as build_cgroup, darwin, fetchurl, unpack_channel
from .kill_user import KillError, kill_user
from .spec import REAPI_PORT, ChildSpec, DarwinSpec, runs_32bit
from .usage import UsageSample, from_rusage, write_usage

if sys.platform == "linux":
    import seccomp

MS_BIND = 4096
MS_REC = 16384
MS_PRIVATE = 1 << 18
MS_SHARED = 1 << 20
MNT_DETACH = 2
PR_SET_PDEATHSIG = 1
PR_SET_NO_NEW_PRIVS = 38
SIOCSIFFLAGS = 0x8914
IFF_UP, IFF_LOOPBACK, IFF_RUNNING = 0x1, 0x8, 0x40
SYS_PIVOT_ROOT = {"x86_64": 155, "aarch64": 41, "riscv64": 41}
SYS_IOPRIO_SET = {"x86_64": 251, "aarch64": 30, "riscv64": 30}
IOPRIO_WHO_PROCESS = 1
IOPRIO_CLASS_IDLE = 3
IOPRIO_CLASS_SHIFT = 13
#: The kernel lets a process without CAP_SYS_ADMIN change an autogroup's nice once per 100 ms, system-wide.
AUTOGROUP_TRIES = 50
AUTOGROUP_PAUSE = 0.02
#: The same number on every architecture: landlock came after the unified syscall table.
SYS_LANDLOCK_CREATE_RULESET = 444
SYS_LANDLOCK_RESTRICT_SELF = 446
LANDLOCK_CREATE_RULESET_VERSION = 1
LANDLOCK_SCOPE_ABSTRACT_UNIX_SOCKET = 1
#: The calls that change a mode, and the index of their mode argument.
CHMOD_CALLS = (("chmod", 1), ("fchmod", 1), ("fchmodat", 2), ("fchmodat2", 2))
XATTR_CALLS = (
    "listxattr",
    "llistxattr",
    "flistxattr",
    "getxattr",
    "lgetxattr",
    "fgetxattr",
    "setxattr",
    "lsetxattr",
    "fsetxattr",
)
POSIX_SPAWN_SETEXEC = 0x40
#: ``CPU_TYPE_ARM64`` and ``CPU_TYPE_X86_64`` of ``<mach/machine.h>``.
CPU_TYPES = {"aarch64-darwin": 0x0100000C, "x86_64-darwin": 0x01000007}
LINUX = sys.platform == "linux"
BUILD_OOM_SCORE_ADJ = 900
#: ``linux/personality.h``.
PER_LINUX32 = 0x0008
ADDR_NO_RANDOMIZE = 0x0040000
PERSONALITY_ASK = 0xFFFFFFFF
GROUP_POLL_SECONDS = 0.05

_libc = ctypes.CDLL(None, use_errno=True)
#: Where the open descriptors are listed: darwin's fdesc file system holds only the process's own.
FD_DIR = "/proc/self/fd" if LINUX else "/dev/fd"


class SetupError(Exception):
    pass


def _raise_oom_score() -> None:
    """Offer the build to the OOM killer ahead of pynixd and the machine's other work.

    NIX-DEVIATION (#27): a build of nix-daemon keeps the daemon's score. A pod of the class ``system-node-critical`` has
    -997, so the kernel takes the machine's other work before a build in it. To reverse this, measure a machine that
    runs out of memory in a build and keeps its services with the inherited score.
    """
    score = Path("/proc/self/oom_score_adj")
    if int(score.read_text()) < BUILD_OOM_SCORE_ADJ:
        score.write_text(str(BUILD_OOM_SCORE_ADJ))


def _check(result: int, what: str) -> None:
    if result == -1:
        errno = ctypes.get_errno()
        raise SetupError(f"{what}: {os.strerror(errno)}")


def _c(text: str | None) -> bytes | None:
    return None if text is None else os.fsencode(text)


def _mount(source: str | None, target: str, fstype: str | None, flags: int, data: str | None = None) -> None:
    _check(_libc.mount(_c(source), _c(target), _c(fstype), flags, _c(data)), f"mounting '{target}'")


def _prctl(option: int, value: int) -> None:
    _check(_libc.prctl(option, value, 0, 0, 0), f"prctl {option}")


def _map_ids(spec: ChildSpec, uid: int, gid: int) -> None:
    """The uid map handshake of ``startChild``, done by the namespace's own creator."""
    Path("/proc/self/uid_map").write_text(f"{spec['sandbox_uid']} {uid} 1")
    Path("/proc/self/setgroups").write_text("deny")
    Path("/proc/self/gid_map").write_text(f"{spec['sandbox_gid']} {gid} 1")


def uid_left_running(spec: ChildSpec) -> int | None:
    """The uid whose processes the helper kills once the builder exited, in the helper's own namespace; ``None``: none.

    A sandbox with a pid namespace of its own ends with its pid 1. Without one, the build's processes outlive it.
    The helper is then in the sandbox's user namespace, where the build user is the sandbox uid: its host uid is
    unmapped there, and ``setuid`` to it fails (measured on sg1's static builders).
    """
    if spec["build_user"] is None:
        return None
    if not spec["chroot"]:
        return spec["build_user"][0]
    return None if spec["pid_namespace"] else spec["sandbox_uid"]


def _refuse_root(spec: ChildSpec, uid: int) -> None:
    if uid == 0 and not spec["chroot"]:
        # In a chroot build's own user namespace, uid 0 is the build user of a `uid-range` build.
        raise SetupError("uid 0 is no build user: its processes are the machine's")


def _kill_sandbox(spec: ChildSpec, uid: int) -> None:
    """``killSandbox``: the build user's processes, and on darwin its System V IPC objects
    (``darwin-derivation-builder.cc:304``)."""
    _refuse_root(spec, uid)
    try:
        # No wait: the next build of the user looks if one still runs (`users.has_processes`), and on darwin pynixd waits.
        kill_user(uid, wait=False)
    except KillError as e:
        raise SetupError(str(e)) from None
    if spec["darwin"] is not None:
        darwin.cleanup_sysv_ipc(uid)


def _build_user_maps(spec: ChildSpec) -> tuple[str, str]:
    """The uid and gid maps of ``startChild`` (``linux-derivation-builder.cc:627``) for the build user."""
    if spec["build_user"] is None:
        raise SetupError("no build user to map")
    uid, gid = spec["build_user"]
    count = spec["build_ids"]
    return f"{spec['sandbox_uid']} {uid} {count}", f"{spec['sandbox_gid']} {gid} {count}"


def _start_mapper(spec: ChildSpec) -> tuple[int, socket.socket]:
    """A process that maps the build user into this helper's user namespace once the helper says it exists.

    A process in the new namespace cannot map an id other than its own, so Nix's parent writes the maps. This
    helper's parent may be out of reach (in a build VM, pynixd sees no guest process), so the helper forks the
    writer itself before its ``unshare``: a root process outside the namespace.
    """
    ours, theirs = socket.socketpair()
    helper = os.getpid()
    uid_map, gid_map = _build_user_maps(spec)
    pid = os.fork()
    if pid == 0:
        try:
            ours.close()
            _prctl(PR_SET_PDEATHSIG, signal.SIGKILL)
            if theirs.recv(1) != b"u":
                os._exit(0)
            proc = Path("/proc", str(helper))
            (proc / "uid_map").write_text(uid_map)
            if spec["build_ids"] == 1:
                (proc / "setgroups").write_text("deny")
            (proc / "gid_map").write_text(gid_map)
            theirs.send(b"g")
        except OSError as e:
            print(f"pynixd: mapping the build user: {e}", file=sys.stderr)
            os._exit(1)
        os._exit(0)
    theirs.close()
    return pid, ours


def _await_mapper(pid: int, mapper: socket.socket) -> None:
    with mapper:
        mapper.send(b"u")
        answer = mapper.recv(1)
    _pid, status = os.waitpid(pid, 0)
    if answer != b"g" or status != 0:
        raise SetupError("cannot map the build user into the sandbox's user namespace")


def _loopback_up() -> None:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        fcntl.ioctl(sock.fileno(), SIOCSIFFLAGS, struct.pack("16sh22x", b"lo", IFF_UP | IFF_LOOPBACK | IFF_RUNNING))


def _hand_off_listener(handoff: Path) -> None:
    """Send pynixd a listener in this network namespace. A client that knows no Unix socket connects to it."""
    directory = os.open(handoff.parent, os.O_PATH | os.O_DIRECTORY | os.O_CLOEXEC)
    try:
        with (
            socket.create_server(("127.0.0.1", REAPI_PORT), backlog=socket.SOMAXCONN) as listener,
            socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as pynixd,
        ):
            pynixd.connect(f"/proc/self/fd/{directory}/{handoff.name}")
            socket.send_fds(pynixd, [b"l"], [listener.fileno()])
    finally:
        os.close(directory)


def _open_dirs(root_fd: int, path: str) -> tuple[int | None, bool]:
    """``createDirsAndOpen`` (``linux-derivation-builder.cc:301``): *path*'s directories under the root, made as needed.

    No component is followed as a symlink, and a ``..`` may not leave the root. Returns the last directory's fd
    (``None`` for the root itself) and whether *path* ends at the root.
    """
    fd: int | None = None
    depth = 0
    for part in path.split("/"):
        if part in ("", "."):
            continue
        if part == "..":
            if depth == 0:
                raise SetupError(f'sandbox path "{path}" escapes the chroot')
            depth -= 1
        else:
            depth += 1
        parent = root_fd if fd is None else fd
        flags = os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC
        try:
            try:
                nxt = os.open(part, flags, dir_fd=parent)
            except FileNotFoundError:
                os.mkdir(part, 0o777, dir_fd=parent)
                nxt = os.open(part, flags, dir_fd=parent)
        except OSError as e:
            raise SetupError(f'creating directory component "{part}" in the sandbox path "{path}": {e.strerror}') from e
        if fd is not None:
            os.close(fd)
        fd = nxt
    return fd, depth == 0


def _split(target: str) -> tuple[str, str]:
    """``std::filesystem::path``'s ``parent_path`` and ``filename``.

    A trailing ``/`` leaves an empty file name, and the parent loses every separator after its last name.
    """
    parent, _sep, name = target.rpartition("/")
    return parent.rstrip("/"), name


def _require_name(name: str, source: str, shown: str) -> None:
    """``requireFilename`` (``linux-derivation-builder.cc:271``), after the walk of the parents: a path that leaves
    the root is refused as such."""
    if not name:
        raise SetupError(f'sandbox path "{shown}" has a trailing slash, but its source "{source}" is not a directory')


def _bind(source: str, root: Path, target: str, optional: bool) -> None:
    """``doBind`` (``linux-derivation-builder.cc:246``): bind *source* at *target*, a path relative to *root*.

    A directory is bind-mounted, a file is bind-mounted over a new one, and a symlink is copied.
    """
    if not target or target.startswith("/"):
        raise SetupError(f'invalid path to bind mount in the chroot: "{target}"')
    parent, name = _split(target)
    if name in (".", ".."):
        raise SetupError(f'sandbox path to bind mount in the chroot has an invalid filename: "{target}"')
    # `PathFmt(chrootRootDirPath / target)`: a trailing `/` of *target* stays.
    shown = f"{root}/{target}"
    try:
        source_fd = os.open(source, os.O_PATH | os.O_NOFOLLOW | os.O_CLOEXEC)
    except (FileNotFoundError, NotADirectoryError) as e:
        if optional:
            return
        raise SetupError(f'getting attributes of path "{source}": {e.strerror}') from e
    root_fd = os.open(root, os.O_DIRECTORY | os.O_CLOEXEC)
    opened: list[int] = [source_fd, root_fd]
    try:
        st = os.fstat(source_fd)
        if stat.S_ISDIR(st.st_mode):
            dir_fd, at_root = _open_dirs(root_fd, target)
            if dir_fd is not None:
                opened.append(dir_fd)
            if at_root or dir_fd is None:
                raise SetupError(f'sandbox path "{shown}" escapes the chroot')
            _mount(f"/proc/self/fd/{source_fd}", f"/proc/self/fd/{dir_fd}", None, MS_BIND | MS_REC)
            return
        parent_fd, _at_root = _open_dirs(root_fd, parent)
        if parent_fd is not None:
            opened.append(parent_fd)
        _require_name(name, source, shown)
        in_dir = root_fd if parent_fd is None else parent_fd
        if stat.S_ISLNK(st.st_mode):
            try:
                os.symlink(os.readlink(source), name, dir_fd=in_dir)
                os.utime(name, ns=(st.st_atime_ns, st.st_mtime_ns), dir_fd=in_dir, follow_symlinks=False)
            except OSError as e:
                raise SetupError(f'creating symlink "{shown}": {e.strerror}') from e
            return
        flags = os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW | os.O_CLOEXEC
        try:
            dest_fd = os.open(name, flags, 0o666, dir_fd=in_dir)
        except OSError as e:
            raise SetupError(f'creating regular file "{shown}": {e.strerror}') from e
        opened.append(dest_fd)
        _mount(f"/proc/self/fd/{source_fd}", f"/proc/self/fd/{dest_fd}", None, MS_BIND | MS_REC)
    finally:
        for fd in opened:
            os.close(fd)


def _enter_chroot(spec: ChildSpec) -> None:
    if spec["private_network"]:
        _loopback_up()
        if spec["reapi_handoff"] is not None:
            _hand_off_listener(Path(spec["reapi_handoff"]))
    socket.sethostname("localhost")
    _check(_libc.setdomainname(b"(none)", 6), "setting the domain name")

    root = Path(spec["root"])
    _mount(None, "/", None, MS_PRIVATE | MS_REC)
    _mount(str(root), str(root), None, MS_BIND)
    # `enterChroot` (`linux-derivation-builder.cc:742`): a shared store, so a bind that `_add_path` makes in this
    # namespace after the `unshare` below still reaches the builder. A shared root makes `pivot_root` fail.
    store = str(root / spec["store_dir"].lstrip("/"))
    _mount(store, store, None, MS_BIND)
    _mount(None, store, None, MS_SHARED)
    for in_sandbox, source, optional in spec["binds"]:
        _bind(source, root, in_sandbox.lstrip("/"), optional)
    # `linux-derivation-builder.cc:881`: after the binds, which create files in it. With build users the
    # namespace does not map root, which owns `/etc`, so only its owner bits let a bind create one there
    # (nixidae/nixidae#1694). A `uid-range` build's builder owns `/etc` and keeps it writable.
    if not spec["id_range"]:
        (root / "etc").chmod(0o555)

    (root / "proc").mkdir(exist_ok=True)
    if spec["pid_namespace"]:
        _mount("none", str(root / "proc"), "proc", 0)
    else:
        _mount("/proc", str(root / "proc"), None, MS_BIND | MS_REC)
    if spec["id_range"]:
        (root / "sys").mkdir(exist_ok=True)
        if spec["host_sys"]:
            # NIX-DEFECT (#23): `linux-derivation-builder.cc:841` mounts a sysfs for every `uid-range` build, and the
            # kernel mounts one only for the owner of the caller's network namespace (`sysfs_get_tree`). A build
            # with the host's network does not own it, so Nix fails a fixed-output `uid-range` build with EPERM.
            # pynixd copies the failure, except for a build a derivation plugin gave the network: it binds the
            # host's `/sys` with its submounts, which a user namespace may bind only together. Lillecarl/nix#453;
            # `tests/root/test_uid_range.py` holds both sides.
            _mount("/sys", str(root / "sys"), None, MS_BIND | MS_REC)
        else:
            _mount("none", str(root / "sys"), "sysfs", 0)
    if Path("/dev/shm").exists():
        (root / "dev/shm").mkdir(parents=True, exist_ok=True)
        _mount("none", str(root / "dev/shm"), "tmpfs", 0, f"size={spec['shm_size']}")
    pts = root / "dev/pts"
    asked = any(target == "/dev/pts" for target, _, _ in spec["binds"])
    if Path("/dev/pts/ptmx").exists() and not (root / "dev/ptmx").exists() and not asked:
        pts.mkdir(parents=True, exist_ok=True)
        if _libc.mount(b"none", os.fsencode(pts), b"devpts", 0, b"newinstance,mode=0620") == 0:
            (root / "dev/ptmx").symlink_to("/dev/pts/ptmx")
            (pts / "ptmx").chmod(0o666)
        elif (err := ctypes.get_errno()) != errno.EINVAL:
            raise SetupError(f"mounting /dev/pts: {os.strerror(err)}")
        else:
            # A kernel with one instance for all (``linux-derivation-builder.cc:892``).
            _bind("/dev/pts", root, "dev/pts", False)
            _bind("/dev/ptmx", root, "dev/ptmx", False)

    os.unshare(os.CLONE_NEWNS)
    os.chdir(root)
    os.mkdir("real-root", 0o500)
    number = SYS_PIVOT_ROOT.get(platform.machine())
    if number is None:
        raise SetupError(f"no pivot_root syscall number for '{platform.machine()}'")
    _check(_libc.syscall(number, b".", b"real-root"), "pivot_root")
    os.chroot(".")
    _check(_libc.umount2(b"real-root", MNT_DETACH), "unmounting the real root")
    os.rmdir("real-root")


def _filter_syscalls(no_new_privileges: bool) -> None:
    """``setupSeccomp`` (``linux/build/linux-derivation-builder.cc:79``): no setuid or setgid file, no xattr.

    NAR cannot hold an extended attribute or an ACL, so a builder never gets to make one.
    """
    rules = seccomp.SyscallFilter(defaction=seccomp.ALLOW)
    machine = platform.machine()
    try:
        if machine == "x86_64":
            rules.add_arch(seccomp.Arch.X86)
            rules.add_arch(seccomp.Arch.X32)
        elif machine == "aarch64":
            try:
                rules.add_arch(seccomp.Arch.ARM)
            except RuntimeError:
                print(
                    "unable to add ARM seccomp architecture; this may result in spurious build failures"
                    " if running 32-bit ARM processes",
                    file=sys.stderr,
                )
        for perm in (stat.S_ISUID, stat.S_ISGID):
            for call, index in CHMOD_CALLS:
                rules.add_rule(seccomp.ERRNO(errno.EPERM), call, seccomp.Arg(index, seccomp.MASKED_EQ, perm, perm))
        for call in XATTR_CALLS:
            rules.add_rule(seccomp.ERRNO(errno.ENOTSUP), call)
        rules.set_attr(seccomp.Attr.CTL_NNP, 1 if no_new_privileges else 0)
        rules.load()
    except RuntimeError as e:
        raise SetupError(f"setting up the system call filter: {e}") from e


def _scope_abstract_sockets() -> None:
    """``setupLandlock`` (``linux/build/linux-derivation-builder.cc:201``): no connect to an abstract socket made outside.

    Two fixed-output builds share the host's network namespace, so without this they can talk.
    """
    abi = _libc.syscall(SYS_LANDLOCK_CREATE_RULESET, None, 0, LANDLOCK_CREATE_RULESET_VERSION)
    if abi < 6:
        return
    # struct landlock_ruleset_attr: handled_access_fs, handled_access_net, scoped.
    attr = struct.pack("=QQQ", 0, 0, LANDLOCK_SCOPE_ABSTRACT_UNIX_SOCKET)

    def refused(what: str) -> None:
        """``enterChroot`` (``:412``) warns on EPERM: no CAP_SYS_ADMIN and ``allow-new-privileges``."""
        err = ctypes.get_errno()
        if err != errno.EPERM:
            raise SetupError(f"{what}: {os.strerror(err)}")
        print(f"warning: setting up landlock: {what}: {os.strerror(err)}", file=sys.stderr)

    ruleset = _libc.syscall(SYS_LANDLOCK_CREATE_RULESET, attr, len(attr), 0)
    if ruleset == -1:
        refused("failed to create a landlock ruleset")
        return
    try:
        if _libc.syscall(SYS_LANDLOCK_RESTRICT_SELF, ruleset, 0) == -1:
            refused("failed to apply landlock")
    finally:
        os.close(ruleset)


def _set_user(groups: list[int] | None, gid: int, uid: int) -> None:
    """``setUser`` within ``preserveDeathSignal``: a change of credentials clears the parent death signal.

    *groups* ``None`` keeps them: in a user namespace with ``setgroups`` denied, the call fails.
    """
    # 0 in a pid namespace, which cannot name a parent outside it. An orphan's new parent is not always pid 1:
    # a subreaper, such as a systemd user session, takes it.
    parent = os.getppid()
    if groups is not None:
        os.setgroups(groups)
    os.setgid(gid)
    os.setuid(uid)
    if LINUX:
        _prctl(PR_SET_PDEATHSIG, signal.SIGKILL)
        if os.getppid() != parent:
            raise SetupError("the sandbox helper died")


def _close_extra_fds(keep: int) -> None:
    """``closeExtraFDs`` (``unix/build/derivation-builder.cc:975``), but *keep*: the close-on-exec status pipe."""
    limit = resource.getrlimit(resource.RLIMIT_NOFILE)[0]
    os.closerange(3, keep)
    os.closerange(keep + 1, limit if limit != resource.RLIM_INFINITY else 1 << 20)


def _lowest_priority() -> None:
    """Give the builder and all it starts the least CPU and I/O the kernel allows, below pynixd and any client.

    A local Chromium build (``siso``, ``ld.lld``, eslint on node) held load 128 on 16 cores, and pynixd's event loop
    got 0.1-0.2 of a core: its REAPI reads waited 5 s and more. The calls only lower priority, which needs no
    privilege, and a builder cannot raise it again. Each is best effort: a kernel without one builds at the rest.
    """
    with contextlib.suppress(OSError):
        os.setpriority(os.PRIO_PROCESS, 0, 19)
    if not LINUX:
        return
    with contextlib.suppress(OSError):
        os.sched_setscheduler(0, os.SCHED_IDLE, os.sched_param(0))
    if (number := SYS_IOPRIO_SET.get(platform.machine())) is not None:
        _libc.syscall(number, IOPRIO_WHO_PROCESS, 0, IOPRIO_CLASS_IDLE << IOPRIO_CLASS_SHIFT)
    # `setsid` made a new autogroup, which competes with pynixd's as an equal whatever its tasks' policy.
    for _ in range(AUTOGROUP_TRIES):
        try:
            Path("/proc/self/autogroup").write_text("19")
        except OSError as e:
            if e.errno != errno.EAGAIN:
                return  # no autogroup in this kernel, or it is off
            time.sleep(AUTOGROUP_PAUSE)
        else:
            return


def _set_personality(system: str) -> None:
    """``setPersonality`` (``linux/personality.cc:13``): a 32-bit build sees a 32-bit machine, and no build gets random
    addresses, which would differ from one build to the next."""
    if runs_32bit(system):
        _check(_libc.personality(ctypes.c_ulong(PER_LINUX32)), "cannot set 32-bit personality")
    current = _libc.personality(ctypes.c_ulong(PERSONALITY_ASK))
    if current != -1:
        _libc.personality(ctypes.c_ulong(current | ADDR_NO_RANDOMIZE))


def _run_child(spec: ChildSpec, status_fd: int) -> None:
    """``runChild`` (``unix/build/derivation-builder.cc:933``) after ``commonChildInit`` (``child.cc:10``)."""
    os.setsid()
    _lowest_priority()
    os.dup2(2, 1)
    null = os.open("/dev/null", os.O_RDWR | os.O_CLOEXEC)
    os.dup2(null, 0)
    os.close(null)
    user = spec["build_user"]
    if (external := spec["external"]) is not None:
        _run_external(spec, external, user)
    # `preloadNSS` is glibc's (`globals.cc:537`).
    if spec["fetchurl"] is not None and LINUX:
        fetchurl.preload_nss()
    if spec["chroot"]:
        _enter_chroot(spec)
        if user is not None:
            # `setUser` (`linux-derivation-builder.cc:930`): host root until here, so the binds read what root may.
            _set_user(None, spec["sandbox_gid"], spec["sandbox_uid"])
    elif user is not None and spec["darwin"] is None:
        # `DerivationBuilderImpl::setUser` (`derivation-builder.cc:1037`).
        _set_user(spec["build_groups"], user[1], user[0])
    if spec["no_new_privileges"]:
        _prctl(PR_SET_NO_NEW_PRIVS, 1)
    if spec["filter_syscalls"]:
        _filter_syscalls(spec["no_new_privileges"])
    if LINUX:
        _scope_abstract_sockets()
        _set_personality(spec["system"])
    os.chdir(spec["work_dir"])
    _close_extra_fds(status_fd)
    resource.setrlimit(resource.RLIMIT_CORE, (0, resource.RLIM_INFINITY))
    set_soft_stack(spec["stack_limit"])
    os.umask(0o022)
    if (darwin_spec := spec["darwin"]) is not None:
        # `runChild` (`derivation-builder.cc:987`): darwin's `setUser` is the user, then the profile.
        if user is not None:
            _set_user(spec["build_groups"], user[1], user[0])
        _enter_profile(darwin_spec)
        os.write(2, b"\x02\n")
    if spec["fetchurl"] is not None:
        fetchurl.run(spec["fetchurl"])
    if spec["buildenv"] is not None:
        buildenv.run(spec["buildenv"])
    if spec["unpack_channel"] is not None:
        unpack_channel.run(spec["unpack_channel"])
    builder = spec["builder"]
    if builder.startswith("builtin:"):
        # `runChild` (`derivation-builder.cc:1007`): a builtin with no entry in `builtinBuilders`.
        message = show_error(f"unsupported builtin builder '{magenta(builder.removeprefix('builtin:'))}'")
        os.write(2, f"{message}\n".encode(errors="surrogateescape"))
        os._exit(1)
    argv = [os.path.basename(builder), *spec["args"]]
    # Python ignores them, and an ignored signal stays ignored across `execve`. Not for the builtins above, which are
    # Python.
    for ignored in (signal.SIGPIPE, signal.SIGXFSZ):
        signal.signal(ignored, signal.SIG_DFL)
    try:
        if darwin_spec is not None:
            _spawn_exec(builder, argv, spec["env"], darwin_spec["platform"])
        else:
            os.execve(builder, argv, spec["env"])
    except OSError as e:
        # `runChild` (`derivation-builder.cc:1377`): set-up is over, so the error goes to the log, not STATUS_FD.
        os.write(2, f"error: executing '{builder}': {e.strerror}\n".encode(errors="surrogateescape"))
        os._exit(1)


def _enter_profile(spec: DarwinSpec) -> None:
    """``DarwinDerivationBuilder::setUser`` (``darwin-derivation-builder.cc:41``) after the user: apply the profile.

    A profile the kernel refuses ends the helper on the terminal before ``\\2``, as Nix's child does (``:176``).
    """
    try:
        text = darwin.profile(spec)
    except darwin.ProfileError as e:
        raise SetupError(str(e)) from e
    if os.environ.get("_NIX_TEST_NO_SANDBOX") == "1":
        return
    words = [os.fsencode(word) for word in darwin.parameters(spec, os.environ)]
    params = (ctypes.c_char_p * (len(words) + 1))(*words, None)
    error = ctypes.c_char_p()
    init = _libc.sandbox_init_with_parameters
    init.argtypes = [ctypes.c_char_p, ctypes.c_uint64, ctypes.POINTER(ctypes.c_char_p), ctypes.POINTER(ctypes.c_char_p)]
    if init(text.encode(), 0, params, ctypes.byref(error)):
        reason = "(null)" if error.value is None else error.value.decode(errors="surrogateescape")
        os.write(2, f"failed to configure sandbox: {reason}\n".encode(errors="surrogateescape"))
        os._exit(1)


def _spawn_exec(builder: str, argv: list[str], env: dict[str, str], platform: str) -> None:
    """``DarwinDerivationBuilder::execBuilder`` (``darwin-derivation-builder.cc:183``): ``posix_spawn`` as an exec.

    The derivation's system picks the slice of a universal binary, and a native one leaves Rosetta.
    Returns only on failure, with the error raised.
    """
    attr = ctypes.c_void_p()
    if _libc.posix_spawnattr_init(ctypes.byref(attr)):
        raise OSError(ctypes.get_errno(), "failed to initialize builder")
    if _libc.posix_spawnattr_setflags(ctypes.byref(attr), ctypes.c_short(POSIX_SPAWN_SETEXEC)):
        raise OSError(ctypes.get_errno(), "failed to initialize builder")
    if (cpu := CPU_TYPES.get(platform)) is not None:
        if platform == "aarch64-darwin":
            affinity = ctypes.c_int(0)
            _libc.sysctlbyname(
                b"kern.curproc_arch_affinity", None, None, ctypes.byref(affinity), ctypes.sizeof(affinity)
            )
        cpu_type = ctypes.c_int(cpu)
        _libc.posix_spawnattr_setbinpref_np(ctypes.byref(attr), 1, ctypes.byref(cpu_type), None)
    c_argv = (ctypes.c_char_p * (len(argv) + 1))(*[os.fsencode(a) for a in argv], None)
    words = [os.fsencode(f"{name}={value}") for name, value in env.items()]
    c_env = (ctypes.c_char_p * (len(words) + 1))(*words, None)
    # On success `POSIX_SPAWN_SETEXEC` replaces this process, as `execve` does; the result is an errno.
    err = _libc.posix_spawn(None, os.fsencode(builder), None, ctypes.byref(attr), c_argv, c_env)
    raise OSError(err, os.strerror(err))


def _run_external(spec: ChildSpec, argv: list[str], user: tuple[int, int] | None) -> None:
    """``ExternalDerivationBuilder::startChild`` (``external-derivation-builder.cc:78``): ``chdir``, ``setUser``, ``execv``.

    No seccomp, no ``no_new_privs`` and no socket scoping, as in Nix: the program may start a VM. The status pipe
    is close-on-exec, so a failed ``execv`` is a set-up error and a started program reports on the terminal.
    """
    os.chdir(spec["work_dir"])
    if user is not None:
        _set_user(spec["build_groups"], user[1], user[0])
    try:
        os.execv(argv[0], argv)
    except OSError as e:
        raise SetupError(f'executing "{argv[0]}": {e.strerror}') from e


def _report(status_fd: int, message: str) -> None:
    os.write(status_fd, message.encode(errors="surrogateescape"))


def _add_path(spec: ChildSpec, source: str, target: str) -> str | None:
    """``addDependency`` (``linux-derivation-builder.cc:959``): bind *source* at *target* in the running sandbox.

    The helper's own process is still in the namespace from before ``pivot_root``, so it needs no ``setns``.
    """
    store = spec["store_dir"]
    if os.path.dirname(target) != store:
        return f"'{target}' is not a path in the store '{store}'"
    root = Path(spec["root"])
    # `addDependencyPrep` (`chroot-derivation-builder.cc:117`).
    if os.path.lexists(root / target.lstrip("/")):
        return f"store path '{target}' already exists in the sandbox"
    try:
        _bind(source, root, target.lstrip("/"), False)
    except (OSError, SetupError) as e:
        return str(e)
    return None


async def _answer_adds(spec: ChildSpec, control: socket.socket) -> None:
    """Answer each add request on *control*: a JSON line in, a JSON line out."""
    async with await SocketStream.from_socket(control) as stream:
        lines = BufferedByteReceiveStream(stream)
        while True:
            try:
                line = await lines.receive_until(b"\n", 1 << 20)
            except (anyio.EndOfStream, anyio.IncompleteRead):
                return
            request = json.loads(line)
            # Not `to_thread`: after `unshare(CLONE_NEWPID)` the kernel refuses this process a thread
            # ("can't start new thread"). The bind is a few syscalls, and the loop serves nothing else.
            error = _add_path(spec, request["source"], request["target"])
            await stream.send(json.dumps({"error": error}).encode() + b"\n")


async def _wait_serving(spec: ChildSpec, pid: int, control: socket.socket | None, samples: list[UsageSample]) -> None:
    """Return when *pid* exits, and serve :func:`_answer_adds` and sample the cgroup until then."""
    pidfd = os.pidfd_open(pid)
    try:
        async with anyio.create_task_group() as tg:
            if control is not None:
                tg.start_soon(_answer_adds, spec, control)
            if spec["cgroup_report"] and spec["cgroup"] is not None and spec["sample_seconds"] > 0:
                tg.start_soon(
                    functools.partial(
                        build_cgroup.sample_every,
                        Path(spec["cgroup"]),
                        spec["sample_seconds"],
                        samples,
                        in_thread=False,
                    )
                )
            await anyio.wait_readable(pidfd)
            tg.cancel_scope.cancel()
    finally:
        os.close(pidfd)


def _drop_terminal() -> None:
    """Close every copy of the build's terminal here, so the log ends when the builder closes it (``timeout.sh:18``).

    Nix's parent holds no copy. Measured in the test guest: the helper held the terminal on fds 68 and 69 as well as
    1 and 2, and with only 1 and 2 redirected the log never ended.
    """
    terminal = os.fstat(1)
    for name in os.listdir(FD_DIR):
        fd = int(name)
        try:
            same = os.path.samestat(os.fstat(fd), terminal)
        except OSError:
            continue
        if same and fd > 2:
            os.close(fd)
    null = os.open(os.devnull, os.O_RDWR)
    for fd in (1, 2):
        os.dup2(null, fd)
    os.close(null)


def _kill_group(pid: int) -> None:
    """``Pid::kill`` with ``setSeparatePG`` (``processes.cc:109``): the builder and all that is in its process group.

    A builder that has exited stays a zombie until ``wait4``, so the kill leaves its status as it was, and no other
    group can have its id.
    """
    try:
        os.killpg(pid, signal.SIGKILL)
    except ProcessLookupError:
        # It has not made its group yet.
        with contextlib.suppress(ProcessLookupError):
            os.kill(pid, signal.SIGKILL)


def _kill_on_term(pid: int) -> None:
    """pynixd sends SIGTERM when the log ends (``unprepareBuild``, ``derivation-builder.cc:187``), and to stop a build."""
    signal.signal(signal.SIGTERM, lambda _sig, _frame: _kill_group(pid))


def _others_in_group(leader: int) -> bool:
    """Whether the process group of *leader* holds a process that runs, *leader* left out."""
    for name in os.listdir("/proc"):
        if name.isdigit() and int(name) != leader:
            with contextlib.suppress(OSError):
                state, _parent, group = Path("/proc", name, "stat").read_text().rpartition(")")[2].split()[:3]
                if int(group) == leader and state not in "ZX":
                    return True
    return False


def _end_group(pid: int) -> None:
    """End what a builder that has exited left in its process group, once its log has ended.

    Not at once: such a process may still write the end of the log, as Nix lets it. SIGTERM says that the log ended.
    Before ``wait4``, which frees the group's id. A poll: the kernel tells nobody that a process group is empty.
    """
    signal.pthread_sigmask(signal.SIG_BLOCK, {signal.SIGTERM})
    # Twice: one look misses a process that forks and exits between the listing and the read of its own `stat`.
    while _others_in_group(pid) or _others_in_group(pid):
        came = signal.sigtimedwait({signal.SIGTERM}, GROUP_POLL_SECONDS)
        # CPython returns a record that nobody filled, and not None, when another signal interrupts the wait and the
        # time is over by then (`signalmodule.c:1258` of 3.14.10).
        if came is not None and came.si_signo == signal.SIGTERM:
            _kill_group(pid)
            break


def _exit_like(status: int) -> None:
    if os.WIFSIGNALED(status):
        sig = os.WTERMSIG(status)
        # SIGKILL and SIGSTOP take no handler: `signal.signal` refuses them, and the helper then exits 1.
        if sig not in (signal.SIGKILL, signal.SIGSTOP):
            signal.signal(sig, signal.SIG_DFL)
        os.kill(os.getpid(), sig)
    os._exit(os.waitstatus_to_exitcode(status) if os.WIFEXITED(status) else 1)


def die_with(parent: int | None) -> None:
    """SIGKILL this process when its parent dies, and now when *parent* is dead already."""
    # darwin has no parent death signal, and neither has Nix's child there.
    if not LINUX:
        return
    _prctl(PR_SET_PDEATHSIG, signal.SIGKILL)
    if parent is not None and os.getppid() != parent:
        os.kill(os.getpid(), signal.SIGKILL)


def main() -> None:
    if LINUX:
        bump_file_limit()
    spec_path, status_arg, *control_arg = sys.argv[1:4]
    run(spec_path, int(status_arg), socket.socket(fileno=int(control_arg[0])) if control_arg else None)


def run(spec_path: str, status_fd: int, control: socket.socket | None, *, parent: int | None = None) -> None:
    """Run the job in *spec_path*, and end this process as the builder ended. *parent* is the zygote that forked it."""
    os.set_inheritable(status_fd, False)
    if control is not None:
        control.set_inheritable(False)
    try:
        die_with(parent)
        spec: ChildSpec = json.loads(Path(spec_path).read_text())
        # Before the fork, so that the builder starts in it. The interpreter's own pages stay charged to pynixd.
        if spec["cgroup"] is not None:
            Path(spec["cgroup"], "cgroup.procs").write_text(str(os.getpid()))
            _raise_oom_score()
        uid, gid = os.getuid(), os.getgid()
        if spec["build_user"] is not None:
            _refuse_root(spec, spec["build_user"][0])
            if not LINUX:
                # On Linux pynixd gave a user with no process (`users.acquire`): one that is here now is not this build's.
                _kill_sandbox(spec, spec["build_user"][0])
        if spec["chroot"]:
            # `linux-derivation-builder.cc:566`: before the user namespace, which cannot drop them. EPERM is an
            # unprivileged helper's answer, or that of a namespace whose `setgroups` is denied.
            try:
                os.setgroups([])
            except PermissionError:
                if spec["require_drop_groups"]:
                    raise SetupError(
                        "setgroups failed. Set the require-drop-supplementary-groups option to false to skip this step."
                    ) from None
            except OSError as e:
                raise SetupError(f"setgroups failed: {e.strerror}") from e
            mapper = _start_mapper(spec) if spec["build_user"] is not None else None
            flags = os.CLONE_NEWUSER | os.CLONE_NEWNS | os.CLONE_NEWIPC | os.CLONE_NEWUTS
            if spec["pid_namespace"]:
                flags |= os.CLONE_NEWPID
            if spec["private_network"]:
                flags |= os.CLONE_NEWNET
            if spec["cgroup"] is not None:
                # The build reads `/` as its cgroup, not a name that changes with each build
                # (`linux-derivation-builder.cc:919`).
                flags |= os.CLONE_NEWCGROUP
            os.unshare(flags)
            if mapper is not None:
                _await_mapper(*mapper)
            else:
                _map_ids(spec, uid, gid)
    except (OSError, SetupError) as e:
        _report(status_fd, f"setting up the sandbox: {e}")
        os._exit(1)

    pid = os.fork()
    if pid == 0:
        try:
            if LINUX:
                _prctl(PR_SET_PDEATHSIG, signal.SIGKILL)
            _run_child(spec, status_fd)
            raise SetupError(f"executing '{spec['builder']}' returned")
        except (OSError, SetupError) as e:
            _report(status_fd, str(e))
        os._exit(1)
    _drop_terminal()
    _kill_on_term(pid)
    # Only now an event loop: the `unshare` above refuses a process with a second thread, and a fork copies a loop.
    samples: list[UsageSample] = []
    # On darwin there is no pidfd, no control socket (`unsupported` keeps recursive builds off) and no cgroup:
    # `wait4` alone waits.
    if LINUX:
        anyio.run(_wait_serving, spec, pid, control, samples)
        if spec["build_user"] is None and not (spec["chroot"] and spec["pid_namespace"]):
            _end_group(pid)
    # The sandbox's pid 1 reaps its orphans, so its usage holds theirs too.
    _pid, status, rusage = os.wait4(pid, 0)
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
    signal.pthread_sigmask(signal.SIG_UNBLOCK, {signal.SIGTERM})
    if (leftover_uid := uid_left_running(spec)) is not None:
        try:
            _kill_sandbox(spec, leftover_uid)
        except SetupError as e:
            _report(status_fd, str(e))
    os.close(status_fd)
    if spec["cgroup_report"] and spec["cgroup"] is not None:
        usage = replace(build_cgroup.read(Path(spec["cgroup"])), samples=tuple(samples))
        write_usage(Path(spec["usage_file"]), usage)
    elif spec["cgroup"] is None:
        write_usage(Path(spec["usage_file"]), from_rusage(rusage))
    _exit_like(status)


if __name__ == "__main__":
    main()
