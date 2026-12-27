"""End every process of a build user: ``killUser`` (``processes.cc:160``).

``python kill_user.py UID`` does it for a pynixd with no zygote. The standard library alone, so that this takes the start
of a bare interpreter and not the sandbox helper's imports.
"""

from __future__ import annotations

import contextlib
import ctypes
import errno
import os
import signal
import sys
import time

LINUX = sys.platform == "linux"
_LINUX_CAPABILITY_VERSION_3 = 0x20080522
GONE_SECONDS = 2.0
GONE_POLL_SECONDS = 0.002

_libc = ctypes.CDLL(None, use_errno=True)


class KillError(Exception):
    """The user's processes may still run."""


class _CapHeader(ctypes.Structure):
    _fields_ = (("version", ctypes.c_uint32), ("pid", ctypes.c_int))


class _CapData(ctypes.Structure):
    _fields_ = (("effective", ctypes.c_uint32), ("permitted", ctypes.c_uint32), ("inheritable", ctypes.c_uint32))


def _raise_errno() -> None:
    err = ctypes.get_errno()
    raise OSError(err, os.strerror(err))


def drop_capabilities() -> None:
    """Drop every capability of this process.

    ``setuid`` from root drops them on its own (``capabilities(7)``), as in Nix's ``killUser``. In the sandbox's user
    namespace the helper is not root there but the overflow uid, so ``setuid`` keeps them, and a ``kill(-1)`` with
    ``CAP_KILL`` reached the helper too: every build on sg1's static builders failed with signal 9.
    """
    data = (_CapData * 2)()
    if _libc.capset(ctypes.byref(_CapHeader(_LINUX_CAPABILITY_VERSION_3, 0)), data) == -1:
        _raise_errno()


def _kill_all() -> None:
    """``kill(-1, SIGKILL)``, the caller left out.

    darwin's libc ``kill`` follows POSIX, and a POSIX ``kill(-1)`` signals the caller too: the killer died, and every
    build user's build failed with "cannot kill processes". Nix calls the system call with ``posix`` false
    (``processes.cc:181``). Not through ``syscall()``: it is variadic, and on arm64 darwin passes variadic arguments
    on the stack, which ctypes cannot do. libc's ``__kill(pid, sig, posix)`` is that system call, not variadic.
    """
    if LINUX:
        os.kill(-1, signal.SIGKILL)
        return
    kill = _libc.__kill
    kill.argtypes = [ctypes.c_int, ctypes.c_int, ctypes.c_int]
    if kill(-1, signal.SIGKILL, 0) == -1:
        _raise_errno()


def _runs(pid: str, uid: int) -> bool:
    """Whether *pid* is a process of *uid* that has not ended; a zombie has."""
    with contextlib.suppress(OSError):
        if os.stat(f"/proc/{pid}").st_uid == uid:
            with open(f"/proc/{pid}/stat", "rb") as file:
                return file.read().rpartition(b")")[2].split()[0] not in (b"Z", b"X")
    return False


def _await_gone(uid: int) -> None:
    """Return once the killed processes of *uid* have ended: ``kill`` returns before they do, and a system call under
    way still completes. Nix does not wait.

    A poll, as the kernel tells nobody that a user has no process. Past the limit, one hangs in the kernel: it runs no
    more code of its own.
    """
    deadline = time.monotonic() + GONE_SECONDS
    left = [pid for pid in os.listdir("/proc") if pid.isdigit()]
    while (left := [pid for pid in left if _runs(pid, uid)]) and time.monotonic() < deadline:
        time.sleep(GONE_POLL_SECONDS)


def kill_user(uid: int, *, wait: bool) -> None:
    """``killUser`` (``processes.cc:160``): ``kill(-1)`` as *uid* reaches every process of *uid*.

    With *wait*, it returns once they have ended: 8.5 ms on a host with 1528 processes.
    It forks: only for a process with one thread.
    """
    pid = os.fork()
    if pid == 0:
        try:
            os.setuid(uid)
            if LINUX:
                drop_capabilities()
            while True:
                try:
                    _kill_all()
                    break
                except OSError as e:
                    if e.errno in (errno.ESRCH, errno.EPERM):
                        break
                    if e.errno != errno.EINTR:
                        raise
        except OSError as e:
            os.write(2, f"pynixd: killing the processes of uid {uid}: {e}\n".encode())
            os._exit(1)
        os._exit(0)
    _pid, status = os.waitpid(pid, 0)
    if status != 0:
        # `processes.cc:198` adds `statusToString` (`processes.cc:378`).
        if os.WIFSIGNALED(status):
            sig = os.WTERMSIG(status)
            ended = f"failed due to signal {sig} ({signal.strsignal(sig)})"
        else:
            ended = f"failed with exit code {os.waitstatus_to_exitcode(status)}"
        raise KillError(f"cannot kill processes for uid '{uid}': {ended}")
    if wait and LINUX:
        _await_gone(uid)


if __name__ == "__main__":
    try:
        kill_user(int(sys.argv[1]), wait=True)
    except KillError as e:
        sys.exit(str(e))
