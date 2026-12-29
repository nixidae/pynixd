"""The sandbox helper runs a builder as Nix's chroot builder does (`linux-derivation-builder.cc:506`).

It needs unprivileged user namespaces; the guest has them, as `nix build --store DIR` there shows.
"""

from __future__ import annotations

import contextlib
import ctypes
import errno
import json
import os
import platform
import shutil
import signal
import socket
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

import pytest

from pynixd_store.builder import child, local, users
from pynixd_store.builder.child import SetupError, uid_left_running
from pynixd_store.builder.kill_user import drop_capabilities
from pynixd_store.builder.spec import ChildSpec

pytestmark = pytest.mark.skipif(sys.platform != "linux", reason="the chroot helper is Linux's")

SH = os.path.realpath("/bin/sh")
COREUTILS = os.path.dirname(os.path.realpath(shutil.which("ls") or "/bin/ls"))


def _spec(root: Path, script: str, **over: object) -> ChildSpec:
    for d in ("etc", "tmp", "nix/store", "dev"):
        (root / d).mkdir(parents=True, exist_ok=True)
    build = root.parent / "build"
    build.mkdir(exist_ok=True)
    spec: ChildSpec = {
        "builder": SH,
        "args": ["-c", script],
        "env": {"PATH": COREUTILS, "FOO": "bar"},
        "chroot": True,
        "root": str(root),
        "binds": [
            ("/nix/store", "/nix/store", False),
            ("/build", str(build), False),
            ("/dev/null", "/dev/null", False),
        ],
        "private_network": True,
        "host_sys": False,
        "reapi_handoff": None,
        "pid_namespace": True,
        "sandbox_uid": 1000,
        "sandbox_gid": 100,
        "build_user": None,
        "build_groups": [],
        "stack_limit": 8 << 20,
        "build_ids": 1,
        "system": f"{platform.machine()}-linux",
        "id_range": False,
        "darwin": None,
        "external": None,
        "work_dir": "/build",
        "shm_size": "50%",
        "no_new_privileges": True,
        "filter_syscalls": True,
        "require_drop_groups": False,
        "fetchurl": None,
        "buildenv": None,
        "unpack_channel": None,
        "store_dir": "/nix/store",
        "usage_file": str(root.parent / "usage.json"),
        "cgroup": None,
        "cgroup_report": False,
        "sample_seconds": 0,
    }
    spec.update(over)  # type: ignore[typeddict-item]  # the tests vary one key at a time
    return spec


def _run(tmp_path: Path, spec: ChildSpec, extra_fds: tuple[int, ...] = ()) -> tuple[int, str, str]:
    spec_file = tmp_path / "spec.json"
    spec_file.write_text(json.dumps(spec))
    read, write = os.pipe()
    proc = subprocess.run(
        [sys.executable, "-m", "pynixd_store.builder.child", str(spec_file), str(write)],
        pass_fds=(write, *extra_fds),
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    os.close(write)
    with os.fdopen(read) as status:
        return proc.returncode, proc.stdout + proc.stderr, status.read()


def test_the_builder_runs_as_the_sandbox_user_in_its_own_namespaces(tmp_path: Path) -> None:
    script = 'echo "$FOO $(id -u):$(id -g) $$ $PWD $(cat /proc/sys/kernel/hostname)"; ls /'
    code, out, status = _run(tmp_path, _spec(tmp_path / "root", script))
    assert (code, status) == (0, ""), out
    first, *listing = out.splitlines()
    assert first == "bar 1000:100 1 /build localhost"
    assert "real-root" not in listing
    assert {"build", "dev", "etc", "nix", "proc", "tmp"} <= set(listing)


def test_without_a_pid_namespace_the_sandbox_shows_the_helpers_proc(tmp_path: Path) -> None:
    """A pod's container gives the pid namespace: the helper binds its `/proc`, and the builder is not pid 1."""
    script = "[ $$ != 1 ] && echo own-pid; [ -r /proc/self/status ] && echo proc; cat /proc/sys/kernel/hostname"
    code, out, status = _run(tmp_path, _spec(tmp_path / "root", script, pid_namespace=False))
    assert (code, status) == (0, ""), out
    assert out.splitlines() == ["own-pid", "proc", "localhost"]


@pytest.mark.parametrize(
    ("chroot", "pid_namespace", "build_user", "uid"),
    [
        (True, True, (30002, 30000), None),
        # sg1's static builders: the helper is in the sandbox's user namespace, where 30002 is unmapped.
        (True, False, (30002, 30000), 1000),
        (False, True, (30002, 30000), 30002),
        (True, False, None, None),
    ],
)
def test_the_helper_ends_what_a_build_left_as_the_uid_it_sees(
    chroot: bool, pid_namespace: bool, build_user: tuple[int, int] | None, uid: int | None
) -> None:
    spec = {"chroot": chroot, "pid_namespace": pid_namespace, "build_user": build_user, "sandbox_uid": 1000}
    assert uid_left_running(spec) == uid  # type: ignore[arg-type]  # the keys it reads, not a whole ChildSpec


def test_a_stopped_sandbox_has_no_process_when_its_helper_ends(tmp_path: Path) -> None:
    """The caller deletes the sandbox's directories next. nixidae/nixidae#2292."""
    # 7919 names this test's processes: the sandbox's pid 1, one child, and one in a process group of its own.
    script = "sleep 7919 & set -m; sleep 7919 & echo up; exec sleep 7919"
    spec_file = tmp_path / "spec.json"
    spec_file.write_text(json.dumps(_spec(tmp_path / "root", script)))
    read, write = os.pipe()
    with subprocess.Popen(
        [sys.executable, "-m", "pynixd_store.builder.child", str(spec_file), str(write)],
        pass_fds=(write,),
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
    ) as helper:
        os.close(write)
        if helper.stdout is None:
            raise AssertionError("no pipe")
        try:
            said = helper.stdout.readline()
            assert said == b"up\n", (said, helper.poll(), os.read(read, 1000))
            # `up` comes before the shell's forks are `sleep`. Nothing announces an exec, so this asks again.
            begun = time.monotonic()
            while (running := _count("7919")) < 3 and time.monotonic() - begun < 10:
                time.sleep(0.01)
            assert running == 3
            helper.send_signal(signal.SIGTERM)
            helper.wait(timeout=20)
            assert _count("7919") == 0
        finally:
            helper.kill()
    os.close(read)


def _count(argument: str) -> int:
    """The processes on this host that have *argument*."""
    found = 0
    for entry in Path("/proc").iterdir():
        if entry.name.isdigit():
            with contextlib.suppress(OSError):
                found += argument.encode() in (entry / "cmdline").read_bytes().split(b"\0")
    return found


ORPHAN = """
import os, signal, time
from pynixd_store.builder import child

PR_SET_CHILD_SUBREAPER = 36
child._prctl(PR_SET_CHILD_SUBREAPER, 1)
read, write = os.pipe()
if os.fork() == 0:
    helper = os.getpid()
    if os.fork() == 0:
        def setuid(uid):
            os.kill(helper, signal.SIGKILL)
            while os.getppid() == helper:
                time.sleep(0.001)
        os.setuid = setuid
        try:
            child._set_user(None, os.getgid(), os.getuid())
            os.write(write, b"went on")
        except child.SetupError as e:
            os.write(write, str(e).encode())
        os._exit(0)
    signal.pause()
os.close(write)
print(os.read(read, 100).decode())
"""


def test_a_builder_whose_helper_died_below_a_subreaper_does_not_go_on() -> None:
    """The helper dies as the builder changes its user, which clears the parent death signal. nixidae/nixidae#2291."""
    done = subprocess.run([sys.executable, "-c", ORPHAN], capture_output=True, text=True, timeout=30, check=False)
    assert done.stdout.strip() == "the sandbox helper died", done.stderr


def _effective_capabilities() -> int:
    for line in Path("/proc/self/status").read_text().splitlines():
        if line.startswith("CapEff:"):
            return int(line.split()[1], 16)
    raise AssertionError("no CapEff in /proc/self/status")


def test_the_killer_keeps_no_capability_in_the_sandbox_s_namespace() -> None:
    """The helper's user namespace gives it every capability, and `setuid` there keeps them: with `CAP_KILL`,
    `kill(-1)` reached the helper itself, and every build on sg1's static builders failed with signal 9."""
    pid = os.fork()
    if pid == 0:
        code = 3
        try:
            os.unshare(os.CLONE_NEWUSER)
            code = 2 if _effective_capabilities() == 0 else 1
            drop_capabilities()
            code = 0 if _effective_capabilities() == 0 else 1
        finally:
            os._exit(code)
    assert os.waitstatus_to_exitcode(os.waitpid(pid, 0)[1]) == 0


_PRIORITY = """
import ctypes, json, os, platform, pathlib
ioprio_get = {"x86_64": 252, "aarch64": 31, "riscv64": 31}[platform.machine()]
autogroup = pathlib.Path("/proc/self/autogroup")
print(json.dumps({
    "policy": os.sched_getscheduler(0),
    "nice": os.getpriority(os.PRIO_PROCESS, 0),
    "io_class": ctypes.CDLL(None).syscall(ioprio_get, 1, 0) >> 13,
    "autogroup": autogroup.read_text().split()[-1] if autogroup.exists() else None,
}))
"""


@pytest.mark.parametrize("chroot", [True, False])
def test_the_builder_runs_at_the_lowest_priority(tmp_path: Path, chroot: bool) -> None:
    """A local Chromium build held load 128 on 16 cores and pynixd's loop got 0.1-0.2 of a core: a builder and all
    it starts wait behind pynixd for CPU and I/O. The autogroup is the session's, which `setsid` made new."""
    work = tmp_path / "work"
    work.mkdir()
    over: dict[str, object] = {"builder": sys.executable, "args": ["-c", _PRIORITY]}
    if not chroot:
        over |= {"chroot": False, "binds": [], "private_network": False, "work_dir": str(work)}
    spec = _spec(tmp_path / "root", "", **over)
    if not chroot:
        spec["root"] = ""
    code, out, status = _run(tmp_path, spec)
    assert (code, status) == (0, ""), out
    seen = json.loads(out.splitlines()[-1])
    assert seen["policy"] == os.SCHED_IDLE
    assert seen["nice"] == 19
    assert seen["io_class"] == 3  # IOPRIO_CLASS_IDLE
    assert seen["autogroup"] in {None, "19"}


def test_without_the_chroot_the_builder_runs_on_the_host_as_its_caller(tmp_path: Path) -> None:
    """`LinuxDerivationBuilder` (`linux/build/linux-derivation-builder.hh:24`): no namespace, no chroot."""
    work = tmp_path / "work"
    work.mkdir()
    script = 'echo "$FOO $(id -u):$(id -g) $PWD $(cat /proc/sys/kernel/hostname)"; [ $$ != 1 ] && echo own-pid'
    spec = _spec(tmp_path / "root", script, chroot=False, binds=[], private_network=False, work_dir=str(work))
    spec["root"] = ""
    code, out, status = _run(tmp_path, spec)
    assert (code, status) == (0, ""), out
    assert out.splitlines() == [f"bar {os.getuid()}:{os.getgid()} {work} {socket.gethostname()}", "own-pid"]


@pytest.mark.parametrize("chroot", [True, False])
def test_the_builder_inherits_no_descriptor_but_its_standard_three(tmp_path: Path, chroot: bool) -> None:
    """`closeExtraFDs` (`unix/build/derivation-builder.cc:975`): a descriptor the helper got stays out.

    Without the chroot a leftover process that holds a copy of the terminal keeps the build's log open.
    """
    extra = os.open("/dev/null", os.O_RDONLY)
    try:
        script = f"[ -e /proc/self/fd/{extra} ] && echo leaked || echo closed"
        over: dict[str, object] = {}
        if not chroot:
            work = tmp_path / "work"
            work.mkdir()
            over = {"chroot": False, "binds": [], "private_network": False, "work_dir": str(work)}
        spec = _spec(tmp_path / "root", script, **over)
        code, out, status = _run(tmp_path, spec, (extra,))
    finally:
        os.close(extra)
    assert (code, status) == (0, ""), out
    assert out.strip() == "closed"


def test_the_builders_exit_code_reaches_the_caller(tmp_path: Path) -> None:
    assert _run(tmp_path, _spec(tmp_path / "root", "exit 3"))[:2] == (3, "")


def test_a_missing_input_is_a_setup_error_not_a_build_failure(tmp_path: Path) -> None:
    spec = _spec(tmp_path / "root", "true")
    spec["binds"].append(("/nix/store/missing", str(tmp_path / "missing"), False))
    code, _out, status = _run(tmp_path, spec)
    assert code == 1
    # `doBind` (`linux-derivation-builder.cc:360`): Nix's own text for a bind source it cannot open.
    assert status == f'getting attributes of path "{tmp_path / "missing"}": No such file or directory'


def test_the_network_is_private_unless_fixed_output(tmp_path: Path) -> None:
    private = _run(tmp_path, _spec(tmp_path / "a", "cat /proc/net/dev"))[1]
    shared = _run(tmp_path, _spec(tmp_path / "b", "cat /proc/net/dev", private_network=False))[1]
    assert [line.split(":")[0].strip() for line in private.splitlines()[2:]] == ["lo"]
    assert private != shared


_TRY_MODES = """
import errno, os
def attempt(call, *args):
    try:
        call(*args)
        print("ok")
    except OSError as e:
        print(errno.errorcode[e.errno])
open("f", "w").close()
fd = os.open("f", os.O_RDONLY)
for mode in (0o4755, 0o2755, 0o755):
    attempt(os.chmod, "f", mode)
    attempt(os.fchmod, fd, mode)
attempt(os.listxattr, "f")
"""


def _try_modes(tmp_path: Path, root: str, **over: object) -> list[str]:
    spec = _spec(tmp_path / root, "", builder=sys.executable, args=["-I", "-c", _TRY_MODES], **over)
    code, out, status = _run(tmp_path, spec)
    assert (code, status) == (0, ""), out
    return out.split()


def test_the_filter_refuses_setuid_setgid_and_xattrs(tmp_path: Path) -> None:
    """`setupSeccomp` (`linux-derivation-builder.cc:79`): EPERM for a set-id bit, ENOTSUP for an xattr."""
    refused = errno.errorcode[errno.EPERM]
    assert _try_modes(tmp_path, "a") == [refused] * 4 + ["ok", "ok", errno.errorcode[errno.ENOTSUP]]


def test_filter_syscalls_false_lets_them_through(tmp_path: Path) -> None:
    assert _try_modes(tmp_path, "a", filter_syscalls=False) == ["ok"] * 7


_CONNECT = """
import errno, socket, sys
s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
try:
    s.connect(b"\\0" + sys.argv[1].encode())
    print("ok")
except OSError as e:
    print(errno.errorcode[e.errno])
"""


# The file, not the directory: `_bind` makes the mount point before it mounts.
_WAIT_FOR = (
    'until [ -e "$1/file" ]; do sleep 0.05; done; ls "$1"; cat "$1/file"; until [ -e "$2" ]; do sleep 0.05; done'
)


def _add(control: socket.socket, source: str, target: str) -> dict[str, str | None]:
    control.sendall(json.dumps({"source": source, "target": target}).encode() + b"\n")
    reply: dict[str, str | None] = json.loads(control.makefile("rb").readline())
    return reply


def test_a_path_added_during_the_build_appears_in_the_sandbox(tmp_path: Path) -> None:
    """`addDependency` (`linux-derivation-builder.cc:959`): a bind into the namespace before `pivot_root`.

    It reaches the builder because the sandbox's store is a shared subtree (`:745`). The builder asks for a
    path once it runs, so the test waits for it to start: an add before the child binds the store over itself
    lands under that bind, and the builder never sees it (measured: 3 of 3 with a pause before the bind).
    """
    source = tmp_path / "x-added"
    source.mkdir()
    (source / "file").write_text("late\n")
    args = ["-c", f': > "$3"; {_WAIT_FOR}', "sh", "/store2/x-added", "/store2/done", "/store2/started"]
    spec = _spec(tmp_path / "root", "", args=args, store_dir="/store2")
    (tmp_path / "root/store2").mkdir()
    spec_file = tmp_path / "spec.json"
    spec_file.write_text(json.dumps(spec))
    read, write = os.pipe()
    ours, theirs = socket.socketpair()
    with (
        ours,
        subprocess.Popen(
            [sys.executable, "-m", "pynixd_store.builder.child", str(spec_file), str(write), str(theirs.fileno())],
            pass_fds=(write, theirs.fileno()),
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
        ) as proc,
    ):
        os.close(write)
        theirs.close()
        ours.settimeout(10)
        try:
            # No notification reaches the test from the sandbox but its files; 10 s bounds the wait.
            deadline = time.monotonic() + 10
            while not (tmp_path / "root/store2/started").exists():
                if time.monotonic() > deadline or proc.poll() is not None:
                    raise RuntimeError("the builder did not start")
                time.sleep(0.05)
            replies = [
                _add(ours, str(source), "/store2/x-added"),
                _add(ours, str(source), "/store2/x-added"),
                _add(ours, str(source), "/elsewhere/x-added"),
            ]
        except Exception as e:
            proc.kill()
            raise AssertionError(f"the helper said:\n{proc.communicate()[0]}") from e
        finally:
            (tmp_path / "root/store2/done").touch()
        # A builder that never sees the path would hold the block open for good.
        try:
            out, _ = proc.communicate(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
            out, _ = proc.communicate()
    assert replies == [
        {"error": None},
        {"error": "store path '/store2/x-added' already exists in the sandbox"},
        {"error": "'/elsewhere/x-added' is not a path in the store '/store2'"},
    ]
    with os.fdopen(read) as status:
        assert (proc.returncode, status.read()) == (0, ""), out
    assert out.split() == ["file", "late"]


def _landlock_abi() -> int:
    libc = ctypes.CDLL(None, use_errno=True)
    return int(libc.syscall(444, None, 0, 1))


@pytest.mark.skipif(_landlock_abi() < 6, reason="landlock ABI 6 scopes abstract sockets")
def test_a_shared_network_build_cannot_reach_an_abstract_socket_outside(tmp_path: Path) -> None:
    """`setupLandlock` (`linux-derivation-builder.cc:201`): a fixed-output build shares the network namespace."""
    name = f"pynixd-test-{os.getpid()}"
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as listener:
        listener.bind(b"\0" + name.encode())
        listener.listen()
        outside = subprocess.run(
            [sys.executable, "-I", "-c", _CONNECT, name], capture_output=True, text=True, check=True
        )
        args = ["-I", "-c", _CONNECT, name]
        spec = _spec(tmp_path / "root", "", builder=sys.executable, args=args, private_network=False)
        code, out, status = _run(tmp_path, spec)
    assert outside.stdout.split() == ["ok"]
    assert (code, status, out.split()) == (0, "", [errno.errorcode[errno.EPERM]])


class _Zygote:
    """Takes the request to kill a user's processes, and kills nothing."""

    def __init__(self) -> None:
        self.asked: list[int] = []

    async def kill_user(self, uid: int) -> bool:
        self.asked.append(uid)
        return True


async def test_root_s_processes_are_never_ended_for_a_build() -> None:
    """Nix asserts it (`killUser`, `processes.cc:179`): as root, `kill(-1)` ends every process of the machine."""
    zygote: Any = _Zygote()
    await local._end_processes(users.BuildUser(30001, 30000, -1), zygote)
    with pytest.raises(users.BuildUserError, match="uid 0"):
        await local._end_processes(users.BuildUser(0, 30000, -1), zygote)
    assert zygote.asked == [30001]


@pytest.mark.parametrize(
    ("chroot", "uid", "kills"),
    [(False, 30001, True), (False, 0, False), (True, 0, True)],
    ids=["build-user", "root", "root-of-the-sandbox"],
)
def test_the_helper_ends_no_process_of_root(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, *, chroot: bool, uid: int, kills: bool
) -> None:
    """A `uid-range` build is uid 0 in its own user namespace, which is the build user outside of it."""
    asked: list[int] = []
    monkeypatch.setattr(child, "kill_user", lambda uid, *, wait: asked.append(uid))
    spec = _spec(tmp_path / "root", "true", chroot=chroot, darwin=None)
    if kills:
        child._kill_sandbox(spec, uid)
    else:
        with pytest.raises(SetupError, match="uid 0"):
            child._kill_sandbox(spec, uid)
    assert asked == ([uid] if kills else [])
