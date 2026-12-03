"""A build pod's two containers as their pid 1, which the kernel gives no default action for SIGTERM.

A container that ignored SIGTERM held each build pod in Terminating until the kubelet's kill, and the pod's CPU
request with it: on sg1, 190 pods at once (nixidae/nixidae#1830).
"""

from __future__ import annotations

import contextlib
import os
import signal
import subprocess
import sys
import time
from pathlib import Path

import pytest

from pynixd_store.builder.sibling import SOCKET_NAME

pytestmark = pytest.mark.skipif(sys.platform != "linux", reason="pid namespaces are Linux's")

#: Runs `python ARGS...` as pid 1 of a new pid namespace, and prints that process's pid as the caller sees it.
_AS_PID_1 = """
import os, sys
uid = os.getuid()
os.unshare(os.CLONE_NEWUSER | os.CLONE_NEWPID)
open("/proc/self/uid_map", "w").write(f"{uid} {uid} 1")
pid = os.fork()
if pid == 0:
    os.execv(sys.executable, [sys.executable, *sys.argv[1:]])
print(pid, flush=True)
os._exit(os.waitstatus_to_exitcode(os.waitpid(pid, 0)[1]))
"""

#: `build-one` with a build that never ends.
_BUILD_ONE = """
import argparse, sys
import anyio
from pynixd import pod_build

async def forever(*_args):
    print("building", flush=True)
    await anyio.sleep_forever()

pod_build.build_one = forever
pod_build.build_one_main(argparse.Namespace(job=sys.argv[1], result=sys.argv[1] + "/result"))
"""


def _terminated(args: list[str], *, ready: str | None = None, ready_file: Path | None = None) -> int:
    """Start `python ARGS` as pid 1, wait until it is ready, send it SIGTERM, and return its exit code."""
    with subprocess.Popen([sys.executable, "-c", _AS_PID_1, *args], stdout=subprocess.PIPE, text=True) as launcher:
        assert launcher.stdout is not None
        pid = int(launcher.stdout.readline())
        try:
            deadline = time.monotonic() + 30
            if ready is not None:
                assert launcher.stdout.readline().strip() == ready
            while ready_file is not None and not ready_file.exists():
                assert time.monotonic() < deadline, f"{ready_file} never appeared"
                time.sleep(0.05)
            os.kill(pid, signal.SIGTERM)
            return launcher.wait(timeout=5)
        finally:
            with contextlib.suppress(ProcessLookupError):
                os.kill(pid, signal.SIGKILL)
            launcher.kill()


def test_the_sibling_runner_ends_on_sigterm_with_0(tmp_path: Path) -> None:
    """Central deletes each build pod after its result: 143 here made every successful build pod `Failed`."""
    # The socket file is the runner's only sign that it is serving.
    args = ["-m", "pynixd_store.builder.sibling", "run", str(tmp_path)]
    assert _terminated(args, ready_file=tmp_path / SOCKET_NAME) == 0


def test_build_one_ends_on_sigterm(tmp_path: Path) -> None:
    """Central deletes the pod of a build that its client gave up."""
    assert _terminated(["-c", _BUILD_ONE, str(tmp_path)], ready="building") == 128 + signal.SIGTERM
