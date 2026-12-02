"""The sandbox container's runner, `sibling run`, as the container's pid 1 (nixidae/nixidae#1830)."""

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

#: Runs `sibling run DIR` as pid 1 of a new pid namespace, and prints that process's pid as the caller sees it.
_AS_PID_1 = """
import os, sys
uid = os.getuid()
os.unshare(os.CLONE_NEWUSER | os.CLONE_NEWPID)
open("/proc/self/uid_map", "w").write(f"{uid} {uid} 1")
pid = os.fork()
if pid == 0:
    os.execv(sys.executable, [sys.executable, "-m", "pynixd_store.builder.sibling", "run", sys.argv[1]])
print(pid, flush=True)
os._exit(os.waitstatus_to_exitcode(os.waitpid(pid, 0)[1]))
"""


def test_the_runner_as_pid_1_ends_on_sigterm(tmp_path: Path) -> None:
    """The kernel gives a pid 1 no default action for SIGTERM. A runner that ignored it held each finished build
    pod in Terminating until the kubelet's kill, and the pod's CPU request with it: on sg1, 190 pods at once."""
    with subprocess.Popen(
        [sys.executable, "-c", _AS_PID_1, str(tmp_path)], stdout=subprocess.PIPE, text=True
    ) as launcher:
        assert launcher.stdout is not None
        runner = int(launcher.stdout.readline())
        try:
            deadline = time.monotonic() + 30
            # The socket file is the runner's only sign that it is serving.
            while not (tmp_path / SOCKET_NAME).exists():
                assert time.monotonic() < deadline, "the runner never listened"
                time.sleep(0.05)
            os.kill(runner, signal.SIGTERM)
            assert launcher.wait(timeout=5) == 128 + signal.SIGTERM
        finally:
            with contextlib.suppress(ProcessLookupError):
                os.kill(runner, signal.SIGKILL)
            launcher.kill()
