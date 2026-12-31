"""The firewall rule of a rented machine: only root reaches the metadata service (``docs/design/cache-in-a-bucket.md``)."""

from __future__ import annotations

import json
import os
import subprocess
import sys

import pytest

from pynixd.provisioning.ec2 import CLOSE_METADATA

pytestmark = pytest.mark.skipif(os.geteuid() != 0, reason="root makes the network namespace and the rule")

ASK = """
import json, os, socket, subprocess, sys

# No build user: when a build of another worker ends, its daemon kills every process of that build's user.
NOT_ROOT = 40001
subprocess.run(["ip", "link", "set", "lo", "up"], check=True)
subprocess.run(["ip", "address", "add", "169.254.169.254/32", "dev", "lo"], check=True)
subprocess.run(["ip", "address", "add", "169.254.169.253/32", "dev", "lo"], check=True)
servers = [socket.create_server((address, 80)) for address in ("169.254.169.254", "169.254.169.253")]


def reaches(address, uid):
    if (pid := os.fork()) == 0:
        os.setuid(uid)
        try:
            socket.create_connection((address, 80), timeout=5).close()
        except OSError:
            os._exit(1)
        os._exit(0)
    return os.waitstatus_to_exitcode(os.waitpid(pid, 0)[1]) == 0


def look():
    return {
        "root": reaches("169.254.169.254", 0),
        "build": reaches("169.254.169.254", NOT_ROOT),
        "build, another address": reaches("169.254.169.253", NOT_ROOT),
    }


before = look()
subprocess.run(["nft", "-f", "-"], input=sys.argv[1], text=True, check=True)
print(json.dumps([before, look()]))
"""


def test_only_root_reaches_the_metadata_service() -> None:
    """In a network namespace with a server on the address, before the rule and after it."""
    done = subprocess.run(
        ["unshare", "--net", sys.executable, "-c", ASK, CLOSE_METADATA], capture_output=True, text=True, check=False
    )
    assert done.returncode == 0, done.stderr
    before, after = json.loads(done.stdout)
    assert before == {"root": True, "build": True, "build, another address": True}
    assert after == {"root": True, "build": False, "build, another address": True}
