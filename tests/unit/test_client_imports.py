"""A client command loads no module of the daemon (nixidae/nixidae#2322).

``pynixd state`` loaded all 1171 modules of the daemon, and beside a busy machine's other work it took 11 to 15 s to
start. A list of modules says so on every host; a time limit says it only on a slow one.

Each command runs in a fresh interpreter up to the dial of a socket that is not there: ``--help`` ends before the
command loads its settings.
"""

from __future__ import annotations

import subprocess
import sys

import pytest

_PROGRAM = """
import contextlib, sys
from pynixd.__main__ import main
with contextlib.suppress(SystemExit):
    main()
print(*sorted(sys.modules))
"""

SHARED = {
    "pynixd",
    "pynixd.__main__",
    "pynixd._lazy",
    "pynixd.cli",
    "pynixd.cli.base",
    "pynixd.config",
    "pynixd.connection",
    "pynixd.constants",
    "pynixd.exceptions",
    "pynixd.experiments",
    "pynixd.handshake",
    "pynixd.metrics",
    "pynixd.nix_config",
    "pynixd.plugins",
    "pynixd.protocol",
    "pynixd.serde",
    "pynixd.serde.auth",
    "pynixd.serde.context",
    "pynixd.serde.protocol",
    "pynixd.state_models",
    "pynixd.store_mode",
    "pynixd.tracing",
    "pynixd.trusted_file",
    "pynixd.unix_socket",
    "pynixd.unknown_settings",
    "pynixd.wire",
}
"""What every client command loads of pynixd, beside the operations in ``pynixd.daemon_extensions``."""

COMMANDS = {
    ("state",): {"pynixd.cli.state", "pynixd.cli.render"},
    ("gc",): {"pynixd.cli.gc"},
    ("roots",): {"pynixd.cli.roots"},
    ("sign-build-trace",): {"pynixd.cli.sign_build_trace"},
    ("gha-cache", "wait"): {"pynixd.cli.gha_cache"},
}

DAEMON_ONLY = {
    "aiohttp",
    "aiosqlite",
    "asyncssh",
    "botocore",
    "grpclib",
    "kr8s",
    "psycopg",
    "pynixd_store.engine",
    "pynixd_store.local_store_db",
    "sqlite3",
    "uvloop",
}


def _loaded(*command: str) -> set[str]:
    done = subprocess.run(
        [sys.executable, "-c", _PROGRAM, *command, "--socket", "/absent"],
        capture_output=True,
        text=True,
        check=True,
    )
    return set(done.stdout.split())


@pytest.mark.parametrize("command", COMMANDS, ids=" ".join)
def test_a_client_command_loads_no_module_of_the_daemon(command: tuple[str, ...]) -> None:
    loaded = _loaded(*command)
    mine = {name for name in loaded if name.split(".")[0] == "pynixd" and "daemon_extensions" not in name}
    assert mine == SHARED | COMMANDS[command]
    assert not loaded & DAEMON_ONLY


def test_the_package_gives_the_server_on_the_first_read() -> None:
    program = "import sys, pynixd; assert 'pynixd.instance' not in sys.modules; print(pynixd.Server.__module__)"
    done = subprocess.run([sys.executable, "-c", program], capture_output=True, text=True, check=True)
    assert done.stdout.strip() == "pynixd.instance"
