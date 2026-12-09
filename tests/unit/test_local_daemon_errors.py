"""What `ManagedDaemon.start` says when the reference daemon does not come up.

These tests spawn a shell script in place of `nix`, so they need no Nix, no
store and no socket. The script is the whole fixture: it writes a line and
exits, which is what a daemon that cannot start does.
"""

from __future__ import annotations

import sys
from typing import TYPE_CHECKING

import pytest

from pynixd.store.no_daemon import NoDaemonStore
from pynixd_store.background import Background
from tests._conftest.managed_daemon import ManagedDaemon
from tests.conftest import make_test_spec

if TYPE_CHECKING:
    from pathlib import Path

# The line the fake daemon writes. Distinctive, so a test that finds it in the
# error message has really carried it through and not matched a common word.
_DISTINCTIVE = "FATAL: refusing to start, for a reason only the daemon knows"


def _fake_nix(tmp_path: Path, *, exit_code: int) -> Path:
    """A program that writes to stderr and exits, in place of `nix daemon`.

    The sleep matters. `ManagedDaemon._stream_output` reads the output in a separate
    task, and `start` notices the exit on a poll. Without the
    pause the process could be reaped before its line is read, and the test
    would pass or fail on timing rather than on behaviour.
    """
    script = tmp_path / "fake-nix"
    script.write_text(f"#!/bin/sh\necho '{_DISTINCTIVE}' >&2\nsleep 0.3\nexit {exit_code}\n")
    script.chmod(0o755)
    return script


@pytest.mark.skipif(sys.platform == "win32", reason="the fake daemon is a shell script")
async def test_a_daemon_that_dies_reports_what_the_daemon_said(tmp_path: Path) -> None:
    """The error names the daemon's own output, and not the reader's failure.

    Every error path of `start` used to call `proc.stderr.read()`
    to build this message. `ManagedDaemon._stream_output` already holds a `readline()`
    on that stream, so the read raised `RuntimeError: read() called while
    another coroutine is already waiting for incoming data`, and that is the
    only thing a failed start-up could report. The real cause was never
    printed. This test is what keeps the real cause printed.
    """
    host = NoDaemonStore(
        make_test_spec(
            store_id="fake-daemon",
            store_path=tmp_path / "store",
            nix_bin=str(_fake_nix(tmp_path, exit_code=3)),
            postgres=None,
        ),
    )
    background = Background("fake daemon")
    daemon = ManagedDaemon(host, tmp_path / "daemon.sock", background)

    async with background.running():
        try:
            with pytest.raises(RuntimeError) as raised:
                await daemon.start()
        finally:
            await daemon.stop()

    message = str(raised.value)
    assert _DISTINCTIVE in message, f"the daemon's own output is missing from:\n{message}"
    assert "already waiting for incoming data" not in message, (
        f"the error is the reader's failure and not the daemon's:\n{message}"
    )
    assert "code 3" in message, f"the exit code is missing from:\n{message}"
