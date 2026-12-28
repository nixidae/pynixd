"""The controller's end of a runner on nixkube's NRI store route (`pynixd.provisioning.runner_wait.wait_launched`).

The runner's `/bin/launcher` (pynixd/launcher) waits for `ready`, opens the FIFO `log` for writing, runs the
builder on it, and writes `exit` before it closes the log. A thread plays it here; the launcher's own side is its
`passthru.tests.contract`, and nixkube's UML buildpods phase runs both on a node.
"""

from __future__ import annotations

import json
import os
import threading
import time
from pathlib import Path
from typing import TYPE_CHECKING

import anyio
import pytest

from pynixd.provisioning import runner_wait
from pynixd_store.builder.runner import ETC_NAME, EXIT_NAME, LAUNCH_EXIT, LAUNCH_LOG, LAUNCH_READY

if TYPE_CHECKING:
    from collections.abc import Callable

SPEC = {"sandbox_uid": 1000, "sandbox_gid": 30000, "private_network": True}


def _launcher(launch: Path, pieces: list[bytes], status: int | None, *, late: float = 0.3) -> threading.Thread:
    def run() -> None:
        while not (launch / LAUNCH_READY).exists():
            time.sleep(0.01)
        # Late, as a container the kubelet creates after the hook: the reader must not see an end before it.
        time.sleep(late)
        with (launch / LAUNCH_LOG).open("wb", buffering=0) as log:
            for piece in pieces:
                log.write(piece)
                time.sleep(0.01)
            if status is not None:
                (launch / f"{LAUNCH_EXIT}.partial").write_text(f"{status}\n")
                (launch / f"{LAUNCH_EXIT}.partial").rename(launch / LAUNCH_EXIT)

    thread = threading.Thread(target=run, daemon=True)
    thread.start()
    return thread


async def _wait(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, pieces: list[bytes], status: int | None) -> bytes:
    hosts = tmp_path / "hosts"
    hosts.write_text("127.0.0.1 localhost\n")
    monkeypatch.setattr(runner_wait, "POD_HOSTS", str(hosts))
    top, launch, ready = tmp_path / "top", tmp_path / "top/launch", tmp_path / "runner-ready"
    top.mkdir()
    spec = tmp_path / "spec.json"
    spec.write_text(json.dumps(SPEC))
    read, write = os.pipe()
    thread = _launcher(launch, pieces, status)
    try:
        with anyio.fail_after(10):
            await runner_wait.wait_launched(top, spec, ready, launch, write)
    finally:
        thread.join(5)
        os.close(write)
    assert ready.exists(), "the controller's postStart hook waits for this file"
    assert (top / ETC_NAME / "passwd").is_file()
    with os.fdopen(read, "rb") as out:
        return out.read()


@pytest.mark.anyio
async def test_the_log_and_the_status_come_through_the_launch_directory(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    out = await _wait(tmp_path, monkeypatch, [b"one\n", b"two ", b"three\n"], 7)

    assert out == b"one\ntwo three\n"
    assert (tmp_path / "top" / EXIT_NAME).read_text() == "7"


@pytest.mark.anyio
async def test_a_launcher_that_ends_without_a_status_is_a_setup_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with pytest.raises(runner_wait.SetupError, match="without the builder's exit status"):
        await _wait(tmp_path, monkeypatch, [b"partial\n"], None)
    assert not (tmp_path / "top" / EXIT_NAME).exists()


def _link(path: Path) -> None:
    target = path.with_name("target")
    target.write_text("7")
    path.symlink_to(target)


@pytest.mark.parametrize(
    "make",
    [
        pytest.param(_link, id="link"),
        pytest.param(os.mkfifo, id="fifo"),
        pytest.param(Path.mkdir, id="directory"),
        pytest.param(lambda path: path.write_text("marker"), id="text"),
        pytest.param(lambda path: path.write_text("256"), id="too-large"),
        pytest.param(lambda path: path.write_text("7" * 100_000), id="long"),
        pytest.param(lambda path: path.write_text(""), id="empty"),
    ],
)
def test_only_a_short_number_in_a_plain_file_is_a_status(tmp_path: Path, make: Callable[[Path], object]) -> None:
    """The builder can write the directory that holds its exit file (nixidae/security#103)."""
    make(tmp_path / LAUNCH_EXIT)
    with pytest.raises(runner_wait.SetupError) as refused:
        runner_wait.read_status(tmp_path / LAUNCH_EXIT)
    assert "marker" not in str(refused.value)


@pytest.mark.parametrize("status", [0, 7, 255])
def test_a_status_is_read(tmp_path: Path, status: int) -> None:
    (tmp_path / LAUNCH_EXIT).write_text(f"{status}\n")
    assert runner_wait.read_status(tmp_path / LAUNCH_EXIT) == status
