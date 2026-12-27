"""The left-process probe (`tests/_conftest/process_probe.py`)."""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

import pytest

from tests._conftest import process_probe

SLEEPS = [sys.executable, "-c", "import time; time.sleep(30)"]


def test_a_child_started_since_begin_and_still_running_is_recorded() -> None:
    before = process_probe.begin()
    with subprocess.Popen(SLEEPS) as child:
        try:
            [event] = process_probe.end(before)
            assert event["pid"] == child.pid
            assert event["cmdline"].endswith("time.sleep(30)")
        finally:
            child.kill()


def test_a_child_that_exited_is_not_recorded_reaped_or_not() -> None:
    before = process_probe.begin()
    with subprocess.Popen(SLEEPS) as child:
        child.kill()
        # Wait for the exit, and leave the zombie unreaped.
        os.waitid(os.P_PID, child.pid, os.WEXITED | os.WNOWAIT)
        assert process_probe.end(before) == []
    assert process_probe.end(before) == []


def test_a_child_that_outlives_tests_on_purpose_is_not_recorded() -> None:
    before = process_probe.begin()
    with subprocess.Popen(SLEEPS) as child:
        try:
            process_probe.outlives_tests(child.pid)
            assert process_probe.end(before) == []
        finally:
            child.kill()


def _fake_child(proc: Path, pid: int, start: int, command: str, vsize: int = 4096) -> None:
    entry = proc / str(pid)
    entry.mkdir(exist_ok=True)
    # Fields 3 and 4 are the state and the parent; field 22 is the start time, 17 fields after the parent; 23 is the
    # size of its memory.
    entry.joinpath("stat").write_text(f"{pid} (x) S {os.getpid()} {' '.join(['0'] * 17)} {start} {vsize} 0\n")
    entry.joinpath("cmdline").write_bytes(command.encode())


def test_a_reused_pid_is_a_new_child(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """#1689: a pid the kernel gave again to a new child matched the old one, and the leak went unseen."""
    # Undone before teardown: the suite's own probe reads `/proc` then.
    with monkeypatch.context() as patch:
        patch.setattr(process_probe, "_PROC", tmp_path)
        patch.setattr(process_probe, "_SESSION_LIVED", set())
        _fake_child(tmp_path, 100, 5000, "session-server")
        process_probe.outlives_tests(100)
        before = process_probe.begin()
        _fake_child(tmp_path, 100, 9000, "leaked")
        assert [event["cmdline"] for event in process_probe.end(before)] == ["leaked"]


def test_a_child_whose_memory_is_gone_is_not_recorded(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The kernel frees a process's memory before it makes it a zombie: nothing of it runs in between."""
    with monkeypatch.context() as patch:
        patch.setattr(process_probe, "_PROC", tmp_path)
        _fake_child(tmp_path, 100, 5000, "", vsize=0)
        _fake_child(tmp_path, 101, 5000, "leaked")
        assert [event["pid"] for event in process_probe.end(set())] == [101]


def test_a_child_from_before_begin_is_not_recorded() -> None:
    with subprocess.Popen(SLEEPS) as child:
        try:
            assert process_probe.end(process_probe.begin()) == []
        finally:
            child.kill()
