"""The left-process probe (`tests/_conftest/process_probe.py`)."""

from __future__ import annotations

import os
import subprocess
import sys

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


def test_a_child_from_before_begin_is_not_recorded() -> None:
    with subprocess.Popen(SLEEPS) as child:
        try:
            assert process_probe.end(process_probe.begin()) == []
        finally:
            child.kill()
