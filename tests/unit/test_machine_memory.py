"""Whoever asks about the memory of a machine's other work chooses no amount, no value, and not that it swaps."""

from __future__ import annotations

import contextlib
import mmap
import signal
import socket
import subprocess
import sys
import time
from typing import TYPE_CHECKING

import anyio
import pytest
from pydantic import ValidationError
from structlog.testing import capture_logs

from pynixd.config import PressureSettings
from pynixd_store.builder import cgroup, machine_memory, memory_floor
from pynixd_store.builder.machine_memory import WORKS, Request, Server
from pynixd_store.builder.memory_floor import AFTER_SECONDS, Cache

if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path

MIB = 1024 * 1024
FLOOR = 300 * MIB


@pytest.fixture
def reclaim(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """The ``memory.reclaim`` of a cgroup on a machine with 100 MiB free, 200 below the floor."""
    (tmp_path / "memory.stat").write_text("workingset_refault_file 0\n")
    path = tmp_path / "memory.reclaim"
    path.write_text("")
    _free(tmp_path, monkeypatch, 100)
    return path


def _free(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, mib: int) -> None:
    meminfo = tmp_path / "meminfo"
    meminfo.write_text(f"MemTotal: 4194304 kB\nMemFree: {mib * 1024} kB\nMemAvailable: 2097152 kB\n")
    monkeypatch.setattr(machine_memory, "MEMINFO", meminfo)
    monkeypatch.setattr(memory_floor, "MEMINFO", meminfo)


@pytest.fixture
def server(tmp_path: Path, reclaim: Path) -> Iterator[Server]:
    with contextlib.closing(Server(tmp_path / "sock", Cache(reclaim), FLOOR, None)) as server:
        yield server


def test_a_request_frees_what_the_machine_lacks(tmp_path: Path, reclaim: Path, server: Server) -> None:
    Request(tmp_path / "sock").free(1)
    server.step()
    assert reclaim.read_text() == f"{200 * MIB} swappiness=0"


def test_what_a_request_says_changes_nothing(tmp_path: Path, reclaim: Path, server: Server) -> None:
    with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as other:
        other.sendto(b"short 99999999999 swappiness=200", str(tmp_path / "sock"))
    server.step()
    assert reclaim.read_text() == ""


def test_a_machine_with_its_floor_free_loses_nothing(
    tmp_path: Path, reclaim: Path, server: Server, monkeypatch: pytest.MonkeyPatch
) -> None:
    _free(tmp_path, monkeypatch, 300)
    Request(tmp_path / "sock").free(1)
    server.step()
    assert reclaim.read_text() == ""


def test_one_step_takes_every_request_that_is_there(tmp_path: Path, server: Server) -> None:
    """A builder that asks without end gets no more than one that asks once, and never waits."""
    request = Request(tmp_path / "sock")
    for _ in range(10_000):
        request.free(1)
    server.step()
    with pytest.raises(BlockingIOError):
        server._socket.recv(1, socket.MSG_DONTWAIT)


def test_page_cache_that_is_read_back_is_left_alone_whoever_asks(
    tmp_path: Path, reclaim: Path, server: Server, monkeypatch: pytest.MonkeyPatch
) -> None:
    now, back, taken = 1000.0, 0, 0
    monkeypatch.setattr(time, "monotonic", lambda: now)
    for _ in range(600):
        reclaim.write_text("")
        Request(tmp_path / "sock").free(1)
        server.step()
        if reclaim.read_text():
            taken += 1
            back += 200 * MIB // mmap.PAGESIZE
            (tmp_path / "memory.stat").write_text(f"workingset_refault_file {back}\n")
        now += 0.1
    assert taken < 20


def test_nobody_there_is_said_once_and_ends(tmp_path: Path, reclaim: Path) -> None:
    request = Request(tmp_path / "sock")
    with capture_logs() as logs:
        request.free(1)
        request.free(1)
        with contextlib.closing(Server(tmp_path / "sock", Cache(reclaim), FLOOR, None)):
            request.free(1)
            request.free(1)
        request.free(1)
        # The next one makes the socket anew.
        with contextlib.closing(Server(tmp_path / "sock", Cache(reclaim), FLOOR, None)) as again:
            request.free(1)
            again.step()
    assert [log["event"] for log in logs] == ["machine_memory_unheard", "machine_memory_heard"] * 2


def test_the_command_ends_at_once_when_told_to(tmp_path: Path, reclaim: Path) -> None:
    command = [sys.executable, "-m", "pynixd", "machine-memory", "--floor-mb", "0"]
    with subprocess.Popen(
        [*command, "--socket", tmp_path / "sock", "--reclaim", reclaim],
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    ) as process:
        if process.stdout is None:
            raise RuntimeError("no pipe")
        said = next((line for line in process.stdout if "machine_memory_on" in line), None)
        process.send_signal(signal.SIGTERM)
        assert process.wait(10) == 0
    assert said is not None
    assert reclaim.read_text() == "0 swappiness=0"


@pytest.fixture
def swap(tmp_path: Path) -> tuple[Path, Path, Path]:
    files = tmp_path / "swappiness", tmp_path / "lru_gen", tmp_path / "saved"
    for path, text in zip(files, ("60\n", "0x0007\n", ""), strict=True):
        path.write_text(text)
    return files


def _values(swap: tuple[Path, Path, Path]) -> tuple[int, int]:
    return int(swap[0].read_text()), int(swap[1].read_text(), 0)


def _say(path: Path, what: bytes) -> None:
    with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as other:
        other.sendto(what, str(path))


def test_the_hold_ends_when_the_builder_is_silent(
    tmp_path: Path, swap: tuple[Path, Path, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    """A builder that was killed says nothing more."""
    with contextlib.closing(Server(tmp_path / "sock", None, FLOOR, swap)) as server:
        _say(tmp_path / "sock", WORKS)
        server.step()
        assert _values(swap) == (1, 0)
        server.step()  # it does not wait for a request now
        assert _values(swap) == (1, 0)
        later = time.monotonic() + AFTER_SECONDS + 1
        monkeypatch.setattr(time, "monotonic", lambda: later)
        server.step()
        assert _values(swap) == (60, 7)


def test_no_request_sets_another_value(tmp_path: Path, swap: tuple[Path, Path, Path]) -> None:
    with contextlib.closing(Server(tmp_path / "sock", None, FLOOR, swap)) as server:
        for what in (b"works 200", b"200", b"short"):
            _say(tmp_path / "sock", what)
        server.step()
        assert _values(swap) == (60, 7)


def test_a_server_that_ends_gives_the_settings_back(tmp_path: Path, swap: tuple[Path, Path, Path]) -> None:
    with contextlib.closing(Server(tmp_path / "sock", None, FLOOR, swap)) as server:
        _say(tmp_path / "sock", WORKS)
        server.step()
    assert _values(swap) == (60, 7)


def test_the_next_server_restores_what_a_killed_one_left(tmp_path: Path, swap: tuple[Path, Path, Path]) -> None:
    killed = Server(tmp_path / "sock", None, FLOOR, swap)
    _say(tmp_path / "sock", WORKS)
    killed.step()
    with contextlib.closing(Server(tmp_path / "sock", None, FLOOR, swap)) as server:
        server.step()  # and it waits for no request before
        assert _values(swap) == (60, 7)
    killed._socket.close()  # noqa: SLF001 -- `close` would write the settings


async def test_pynixd_says_that_builds_run(
    tmp_path: Path, swap: tuple[Path, Path, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    builds = tmp_path / "unit" / "builds"
    builds.mkdir(parents=True)
    (builds / "cgroup.events").write_text("populated 1\nfrozen 0\n")
    (builds.parent / "memory.stat").write_text("file_dirty 0\n")
    monkeypatch.setattr(cgroup, "builds", lambda: builds)
    with contextlib.closing(Server(tmp_path / "sock", None, FLOOR, swap)) as server:
        async with anyio.create_task_group() as tg:
            tg.start_soon(Request(tmp_path / "sock").hold_swap)
            with anyio.fail_after(5):
                await anyio.to_thread.run_sync(server.step)
            tg.cancel_scope.cancel()
        assert _values(swap) == (1, 0)


def test_the_files_are_the_other_ends() -> None:
    socket_path = "/run/sock"
    assert (
        PressureSettings.model_validate({"machine_memory_socket": socket_path, "swap_hold": {}}).swap_hold is not None
    )
    with pytest.raises(ValidationError, match="arguments of"):
        PressureSettings.model_validate({"machine_memory_socket": socket_path, "swap_hold": {"swappiness": "/x"}})
