"""What pynixd reads from a share that a build's guest writes (`pynixd_store/builder/guest_file.py`)."""

from __future__ import annotations

import json
import os
import socket
from typing import TYPE_CHECKING

import pytest

from pynixd_store.builder import darwin_vm, guest_file
from pynixd_store.builder.guest_file import read_guest_file, read_guest_usage
from pynixd_store.builder.usage import BuildUsage, UsageSample, UsageSource, write_usage

if TYPE_CHECKING:
    from pathlib import Path

USAGE = {"source": "cgroup", "cpu_user_us": 1, "cpu_system_us": 2, "peak_memory_bytes": 3}
USAGE |= {"io_read_bytes": 4, "io_write_bytes": 5}


def test_only_a_regular_file_is_read(tmp_path: Path) -> None:
    secret = tmp_path / "secret"
    secret.write_text("x")
    link, fifo, listening = tmp_path / "link", tmp_path / "fifo", tmp_path / "socket"
    link.symlink_to(secret)
    os.mkfifo(fifo)
    with socket.socket(socket.AF_UNIX) as sock:
        sock.bind(str(listening))
        for other in (link, fifo, listening, tmp_path, tmp_path / "missing"):
            assert read_guest_file(other) is None
    assert read_guest_file(secret) == b"x"


def test_a_long_file_is_read_in_part(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(guest_file, "MAX_BYTES", 4)
    (tmp_path / "long").write_bytes(b"123456")
    assert read_guest_file(tmp_path / "long") == b"1234"


def test_a_helpers_usage_reads_back(tmp_path: Path) -> None:
    usage = BuildUsage(UsageSource.CGROUP, 1, 2, 3, 4, 5, 6, samples=(UsageSample(1, 2, 3, 4, 5),), oom_kills=1)
    write_usage(tmp_path / "usage.json", usage)
    assert read_guest_usage(tmp_path / "usage.json") == usage


@pytest.mark.parametrize(
    "record",
    [
        [],
        {},
        {"source": "cgroup"},
        USAGE | {"source": "guess"},
        USAGE | {"cpu_user_us": "1"},
        USAGE | {"cpu_user_us": 1.5},
        USAGE | {"cpu_user_us": -1},
        USAGE | {"peak_memory_bytes": 2**64},
        USAGE | {"samples": 1},
        USAGE | {"samples": [1]},
        USAGE | {"samples": [{"at_ms": 1}]},
        USAGE | {"samples": [{"other": 1}]},
    ],
)
def test_a_usage_that_no_helper_writes_is_none(tmp_path: Path, record: object) -> None:
    (tmp_path / "usage.json").write_text(json.dumps(record))
    assert read_guest_usage(tmp_path / "usage.json") is None


def test_a_guest_cannot_claim_the_hosts_figures(tmp_path: Path) -> None:
    (tmp_path / "usage.json").write_text(json.dumps(USAGE | {"host_cpu_user_us": 9, "host_source": "cgroup"}))
    usage = read_guest_usage(tmp_path / "usage.json")
    assert usage is not None
    assert usage.host_cpu_user_us is None
    assert usage.host_source is None


def test_a_darwin_guest_moves_only_its_own_outputs_into_the_store(tmp_path: Path) -> None:
    store, outputs = tmp_path / "store", tmp_path / "out"
    store.mkdir()
    outputs.mkdir()
    (store / "aaaa-other").write_text("another build's")
    (outputs / "aaaa-other").write_text("replaced")
    (outputs / "bbbb-mine").write_text("built")
    darwin_vm._move_outputs(outputs, store, ["/nix/store/bbbb-mine", "/nix/store/cccc-missing"])
    assert (store / "aaaa-other").read_text() == "another build's"
    assert (store / "bbbb-mine").read_text() == "built"
    assert sorted(p.name for p in store.iterdir()) == ["aaaa-other", "bbbb-mine"]


def test_a_darwin_launchers_report_follows_no_link(tmp_path: Path) -> None:
    (tmp_path / "vm-exit").symlink_to(tmp_path / "elsewhere")
    darwin_vm._report(tmp_path, "gone")
    assert not (tmp_path / "elsewhere").exists()
    (tmp_path / "vm-exit").unlink()
    darwin_vm._report(tmp_path, "gone")
    darwin_vm._report(tmp_path, "again")
    assert (tmp_path / "vm-exit").read_text() == "init gone\n"
