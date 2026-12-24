"""nixidae/nixidae#2145: the first pass over a cold output reads it ahead, many files at once.

The reference scan reads one file at a time. On a cold tree that is queue depth 1: 691 s for Domicile's prepared
tree on a gp3 volume. The read-ahead here stands in a slow disk with a slow ``will_need``.
"""

from __future__ import annotations

import os
import threading
import time
from typing import TYPE_CHECKING

import pytest

from nix_daemon_protocol.derivation_output import DerivationOutput
from pynixd_store.builder import outputs, readahead
from pynixd_store.builder.refscan import scan_for_references
from pynixd_store.store_path import StorePath

if TYPE_CHECKING:
    from pathlib import Path

OUT = "/nix/store/0123456789abcdfghijklmnpqrsvwxyz-x"


class SlowDisk:
    """A ``will_need`` that takes *seconds* a file, and counts how many run at once."""

    def __init__(self, seconds: float, expect: int = 0) -> None:
        self.seconds = seconds
        self.expect = expect
        self.all_asked = threading.Event()
        self.asked: list[str] = []
        self.running = 0
        self.most = 0
        self._lock = threading.Lock()

    def __call__(self, path: str) -> None:
        with self._lock:
            self.asked.append(path)
            if len(self.asked) == self.expect:
                self.all_asked.set()
            self.running += 1
            self.most = max(self.most, self.running)
        time.sleep(self.seconds)
        with self._lock:
            self.running -= 1


def _tree(root: Path, files: int) -> set[str]:
    made = set()
    for i in range(files):
        sub = root / f"d{i % 4}"
        sub.mkdir(parents=True, exist_ok=True)
        (sub / f"f{i}").write_text(f"{i}\n")
        made.add(os.fspath(sub / f"f{i}"))
    os.symlink("d0/f0", root / "link")
    return made


def test_the_first_pass_reads_every_file_ahead_many_at_once(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    out = tmp_path / OUT.lstrip("/")
    files = _tree(out, 64)
    (tmp_path / "real").mkdir()
    disk = SlowDisk(0.02, expect=len(files))
    monkeypatch.setattr(readahead, "will_need", disk)
    monkeypatch.setattr(readahead, "in_cache", lambda _path: False)

    def slow_scan(*args: object, **kwargs: object) -> set[StorePath]:
        # The scan outlasts the read-ahead, as a scan of a cold tree does.
        disk.all_asked.wait(5)
        return scan_for_references(*args, **kwargs)  # type: ignore[arg-type]

    monkeypatch.setattr(outputs, "scan_for_references", slow_scan)
    outputs.collect_outputs(
        StorePath(f"{OUT}.drv"),
        {"out": DerivationOutput(path=OUT)},
        scratch={"out": StorePath(OUT)},
        known={"out": StorePath(OUT)},
        drv_name="x",
        chroot_root=tmp_path,
        real_store_dir=tmp_path / "real",
        store_dir="/nix/store",
        input_paths=set(),
        valid=set(),
        discard=set(),
    )
    assert set(disk.asked) == files, "every regular file, and no symlink"
    assert disk.most > 1, "reads in flight at once, not one by one"


def test_the_read_ahead_ends_with_the_pass(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A pass that ends before the read-ahead does not wait for the rest of the tree."""
    _tree(tmp_path, 2000)
    disk = SlowDisk(0.05)
    monkeypatch.setattr(readahead, "will_need", disk)
    monkeypatch.setattr(readahead, "in_cache", lambda _path: False)
    started = time.monotonic()
    with readahead.reading_ahead([tmp_path], workers=4):
        pass
    assert time.monotonic() - started < 2.0
    assert not [t for t in threading.enumerate() if t.name.startswith("readahead")]
    assert len(disk.asked) < 2000


def test_a_file_output_and_a_missing_one_are_read_ahead_or_skipped(tmp_path: Path) -> None:
    single = tmp_path / "single"
    single.write_text("x")
    assert list(readahead.regular_files(single, threading.Event())) == [os.fspath(single)]
    assert list(readahead.regular_files(tmp_path / "absent", threading.Event())) == []


def test_a_cached_tree_is_not_read_ahead(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """On a warm tree the read-ahead only competes with the scan: 46 s against 16.6 s on aws-arm-big."""
    _tree(tmp_path, 500)
    disk = SlowDisk(0.0)
    monkeypatch.setattr(readahead, "will_need", disk)
    monkeypatch.setattr(readahead, "in_cache", lambda _path: True)
    with readahead.reading_ahead([tmp_path], workers=4):
        pass
    assert disk.asked == []


@pytest.mark.parametrize(
    ("answers", "worth"),
    [
        ([True] * 64, False),
        ([True] * 60 + [False] * 4, False),
        ([True] * 56 + [False] * 8, True),
        ([False] * 64, True),
        ([None] * 64, False),
        ([], False),
    ],
    ids=["warm", "a few cold", "an eighth cold", "cold", "unknown", "empty"],
)
def test_the_sample_decides(answers: list[bool | None], worth: bool) -> None:
    assert readahead.worth_reading_ahead(answers) is worth


def test_a_file_just_written_is_in_the_cache(tmp_path: Path) -> None:
    written = tmp_path / "written"
    written.write_bytes(b"x" * 4096)
    assert readahead.in_cache(os.fspath(written)) in (True, None)
