"""auto-optimise-store over a fresh output hashes its files in batches, natively off the GIL (nixidae/nixidae#2153).

``pynixd_native.link_names`` must name every file as :func:`optimise.link_name` does, and the pass must give the
serial pass's result with either backend: the same ``.links`` entries in the same order, the same files linked and
the same bytes freed.
"""

from __future__ import annotations

import os
import shutil
from typing import TYPE_CHECKING

import pytest

from pynixd_store import native, optimise
from tests._conftest.rust import BACKENDS, NEEDS_RUST

if TYPE_CHECKING:
    from pathlib import Path


def _output(root: Path) -> None:
    """Duplicates in one directory and across directories, symlinks, an executable, and awkward sizes and names."""
    (root / "bin").mkdir(parents=True)
    (root / "share" / "doc").mkdir(parents=True)
    for index in range(40):
        (root / "share" / f"same-{index}").write_bytes(b"shared content\n")
        (root / "share" / "doc" / f"own-{index}").write_bytes(f"file {index}\n".encode())
    for size in (0, 1, 7, 8, 9, 65535, 65536, 65537, 200_000):
        (root / "share" / f"size-{size}").write_bytes(bytes(range(256)) * (size // 256) + b"x" * (size % 256))
    (root / "bin" / "tool").write_bytes(b"#!/bin/sh\n")
    (root / "bin" / "tool").chmod(0o555)
    (root / "share" / "doc" / "copy").write_bytes(b"shared content\n")
    (root / "share" / "link").symlink_to("same-0")
    (root / "share" / "long-link").symlink_to("t" * 13)
    os.symlink(b"target-\xff", os.fsencode(root / "share") + b"/name-\xfe")
    for directory, _dirs, files in os.walk(root, topdown=False):
        for name in files:
            path = os.path.join(directory, name)
            if not os.path.islink(path):
                os.chmod(path, os.lstat(path).st_mode & 0o555)
        os.chmod(directory, 0o555)


def _store(tmp_path: Path, name: str, source: Path) -> tuple[Path, Path, Path]:
    store_dir = tmp_path / name
    links_dir = store_dir / ".links"
    links_dir.mkdir(parents=True)
    out = store_dir / "aaa-out"
    shutil.copytree(source, out, symlinks=True)
    return store_dir, links_dir, out


def _same_inode_groups(out: Path) -> set[frozenset[str]]:
    by_inode: dict[int, set[str]] = {}
    for directory, _dirs, files in os.walk(out):
        for name in files:
            path = os.path.join(directory, name)
            by_inode.setdefault(os.lstat(path).st_ino, set()).add(os.path.relpath(path, out))
    return {frozenset(group) for group in by_inode.values()}


def _files(root: Path) -> list[Path]:
    return sorted(path for path in root.rglob("*") if path.is_symlink() or path.is_file())


@pytest.fixture
def source(tmp_path: Path) -> Path:
    root = tmp_path / "source"
    _output(root)
    return root


@pytest.fixture(params=BACKENDS)
def backend(request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch) -> str:
    if request.param == "python":
        monkeypatch.setattr(native, "module", None)
    return str(request.param)


@NEEDS_RUST
def test_the_native_backend_is_built() -> None:
    """The package carries the extension; a build that lost it would pass every other test on the fallback."""
    assert native.backend() == "native"


@pytest.mark.parametrize("threads", [1, 3, 32])
def test_native_names_are_link_name_s(source: Path, threads: int) -> None:
    paths = _files(source)

    assert optimise.link_names(paths, threads) == [optimise.link_name(path) for path in paths]


def test_a_missing_file_raises_as_link_name_does(tmp_path: Path, backend: str) -> None:
    present = tmp_path / "present"
    present.write_bytes(b"x")

    with pytest.raises(FileNotFoundError):
        optimise.link_names([present, tmp_path / "absent"], 4)
    assert native.backend() == backend


def test_a_fifo_is_refused(tmp_path: Path, backend: str) -> None:
    fifo = tmp_path / "fifo"
    os.mkfifo(fifo)

    with pytest.raises(ValueError, match="unsupported type"):
        optimise.link_names([fifo], 1)
    assert native.backend() == backend


@pytest.mark.parametrize("batch", [1, 7, 4096])
def test_the_pass_matches_the_serial_pass(
    tmp_path: Path, source: Path, backend: str, batch: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(optimise, "_BATCH", batch)
    serial_store, serial_links, serial_out = _store(tmp_path, "serial", source)
    serial = optimise.OptimiseStats()
    optimise.optimise_path(serial_out, set(), real_store_dir=serial_store, links_dir=serial_links, stats=serial)

    store_dir, links_dir, out = _store(tmp_path, "batched", source)
    batched = optimise.OptimiseStats()
    optimise.optimise_tree(out, real_store_dir=store_dir, links_dir=links_dir, stats=batched, threads=4)

    assert [name for _ino, name in batched.created] == [name for _ino, name in serial.created]
    assert (batched.files_linked, batched.bytes_freed) == (serial.files_linked, serial.bytes_freed)
    assert batched.files_linked == 40
    assert _same_inode_groups(out) == _same_inode_groups(serial_out)
    assert sorted(os.listdir(links_dir)) == sorted(os.listdir(serial_links))
    assert native.backend() == backend


def test_a_writable_file_is_left_alone(tmp_path: Path, backend: str) -> None:
    store_dir = tmp_path / "store"
    links_dir = store_dir / ".links"
    links_dir.mkdir(parents=True)
    out = store_dir / "aaa-out"
    out.mkdir()
    (out / "a").write_bytes(b"x")
    (out / "a").chmod(0o444)
    (out / "cache").write_bytes(b"x")
    stats = optimise.OptimiseStats()

    optimise.optimise_tree(out, real_store_dir=store_dir, links_dir=links_dir, stats=stats, threads=2)

    assert stats.files_linked == 0
    assert (out / "cache").stat().st_nlink == 1
    assert native.backend() == backend
