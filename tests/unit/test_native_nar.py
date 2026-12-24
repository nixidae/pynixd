"""``pynixd_native``'s reference scan and NAR hash read the stream ``nar_fs.dump_path`` writes (nixidae/nixidae#2153).

The native scan reads each file on its own thread, then stitches the framing between files to the ends of the files
beside it: names and symlink targets are framing. These tests compare it with the Python scanner over every window
of the stream.
"""

from __future__ import annotations

import os
import random
from typing import TYPE_CHECKING

import pytest

from pynixd_store import native
from pynixd_store.add import _nar_hash, recursive_sync
from pynixd_store.builder.refscan import HASH_LEN, RefScanner, runs, scan_for_references
from pynixd_store.nar_fs import dump_path
from pynixd_store.store_path import StorePath
from pynixd_store.utils import NIX32_CHARS

if TYPE_CHECKING:
    from pathlib import Path

NIX32 = NIX32_CHARS.encode()


def _text(rng: random.Random, size: int) -> bytes:
    """Mostly Nix32 bytes with a break now and then, so runs of every length occur."""
    return bytes(rng.choice(NIX32) if rng.random() < 0.97 else 0x2F for _ in range(size))


def _tree(root: Path, seed: int) -> None:
    """Files of sizes on both sides of a scan's 31-byte reach and its 1 MiB read, Nix32 names, symlinks."""
    rng = random.Random(seed)
    root.mkdir()
    for directory in ("", "a" * 20, "b"):
        here = root / directory if directory else root
        here.mkdir(exist_ok=True)
        for size in (0, 1, 30, 31, 32, 61, 62, 63, 64, 100, 4096, 1024 * 1024 + 17):
            name = _text(rng, rng.randint(1, 40)).decode().replace("/", "x")
            path = here / name
            if path.exists():
                continue
            path.write_bytes(_text(rng, size))
            if rng.random() < 0.3:
                path.chmod(0o755)
        (here / f"link-{_text(rng, 33).decode().replace('/', 'x')}").symlink_to(
            _text(rng, 45).decode().replace("/", "y")
        )


def _windows(path: Path) -> set[str]:
    """Every window of :data:`HASH_LEN` Nix32 bytes in *path*'s NAR, framing included."""
    stream = b"".join(dump_path(path))
    return {text[i : i + HASH_LEN].decode() for text in runs(stream) for i in range(len(text) - HASH_LEN + 1)}


def _candidates(hashes: set[str]) -> list[StorePath]:
    return [StorePath(f"/nix/store/{h}-x") for h in hashes]


def test_the_native_module_is_built() -> None:
    assert native.backend() == "native"


@pytest.mark.parametrize("seed", range(4))
def test_the_scan_finds_what_the_python_scanner_finds(tmp_path: Path, seed: int) -> None:
    root = tmp_path / "out"
    _tree(root, seed)
    windows = sorted(_windows(root))
    rng = random.Random(seed)
    present = set(rng.sample(windows, min(len(windows), 3000)))
    absent = {"".join(rng.choice(NIX32_CHARS) for _ in range(HASH_LEN)) for _ in range(200)} - set(windows)
    candidates = _candidates(present | absent)

    scanner = RefScanner(present | absent)
    for piece in dump_path(root):
        scanner.feed(piece)

    for threads in (1, 4):
        found = scan_for_references(root, candidates, threads=threads)
        assert {c.hash_part() for c in found} == scanner.seen == present


@pytest.mark.parametrize("seed", range(2))
def test_the_nar_hash_is_python_s(tmp_path: Path, seed: int, monkeypatch: pytest.MonkeyPatch) -> None:
    root = tmp_path / "out"
    _tree(root, seed)

    fast = _nar_hash(root)
    monkeypatch.setattr(native, "module", None)

    assert fast == _nar_hash(root)


def test_a_fifo_is_refused_by_both(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    root = tmp_path / "out"
    root.mkdir()
    os.mkfifo(root / "fifo")

    for backend in ("native", "python"):
        if backend == "python":
            monkeypatch.setattr(native, "module", None)
        with pytest.raises(ValueError, match="has an unsupported type"):
            scan_for_references(root, _candidates({"0" * HASH_LEN}), threads=2)
        with pytest.raises(ValueError, match="has an unsupported type"):
            _nar_hash(root)


@pytest.mark.parametrize("backend", ["native", "python"])
def test_the_sync_reaches_every_file_and_directory(
    tmp_path: Path, backend: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """``recursiveSync``: each regular file, then each directory; a symlink is not opened."""
    if backend == "python":
        monkeypatch.setattr(native, "module", None)
    root = tmp_path / "out"
    _tree(root, 0)
    files = sum(1 for p in root.rglob("*") if p.is_file() and not p.is_symlink())
    directories = 1 + sum(1 for p in root.rglob("*") if p.is_dir() and not p.is_symlink())

    assert recursive_sync(root) == (files, directories)


@pytest.mark.parametrize("backend", ["native", "python"])
def test_the_sync_raises_on_a_missing_path(tmp_path: Path, backend: str, monkeypatch: pytest.MonkeyPatch) -> None:
    if backend == "python":
        monkeypatch.setattr(native, "module", None)

    with pytest.raises(FileNotFoundError):
        recursive_sync(tmp_path / "absent")
