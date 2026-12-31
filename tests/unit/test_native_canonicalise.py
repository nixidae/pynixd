"""``canonicalisePathMetaData`` in ``pynixd_native`` leaves a tree as the Python walk does (nixidae/nixidae#2153).

The native version checks ownership over the whole tree first, then fixes each entry on several threads.
"""

from __future__ import annotations

import errno
import os
import shutil
import stat
from typing import TYPE_CHECKING

import pytest

from pynixd_store import native
from pynixd_store.add import AddError, canonicalise
from pynixd_store.utils import MTIME_STORE
from tests._conftest.rust import BACKENDS, NEEDS_RUST

if TYPE_CHECKING:
    from pathlib import Path


def _tree(root: Path) -> None:
    """Every mode Nix rewrites, old mtimes, a user xattr, a symlink, nested directories."""
    (root / "bin").mkdir(parents=True)
    (root / "share" / "deep" / "er").mkdir(parents=True)
    for index, mode in enumerate((0o644, 0o600, 0o755, 0o700, 0o444, 0o555, 0o664, 0o4755)):
        path = root / "share" / f"f{index}"
        path.write_bytes(b"x" * index)
        path.chmod(mode)
    (root / "bin" / "tool").write_bytes(b"#!/bin/sh\n")
    (root / "bin" / "tool").chmod(0o750)
    (root / "share" / "deep" / "er" / "leaf").write_bytes(b"leaf")
    (root / "share" / "link").symlink_to("f0")
    (root / "share" / "deep").chmod(0o700)
    for directory, dirs, files in os.walk(root):
        for name in [*dirs, *files]:
            os.utime(os.path.join(directory, name), (1_000_000, 1_700_000_000), follow_symlinks=False)


def _xattr(path: Path) -> bool:
    try:
        os.setxattr(path, "user.pynixd-test", b"1", follow_symlinks=False)
    except OSError as error:
        if error.errno in (errno.ENOTSUP, errno.EPERM):
            return False
        raise
    return True


def _state(root: Path) -> dict[str, tuple[int, int, int, list[str]]]:
    result = {}
    for directory, dirs, files in os.walk(root):
        for name in [".", *dirs, *files]:
            path = os.path.normpath(os.path.join(directory, name))
            st = os.lstat(path)
            names = sorted(os.listxattr(path, follow_symlinks=False)) if hasattr(os, "listxattr") else []
            result[os.path.relpath(path, root)] = (st.st_mode, int(st.st_mtime), st.st_uid, names)
    return result


@pytest.fixture(params=BACKENDS)
def backend(request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch) -> str:
    if request.param == "python":
        monkeypatch.setattr(native, "module", None)
    return str(request.param)


@NEEDS_RUST
def test_both_backends_leave_the_same_tree(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    source = tmp_path / "source"
    _tree(source)
    trees = {}
    for name in ("native", "python"):
        root = tmp_path / name
        shutil.copytree(source, root, symlinks=True)
        for directory, _dirs, files in os.walk(root):
            for file in files:
                os.utime(os.path.join(directory, file), (1_000_000, 1_700_000_000), follow_symlinks=False)
        os.utime(root, (1_000_000, 1_700_000_000))
        has_xattr = _xattr(root / "share" / "f0")
        if name == "python":
            monkeypatch.setattr(native, "module", None)
        canonicalise(root)
        trees[name] = _state(root)

    assert trees["native"] == trees["python"]
    assert all(mtime == MTIME_STORE for _mode, mtime, _uid, _names in trees["native"].values())
    assert {stat.S_IMODE(mode) for mode, *_ in trees["native"].values() if not stat.S_ISLNK(mode)} <= {0o444, 0o555}
    if has_xattr:
        assert trees["native"]["share/f0"][3] == []


def test_an_unsupported_type_is_refused(tmp_path: Path, backend: str) -> None:
    root = tmp_path / "out"
    root.mkdir()
    os.mkfifo(root / "fifo")

    with pytest.raises(AddError, match="has an unsupported type"):
        canonicalise(root)
    assert native.backend() == backend


def test_a_missing_path_raises(tmp_path: Path, backend: str) -> None:
    with pytest.raises(FileNotFoundError):
        canonicalise(tmp_path / "absent")
    assert native.backend() == backend


def test_the_seen_set_grows_with_every_inode(tmp_path: Path, backend: str) -> None:
    root = tmp_path / "out"
    _tree(root)
    seen: set[tuple[int, int]] = set()

    canonicalise(root, seen=seen)

    expected = {(os.lstat(p).st_dev, os.lstat(p).st_ino) for p in [root, *root.rglob("*")]}
    assert seen == expected
    assert native.backend() == backend


@NEEDS_RUST
def test_the_native_walk_does_the_work(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    built = native.module
    assert built is not None
    calls: list[str] = []

    class Spy:
        def __getattr__(self, name: str) -> object:
            calls.append(name)
            return getattr(built, name)

    monkeypatch.setattr(native, "module", Spy())
    root = tmp_path / "out"
    _tree(root)

    canonicalise(root)

    assert "canonicalise_tree" in calls
