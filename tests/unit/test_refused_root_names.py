"""The walk of the roots goes on past a name the kernel refuses, and still keeps a store path that is in use.

The kernel refuses a path over `PATH_MAX`, a name over `NAME_MAX` and a loop of links. The long paths here are real,
and the walk reads this process's own `/proc` entry.
"""

from __future__ import annotations

import os
import shutil
import sys
from contextlib import contextmanager
from typing import TYPE_CHECKING

import pytest

from pynixd_store.liveness import unlink_stale_auto_roots, walk_stable, walk_volatile
from pynixd_store.nar_parse import MAX_DEPTH

if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path

NAME = "00000000000000000000000000000001-deep"
OTHER = "00000000000000000000000000000002-other"
LONG = "d" * 200
# 200 characters each: the path passes `PATH_MAX` well inside the depth a store path can have.
DEEP = 40


class Tree:
    """A store, an empty state directory, and a `/proc` that holds this process alone."""

    def __init__(self, root: Path) -> None:
        self.store = root / "store"
        self.store.mkdir()
        self.state = root / "state"
        for name in ("gcroots/auto", "profiles", "temproots"):
            (self.state / name).mkdir(parents=True)
        self.proc = root / "proc"
        self.proc.mkdir()
        (self.proc / "1").symlink_to("/proc/self")

    def volatile(self) -> set[str]:
        return walk_volatile(self.state, str(self.store), self.proc)

    def stable(self, unreadable: list[str] | None = None) -> dict[str, tuple[str, str]]:
        return walk_stable(self.state, str(self.store), unreadable, host_root=None)


@pytest.fixture
def tree(tmp_path: Path) -> Iterator[Tree]:
    yield Tree(tmp_path)
    # pytest's own cleanup fails on a path this long.
    for child in tmp_path.iterdir():
        if child.is_dir() and not child.is_symlink():
            shutil.rmtree(child)


@contextmanager
def nested(top: Path, depth: int) -> Iterator[int]:
    """A descriptor of the last of *depth* directories in *top*, one in the other."""
    top.mkdir()
    fd = os.open(top, os.O_RDONLY | os.O_DIRECTORY)
    try:
        for _ in range(depth):
            os.mkdir(LONG, dir_fd=fd)
            inner = os.open(LONG, os.O_RDONLY | os.O_DIRECTORY, dir_fd=fd)
            os.close(fd)
            fd = inner
        with pytest.raises(OSError, match="File name too long"):
            os.readlink(f"/proc/self/fd/{fd}")
        yield fd
    finally:
        os.close(fd)


linux = pytest.mark.skipif(sys.platform != "linux", reason="reads /proc")


@linux
@pytest.mark.parametrize("depth", [DEEP, MAX_DEPTH + 40])
def test_a_long_directory_outside_the_store_ends_no_walk(tree: Tree, tmp_path: Path, depth: int) -> None:
    held = tree.store / OTHER
    held.write_text("x")
    with held.open(), nested(tmp_path / "user", depth):
        assert tree.volatile() == {str(held)}


@linux
@pytest.mark.parametrize("depth", [DEEP, MAX_DEPTH])
def test_a_long_directory_in_a_store_path_keeps_it(tree: Tree, depth: int) -> None:
    with nested(tree.store / NAME, depth):
        assert tree.volatile() == {str(tree.store / NAME)}


@linux
def test_a_long_directory_that_was_removed_still_counts(tree: Tree) -> None:
    """The process that holds it can go on using it, and Nix roots a path whose link says `(deleted)` too."""
    with nested(tree.store / NAME, DEEP) as fd:
        parent = os.open("..", os.O_RDONLY | os.O_DIRECTORY, dir_fd=fd)
        try:
            os.rmdir(LONG, dir_fd=parent)
        finally:
            os.close(parent)
        assert tree.volatile() == {str(tree.store / NAME)}


@linux
@pytest.mark.parametrize("inside", [True, False])
def test_a_file_with_a_long_path(tree: Tree, tmp_path: Path, *, inside: bool) -> None:
    """A running program is a regular file, which has no parent to walk up to."""
    top = tree.store / NAME if inside else tmp_path / "user"
    with nested(top, DEEP) as directory:
        file = os.open("a file", os.O_RDWR | os.O_CREAT, 0o600, dir_fd=directory)
        try:
            os.write(file, b"x")
            assert tree.volatile() == ({str(top)} if inside else set())
        finally:
            os.close(file)


@linux
@pytest.mark.parametrize("kind", ["empty", "symlink", "fifo"])
def test_what_cannot_be_mapped_ends_no_walk(tree: Tree, tmp_path: Path, kind: str) -> None:
    with nested(tmp_path / "user", DEEP) as directory:
        if kind == "empty":
            file = os.open("it", os.O_RDWR | os.O_CREAT, 0o600, dir_fd=directory)
        elif kind == "symlink":
            os.symlink("nowhere", "it", dir_fd=directory)
            file = os.open("it", os.O_PATH | os.O_NOFOLLOW, dir_fd=directory)
        else:
            os.mkfifo("it", dir_fd=directory)
            file = os.open("it", os.O_RDWR | os.O_NONBLOCK, dir_fd=directory)
        try:
            assert tree.volatile() == set()
        finally:
            os.close(file)


def _loop(tmp_path: Path) -> str:
    """Two links that name each other. A mount that answers `ELOOP` is another case, and ends the walk
    (`test_liveness_roots.test_a_root_on_a_mount_that_fails_ends_the_walk_and_keeps_its_link`)."""
    (tmp_path / "ping").symlink_to(tmp_path / "pong")
    (tmp_path / "pong").symlink_to("./sub/../ping")
    (tmp_path / "sub").mkdir()
    return str(tmp_path / "ping" / "x")


@pytest.mark.parametrize("kind", ["long name", "long path", "loop"])
def test_a_link_to_a_name_the_kernel_refuses_ends_no_walk(tree: Tree, tmp_path: Path, kind: str) -> None:
    target = {
        "long name": "/tmp/" + "n" * 300,
        "long path": "/".join(["n" * 200] * 20),
        "loop": _loop(tmp_path),
    }[kind]
    auto = tree.state / "gcroots" / "auto"
    (auto / "refused").symlink_to(target)
    (tree.store / OTHER).write_text("x")
    (auto / "good").symlink_to(tree.store / OTHER)

    unreadable: list[str] = []
    assert [path for path, _kind in tree.stable(unreadable).values()] == [str(tree.store / OTHER)]
    assert unreadable == [str(auto / "refused")]
    # Not proven stale: the walk could not look.
    assert unlink_stale_auto_roots(tree.state, str(tree.store), host_root=None) == []
    assert (auto / "refused").is_symlink()


def test_a_long_directory_under_gcroots_ends_no_walk(tree: Tree) -> None:
    (tree.store / OTHER).write_text("x")
    (tree.state / "gcroots" / "good").symlink_to(tree.store / OTHER)
    with nested(tree.state / "gcroots" / "auto" / "user", DEEP):
        unreadable: list[str] = []
        assert [path for path, _kind in tree.stable(unreadable).values()] == [str(tree.store / OTHER)]
        assert len(unreadable) == 1
        assert unlink_stale_auto_roots(tree.state, str(tree.store), host_root=None) == []
